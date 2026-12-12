import sys
import socket
import time
import threading
import protocol
import json
import crypto_utils
from confluent_kafka import Producer, Consumer, KafkaError, KafkaException

class WM_WS_E:
    def __init__(self, broker_address, monitor_address, ws_id):
        self.broker_address = broker_address
        self.monitor_address = monitor_address
        self.ws_id = ws_id
        self.client_socket = None
        self.running = False
        self.estado = "OK"
        self.is_watering = False
        self.operator = None
        self.flow_minutos = 10.0
        self.acummulated_volume = 0.0
        self.producer = None
        self.monitor_disponible = False
        self.lock_monitor = threading.RLock()
        self.temporizador_activo = None
        self.symmetric_key = None
        self.key_corrupted = False

    def iniciar(self):
        self.running = True
        try:
            self.producer = Producer({'bootstrap.servers': self.broker_address})
        except Exception as e:
            print(f"[ENGINE {self.ws_id}] Error conectando Productor Kafka: {e}")
            sys.exit(1)

        threading.Thread(target=self.capturar_teclado, daemon=True).start()
        threading.Thread(target=self.consumir_ordenes, daemon=True).start()
        threading.Thread(target=self.bucle_telemetria, daemon=True).start()
        print(f"[ENGINE {self.ws_id}] Iniciado. Escribe L para alternar OK/KO o escribe K para alterar/restaurar clave simétrica")
        while self.running:
            try:
                if self.conectar_monitor():
                    self.escuchar_monitor()
                else:
                    time.sleep(2)
            except (KeyboardInterrupt, Exception):
                print("[ENGINE] Apagando engine...")
                self.running = False
        
    def conectar_monitor(self):
        try:
            client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            client.connect(self.monitor_address)
            self.client_socket = client
            return True
        except (ConnectionRefusedError, socket.error):
            print(f"[ENGINE] Error: Monitor no disponible en {self.monitor_address}")
            return False
        
    def escuchar_monitor(self):
        try:
            while self.running:
                datos = self.client_socket.recv(1024)
                if not datos:
                    break
                
                tramas = datos.split(protocol.STX)
                for t in tramas:
                    if not t:
                        continue
                    mensaje = protocol.extraerMensaje(protocol.STX + t)
                    if mensaje == "CHECK_HEALTH":
                        respuesta = protocol.empaquetarCadena(self.estado)
                        self.client_socket.sendall(respuesta)
                        with self.lock_monitor:
                            self.monitor_disponible = True
                    elif mensaje and mensaje.startswith("SET_KEY#"):
                        self.symmetric_key = mensaje.split("#", 1)[1]
                        self.key_corrupted = False
                        print(f"[ENGINE {self.ws_id}] Clave simétrica recibida y activada")
        except (ConnectionResetError, BrokenPipeError, Exception):
            print("[ENGINE] Conexión perdida con el Monitor.")
        finally:
            with self.lock_monitor:
                self.monitor_disponible = False
                self.detener_riego(reason="DISCONNECTED")
            if self.client_socket:
                self.client_socket.close()
            self.client_socket = None

    def obtener_clave_activa(self) -> str | None:
        if not self.symmetric_key:
            return None
        if self.key_corrupted:
            return crypto_utils.generar_clave_simetrica() #incorrecta para central
        return self.symmetric_key

    def capturar_teclado(self):
        while self.running:
            try:
                entrada = input().strip().upper()
                if entrada == "L":
                    if self.estado == "OK":
                        self.estado = "KO"
                        print("\n[ENGINE] ¡Avería detectada!")
                        if self.is_watering:
                            self.detener_riego(reason="LEAK")
                    else:
                        self.estado = "OK"
                        print("\n[ENGINE] Avería reparada.")
                elif entrada == "K":
                    if not self.symmetric_key:
                        print("\n[ENGINE] No existe clave simétrica asignada")
                    else:
                        self.key_corrupted = not self.key_corrupted
                        estado_k = "CORRUPTA (Simulando fallo)" if self.key_corrupted else "RESTAURADA (Correcta)"
                        print(f"\n[ENGINE] Clave simétrica {estado_k}")
            except EOFError:
                break
    
    def consumir_ordenes(self):
        consumer = Consumer({
            'bootstrap.servers': self.broker_address,
            'group.id': f'engine-group-{self.ws_id}',
            'auto.offset.reset': 'latest',
            'enable.auto.commit': True
        })
        consumer.subscribe(['wm-orders'])
        try:
            while self.running:
                msg = consumer.poll(timeout=1.0)
                if msg is None:
                    continue
                
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        print('End of partition reached {0}/{1}'.format(msg.topic(), msg.partition()))
                    elif msg.error():
                        raise KafkaException(msg.error())
                else:
                    datos = json.loads(msg.value().decode('utf-8'))
                    if datos.get("ws_id") != self.ws_id:
                        continue
                    orden = datos.get("order")
                    print(f"[ENGINE {self.ws_id}] Orden Kafka recibida: {orden}")

                    if orden == "START":
                        with self.lock_monitor:
                            motivo = None
                            if not self.monitor_disponible:
                                motivo = "DISCONNECTED"
                            elif self.estado != "OK":
                                motivo = "LEAK"
                            elif self.is_watering:
                                motivo = "BUSY"

                            if motivo:
                                rechazo = {
                                    "action": "START_REJECTED",
                                    "ws_id": self.ws_id,
                                    "operator_id": datos["operator_id"],
                                    "reason": motivo
                                }
                                self.producer.produce(
                                    "wm-requests",
                                    value=json.dumps(rechazo).encode("utf-8")
                                )
                                self.producer.poll(0)
                                continue

                            self.is_watering = True
                            self.operator = datos.get("operator_id")
                            duracion = datos.get("duration", 60)
                            if datos.get("flow") is not None:
                                self.flow_minutos = float(datos["flow"])

                            print(f"[ENGINE {self.ws_id}] Riego iniciado por {duracion} s.")

                            self.temporizador_activo = threading.Thread(
                                target=self.temporizador_riego,
                                args=(duracion,),
                                daemon=True,
                            )
                            self.temporizador_activo.start()

                    elif orden == "STOP":
                        self.detener_riego()
                        pass
                    elif orden == "ACTIVATE":
                        print(f"[ENGINE {self.ws_id}] Estación reactivada por Central.")
                    elif orden == "SET_FLOW":
                        if datos.get("flow") is not None:
                            self.flow_minutos = float(datos.get("flow"))
                            print(f"[ENGINE {self.ws_id}] Caudal ajustado a {self.flow_minutos} L/min por orden remota.")
        finally:
            consumer.close()

    def temporizador_riego(self, duration):
        time.sleep(duration + 0.1)
        with self.lock_monitor:
            if self.temporizador_activo is threading.current_thread():
                self.detener_riego()

    def detener_riego(self, reason="COMPLETED"):
        with self.lock_monitor:
            self.temporizador_activo = None
            if not self.is_watering:
                return

            self.is_watering = False
            print(f"[ENGINE {self.ws_id}] Cerrando válvula. Riego detenido (Motivo: {reason}).")

            if self.producer:
                notificacion = {
                    "action": "STOP",
                    "ws_id": self.ws_id,
                    "operator_id": self.operator,
                    "accumulated_volume": self.acummulated_volume,
                    "reason": reason
                }
                self.producer.produce(
                    "wm-requests",
                    value=json.dumps(notificacion).encode("utf-8"),
                    callback=self.delivery_report
                )
                self.producer.flush()

            self.operator = None
            self.acummulated_volume = 0.0

    def delivery_report(self, err, msg):
        if err is not None:
            print(f"Message delivery failed: {err}")
        else:
            print(f"Message delivered to {msg.topic()} [{msg.partition()}]")

    def bucle_telemetria(self):
        while self.running:
            if self.is_watering and self.estado == "OK":
                litros_segundo = self.flow_minutos / 60.0
                self.acummulated_volume += litros_segundo
                telemetria = {
                    "ws_id": self.ws_id,
                    "flow": self.flow_minutos,
                    "accumulated_volume": round(self.acummulated_volume, 2),
                    "operator_id": self.operator
                }
                if self.producer:
                    self.producer.produce('wm-telemetry', value=json.dumps(telemetria).encode('utf-8'), callback=self.delivery_report)
                    self.producer.poll(0)
                    print(f"[TELEMETRIA] Regando... Caudal: {self.flow_minutos}L/min | Acumulado: {telemetria['accumulated_volume']}L")
            time.sleep(1)
        

def main():
    if len(sys.argv) == 4:
        broker_address = sys.argv[1]  
        monitor_address = sys.argv[2]
        monitor_ip, monitor_port = monitor_address.split(":")
        monitor_address = (monitor_ip, int(monitor_port))

        ws_id = sys.argv[3]
    else:
        print("Uso: python wm_ws_e.py <ip:puerto_broker> <ip:puerto_monitor> <ws_id>")
        sys.exit(1)

    engine = WM_WS_E(broker_address, monitor_address, ws_id)
    engine.iniciar()

if __name__ == "__main__": 
    main()