import sys
import socket
import time
import threading
import protocol

class WM_WS_M:
    def __init__(self, engine_port, central_address, ws_id, location):
        self.engine_port = engine_port
        self.central_address = central_address
        self.ws_id = ws_id
        self.location = location
        self.central_socket = None
        self.running = False
        self.server_socket = None
        self.estado_anterior = "KO"      
        self.engine_conectado = False    

    def iniciar(self):
        self.running = True
        threading.Thread(target=self.mantener_conexion_central, daemon=True).start()
        threading.Thread(target=self.escuchar_sockets_engine, daemon=True).start()
        print(f"[MONITOR {self.ws_id}] Iniciado. Presiona Ctrl+C para salir.")
        try:
            while self.running:
                time.sleep(1)
        except KeyboardInterrupt:
            print(f"[MONITOR {self.ws_id}] Apagando monitor...")
            self.running = False
        finally:
            if self.server_socket:
                self.server_socket.close()
            if self.central_socket:
                self.central_socket.close()

    def mantener_conexion_central(self):
        while self.running:
            try:
                with socket.create_connection(self.central_address, timeout=3) as sock:
                    self.central_socket = sock
                    if not self.enviar_a_central(f"REG#{self.ws_id}#{self.location}"):
                        raise ConnectionError("Registro sin confirmar")
                    print(f"[MONITOR] Registrado en CENTRAL {self.central_address}")
                    ultimo = None
                    while self.running:
                        estado = self.estado_anterior
                        if estado != ultimo:
                            comando = "OK" if estado == "OK" else "LEAK"
                            if not self.enviar_a_central(f"{comando}#{self.ws_id}"):
                                raise ConnectionError("Estado sin confirmar")
                            ultimo = estado
                        sock.settimeout(0.5)
                        try:
                            datos = sock.recv(1)
                        except socket.timeout:
                            continue
                        finally:
                            sock.settimeout(3)
                        if not datos:
                            raise ConnectionError("Central ha cerrado la conexión")
                        raise ConnectionError("Respuesta inesperada de Central")
            except OSError as error:
                if self.running:
                    print(f"[MONITOR] Sin conexión con Central: {error}. ")
                    time.sleep(1)
            finally:
                self.central_socket = None

    def enviar_a_central(self, msg: str) -> bool:
        try:
            trama = protocol.empaquetarCadena(msg)
            self.central_socket.sendall(trama)

            datos = self.central_socket.recv(1024)
            if not datos or datos[0:1] == protocol.NACK:
                print("[MONITOR] CENTRAL rechazó el mensaje.")
                return False

            if datos.startswith(protocol.ACK):
                datos = datos[1:]

            if len(datos) > 0:
                respuesta = protocol.extraerMensaje(datos)
                print(f"[MONITOR] Respuesta de CENTRAL: {respuesta}")
            else:
                datos_trama = self.central_socket.recv(1024)
                respuesta = protocol.extraerMensaje(datos_trama)
                print(f"[MONITOR] Respuesta de CENTRAL: {respuesta}")

            return True

        except Exception as e:
            print(f"[MONITOR] Error comunicando con CENTRAL: {e}")
            return False

    def escuchar_sockets_engine(self):
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_socket.bind(('', self.engine_port))
        self.server_socket.listen(20)
        print(f"[MONITOR] Escuchando conexiones del Engine en el puerto {self.engine_port}...")
        while self.running:
            try:
                client_socket, addr = self.server_socket.accept()
                print(f"[MONITOR] Engine conectado desde {addr}")
                self.manejar_engine(client_socket, addr)
            except Exception as e:
                if self.running:
                    print(f"[MONITOR] Error al aceptar conexión: {e}")

    def manejar_engine(self, client_socket, addr):
        client_socket.settimeout(2.0)
        try:
            while self.running:
                msg = protocol.empaquetarCadena("CHECK_HEALTH")
                client_socket.sendall(msg)

                try:
                    datos = client_socket.recv(1024)
                except socket.timeout:
                    continue

                if not datos:
                    print(f"[MONITOR] El engine {addr} se ha desconectado.")
                    break

                respuesta = protocol.extraerMensaje(datos)
                if respuesta is None:
                    client_socket.sendall(protocol.NACK)
                    continue

              
                if respuesta == "OK" and self.estado_anterior != "OK":
                    print(f"[MONITOR] Engine en {addr} funcionando correctamente (OK). Notificando AVAILABLE a CENTRAL...")
                    self.estado_anterior = "OK"
                    self.engine_conectado = True

                
                elif respuesta == "KO" and self.estado_anterior != "KO":
                    print(f"[MONITOR] Avería (KO) detectada en {addr}. Notificando LEAK a CENTRAL...")
                    self.estado_anterior = "KO"

                time.sleep(1)

        except ConnectionResetError:
            print(f"[MONITOR] Conexión perdida con {addr}.")
        except Exception as e:
            print(f"[MONITOR] Error con el engine {addr}: {e}")
        finally:
            client_socket.close()
            self.engine_conectado = False
            self.estado_anterior = "KO"
            print(f"[MONITOR] Engine en {addr} desconectado. Notificando LEAK a CENTRAL...")

def main():
    if len(sys.argv) == 5:
        engine_port = int(sys.argv[1])
        central_address = sys.argv[2]
        ws_id = sys.argv[3]

        central_ip, central_port = central_address.split(":")
        central_address = (central_ip, int(central_port))
        location = sys.argv[4]

        monitor = WM_WS_M(engine_port, central_address, ws_id, location)
        monitor.iniciar()
    else:
        print("Uso: python wm_ws_m.py <puerto_engine> <ip:puerto_central> <ws_id> <location>")
        sys.exit(1)

if __name__ == "__main__":
    main()