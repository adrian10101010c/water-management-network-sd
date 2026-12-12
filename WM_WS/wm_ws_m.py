import sys
import ssl
import socket
import time
import threading
import requests
import protocol

class WM_WS_M:
    def __init__(self, engine_port, central_address, registry_url, ws_id, location):
        self.engine_port = engine_port
        self.central_address = central_address
        self.registry_url = registry_url.rstrip('/')
        self.ws_id = ws_id
        self.location = location
        self.auth_token = None
        self.symmetric_key = None
        self.autenticado = None
        self.central_socket = None
        self.engine_socket = None
        self.running = False
        self.server_socket = None
        self.estado_anterior = "KO"      
        self.lock_central = threading.Lock()

    def iniciar(self):
        self.running = True
        threading.Thread(target=self.mantener_conexion_central, daemon=True).start()
        threading.Thread(target=self.escuchar_sockets_engine, daemon=True).start()
        self.mostrar_menu()

    def mostrar_menu(self):
        time.sleep(0.5)
        while self.running:
            try:
                print(f"\n=== MONITOR {self.ws_id} ({self.location}) ===")
                print(f"Token Registry: {'SÍ' if self.auth_token else 'NO'} | Autenticado Central: {'SÍ' if self.autenticado else 'NO'}")
                print("1. Registrarse (Alta) en WM_Registry (HTTPS)")
                print("2. Darse de baja en WM_Registry (HTTPS)")
                print("3. Autenticarse / Renovar claves en WM_Central (SSL)")
                print("4. Salir")
                op = input("Elige una opción: ").strip()

                if op == "1":
                    self.registrarse_en_registry()
                elif op == "2":
                    self.baja_en_registry()
                elif op == "3":
                    self.forzar_reautenticacion_central()
                elif op == "4":
                    self.running = False
            except (EOFError, KeyboardInterrupt):
                self.running = False
        if self.server_socket:
            self.server_socket.close()
        if self.central_socket:
            self.central_socket.close()

    def registrarse_en_registry(self):
        try:
            resp = requests.post(f"{self.registry_url}/api/registry", json={"ws_id": self.ws_id, "location": self.location}, verify=False, timeout=4)
            if resp.status_code == 201:
                data = resp.json()
                self.auth_token = data.get("auth_token")
                print(f"[MONITOR] Registro HTTPS exitoso. Token recibido (caduca: {data.get('token_expiration')})")
            else:
                print(f"[MONITOR] Error en registro: {resp.text}")
        except requests.exceptions.RequestException:
            print("[MONITOR] ERROR: WM_Registry no responde")

    def baja_en_registry(self):
        try:
            resp = requests.delete(f"{self.registry_url}/api/registry/{self.ws_id}", verify=False, timeout=4)
            if resp.status_code == 200:
                self.auth_token = None
                self.symmetric_key = None
                self.autenticado = False
                print (f"[MONITOR] Baja completada en WM_Registry")
            else: 
                print(f"[MONITOR] Error al dar de baja: {resp.text}")
        except requests.exceptions.RequestException:
            print("[MONITOR] ERROR: WM_Registry no responde")

    def forzar_reautenticacion_central(self):
        if not self.auth_token:
            print("[MONITOR] No hay token asignado. Regístrese primero en WM_Registry")
            return
        self.autenticado = False
        if self.central_socket:
            try:
                self.central_socket.close()
            except Exception:
                pass
        print("[MONITOR] Reconectando y autenticando con WM_Central...")
    
    def mantener_conexion_central(self):
        ssl_context = ssl.create_default_context()
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE
        while self.running:
            if not self.auth_token:
                time.sleep(1)
                continue

            try:
                raw_sock = socket.create_connection(self.central_address, timeout=4)
                sock = ssl_context.wrap_socket(raw_sock, server_hostname=self.central_address[0])
                self.central_socket = sock
                respuesta = self.enviar_y_recibir_central(f"AUTH#{self.ws_id}#{self.auth_token}")
                if not respuesta or not respuesta.startswith("AUTH_OK#"):
                    motivo = respuesta.split("#", 1)[1] if respuesta and "#" in respuesta else "Denegado"
                    print(f"[MONITOR] Autenticación rechazada por Central: {motivo}")
                    self.autenticado = False
                    sock.close()
                    time.sleep(4)
                    continue

                self.symmetric_key = respuesta.split("#", 1)[1]
                self.autenticado = True
                print("[MONITOR] Autenticado con WM_Central. CLave simétrica recibida")
                self.enviar_clave_a_engine()
                ultimo = None
                while self.running and self.autenticado:
                    estado = self.estado_anterior
                    if estado != ultimo:
                        comando = "OK" if estado == "OK" else "LEAK"
                        resp_estado = self.enviar_y_recibir_central(f"{comando}#{self.ws_id}")
                        if not resp_estado:
                            raise ConnectionError("Estado sin confirmar")
                        ultimo = estado
                        sock.settimeout(0.5)
                        try:
                            datos = sock.recv(1)
                            if not datos:
                                raise ConnectionError("Central cerró conexión")
                        except socket.timeout:
                            continue
                        finally:
                            sock.settimeout(4)
            except OSError:
                if self.running:
                    print("[MONITOR] ERROR: Imposible conectar con WM_Central")
                    self.autenticado = False
                    time.sleep(3)
            finally:
                self.central_socket = None

    def enviar_y_recibir_central(self, msg: str) -> str | None:
        with self.lock_central:
            try:
                trama = protocol.empaquetarCadena(msg)
                self.central_socket.sendall(trama)
                datos = self.central_socket.recv(1024)
                if not datos or datos[0:1] == protocol.NACK:
                    return None
                if datos.startswith(protocol.ACK):
                    datos = datos[1:]
                if len(datos) == 0:
                    datos = self.central_socket.recv(1024)
                return protocol.extraerMensaje(datos)
            except Exception:
                return None

    def enviar_clave_a_engine(self):
        if self.engine_socket and self.symmetric_key:
            try:
                trama = protocol.empaquetarCadena(f"SET_KEY#{self.symmetric_key}")
                self.engine_socket.sendall(trama)
            except Exception as e:
                print(f"[MONITOR] Error enviando clave al Engine: {e}")

    def escuchar_sockets_engine(self):
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_socket.bind(('', self.engine_port))
        self.server_socket.listen(20)
        print(f"[MONITOR] Escuchando conexiones del Engine en el puerto {self.engine_port}...")
        while self.running:
            try:
                client_socket, addr = self.server_socket.accept()
                self.engine_socket = client_socket
                print(f"[MONITOR] Engine conectado desde {addr}")
                if self.symmetric_key:
                    self.enviar_clave_a_engine()
                self.manejar_engine(client_socket, addr)
            except Exception:
                pass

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
                    break

                respuesta = protocol.extraerMensaje(datos)
                if respuesta in ("OK", "KO"):
                    self.estado_anterior = respuesta
                time.sleep(1)
        except Exception:
            pass
        finally:
            client_socket.close()
            self.engine_socket = None
            self.estado_anterior = "KO"
            print(f"[MONITOR] Engine en {addr} desconectado. Notificando LEAK a CENTRAL...")

def main():
    if len(sys.argv) == 6:
        engine_port = int(sys.argv[1])
        central_ip, central_port = sys.argv[2].split(":")
        central_address = (central_ip, int(central_port))
        registry_url = sys.argv[3]
        ws_id = sys.argv[4]
        location = sys.argv[5]

        monitor = WM_WS_M(engine_port, central_address, registry_url, ws_id, location)
        monitor.iniciar()
    else:
        print("Uso: python wm_ws_m.py <puerto_engine> <ip:puerto_central> <url_registry> <ws_id> <location>")
        sys.exit(1)

if __name__ == "__main__":
    main()