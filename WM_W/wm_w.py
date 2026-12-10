import sys
import time
import threading
import requests

OPENWEATHER_URL = "https://api.openweathermap.org/data/2.5/weather"
CONDICIONES_LLUVIA = {"Rain", "Drizzle", "Thunderstorm"}

class WM_W:
    def __init__(self, central_url: str, api_key: str):
        self.central_url = central_url.rstrip("/")
        self.api_key = api_key
        self.running = False
        self.lock = threading.Lock()

        self.ciudades_override = {}
       
        self.estado_clima = {}

        self.ultimo_envio = {}

    def iniciar(self):
        self.running = True
        threading.Thread(target=self.bucle_monitorizacion, daemon=True).start()
        self.mostrar_menu()

    def obtener_estaciones_central(self):
        try:
            resp = requests.get(f"{self.central_url}/api/stations", timeout=4)
            if resp.status_code == 200:
                return resp.json()
        except Exception as e:
            print(f"\n[WM_W] Error conectando con API_Central ({self.central_url}): {e}")
        return []

    def consultar_openweather(self, ciudad: str):
        params = {"q": ciudad, "appid": self.api_key}
        try:
            resp = requests.get(OPENWEATHER_URL, params=params, timeout=4)
            if resp.status_code != 200:
                print(f"\n[WM_W] OpenWeather devolvió {resp.status_code} para '{ciudad}': {resp.text}")
                return None

            data = resp.json()
          
            temp_k = data["main"]["temp"]
            temp_c = temp_k - 273.15

            weather_info = data.get("weather", [{}])[0]
            condicion = weather_info.get("main", "Unknown")
            llueve = (condicion in CONDICIONES_LLUVIA) or ("rain" in data)

            alerta = (temp_c < 0.0) or llueve
            return {
                "city": ciudad,
                "temp_c": round(temp_c, 2),
                "condition": condicion,
                "rain": llueve,
                "alert": alerta
            }
        except Exception as e: 
            print(f"\n[WM_W] Error consultando clima para '{ciudad}': {e}")
            return None

    def notificar_central(self, ws_id: str, info_clima: dict):
            payload = {
                "ws_id": ws_id,
                "city": info_clima["city"],
                "temp_c": info_clima["temp_c"],
                "condition": info_clima["condition"],
                "alert": info_clima["alert"]
            }
            try:
                resp = requests.post(f"{self.central_url}/api/weather/alert", json=payload, timeout=4)
                if 200 <= resp.status_code < 300:
                    return True
                print(f"\n[WM_W] Error notificando a Central ({resp.status_code}): {resp.text}")
            except Exception as e:
                print(f"\n[WM_W] No se pudo enviar alerta a Central: {e}")

            return False

    def bucle_monitorizacion(self):
        while self.running:
            estaciones = self.obtener_estaciones_central()
            cache_ciclo = {}

            for ws in estaciones:
                ws_id = ws["id"]
                with self.lock:
                    ciudad = self.ciudades_override.get(ws_id, ws["location"])

                clave_ciudad = ciudad.lower()
                if clave_ciudad not in cache_ciclo:
                    cache_ciclo[clave_ciudad] = self.consultar_openweather(ciudad)

                info_clima = cache_ciclo[clave_ciudad]
                if not info_clima:
                    continue

                with self.lock:
                    self.estado_clima[ws_id] = info_clima
                    confirmado = self.ultimo_envio.get(ws_id)

                if confirmado != info_clima:
                    if self.notificar_central(ws_id, info_clima):
                        if confirmado is None or confirmado["alert"] != info_clima["alert"]:
                            estado_txt = "ALERTA ACTIVADA" if info_clima["alert"] else "CLIMA FAVORABLE"
                            print(f"\n[WM_W] {ws_id} ({ciudad}): {estado_txt} | "
                                  f"Temp: {info_clima['temp_c']}°C | Clima: {info_clima['condition']}")
                        with self.lock:
                            self.ultimo_envio[ws_id] = info_clima

            time.sleep(4)

    def mostrar_menu(self):
        while self.running:
            print("\n=== WEATHER CONTROL OFFICE (WM_W) ===")
            print("1. Ver estado meteorológico actual de las estaciones")
            print("2. Cambiar ciudad de una estación (simulación en tiempo real)")
            print("3. Restaurar ciudad original de una estación")
            print("4. Salir")
            try:
                opcion = input("Selecciona una opción: ").strip()
            except Exception:
                self.running = False
                break

            if opcion == "1":
                with self.lock:
                    if not self.estado_clima:
                        print("No hay datos meteorológicos todavía (espera unos segundos o registra una WS).")
                    else:
                        print("\n--- Estado Actual ---")
                        for ws_id, info in self.estado_clima.items():
                            marca = " [OVERRIDE]" if ws_id in self.ciudades_override else ""
                            alerta_str = "ALERTA (Parada)" if info["alert"] else "OK"
                            sync_str = "" if self.ultimo_envio.get(ws_id) == info else " [PENDIENTE DE ENVÍO]"
                            print(f"{ws_id} | Ciudad: {info['city']}{marca} | "
                                  f"Temp: {info['temp_c']}°C | Clima: {info['condition']} | "
                                  f"Estado: {alerta_str}{sync_str}")

            elif opcion == "2":
                ws_id = input("Introduce el ID de la estación (ej. WS-01): ").strip()
                nueva_ciudad = input("Introduce la nueva ciudad (ej. Oslo, London, Alicante): ").strip()
                if ws_id and nueva_ciudad:
                    with self.lock:
                        self.ciudades_override[ws_id] = nueva_ciudad
                    print(f"[WM_W] Ciudad de {ws_id} cambiada a '{nueva_ciudad}'. Se aplicará en el próximo ciclo.")

            elif opcion == "3":
                ws_id = input("Introduce el ID de la estación a restaurar: ").strip()
                with self.lock:
                    if ws_id in self.ciudades_override:
                        del self.ciudades_override[ws_id]
                        print(f"[WM_W] Restaurada la ubicación original de {ws_id}.")
                    else:
                        print(f"[WM_W] {ws_id} no tenía ninguna ciudad modificada.")

            elif opcion == "4":
                print("[WM_W] Cerrando módulo meteorológico...")
                self.running = False
            else:
                print("Opción no válida.")

def main():
    if len(sys.argv) == 3:
        central_url = sys.argv[1]
        api_key = sys.argv[2]

        wm_w = WM_W(central_url, api_key)
        wm_w.iniciar()

    else:
        print("Uso: python wm_w.py <url_api_central> <openweather_api_key>")
        sys.exit(1)

if __name__ == "__main__":
    main()