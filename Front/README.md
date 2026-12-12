# Water Management · Front

Sustituye el contenido de tu carpeta Front por estos archivos. No mezcles el HTML o JS anterior con esta versión. Los cambios de Python de los pasos 1 a 5 se mantienen aparte.

Con Node.js 20 o superior, ejecuta desde esta carpeta:

    npm start

Abre http://localhost:3000. No hay dependencias externas. Por defecto consulta http://localhost:8080. Ajusta API_CENTRAL_URL para otra dirección y PORT para cambiar el puerto web.

## Docker

    docker build -t wm-front .
    docker run --rm -p 3000:3000 --network mi-red -e API_CENTRAL_URL=http://api-central:8080 wm-front

Sustituye mi-red por una red existente y api-central por el nombre del servicio de API en esa red. Reconstruye la imagen si usas Compose.

## Datos

El servidor reenvía GET /api/stations, GET /api/operators y POST /api/action. La interfaz consulta cada dos segundos. Detalles muestra el registro, la activación operativa, el token enmascarado y los datos meteorológicos. Cada fila permite regar por segundos, bloquear, activar y ajustar el caudal durante el riego (5, 10, 15, 20 L/min o valor manual en incrementos de 0,5). El servidor de Central debe enmascarar el token antes de enviarlo. Sin riego no implica que el operario esté conectado.

Actividad conserva en memoria los últimos 150 eventos detectados en esta pestaña. Al recargar se reinicia. La lectura indica la hora de consulta a la API. Sin datos adicionales de Central no se puede detectar si OpenWeather o WM_W han dejado de actualizarse.

La confirmación de órdenes evita pulsaciones accidentales. El backend adjunto carece de autorización para órdenes administrativas. Restringe el acceso a estas rutas antes de publicar el servicio. Verifica los resultados en el estado actualizado de la estación.
