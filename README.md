# water-management-network-sd

**Integrantes:**
- Adrián Cantó Pascual del Pobil
- Pedro Pérez Mendoza

Central (Sockets): 16.171.33.213:5000 
Kafka (Broker): 51.20.107.241:9092
https://pr-04b76ab175064befa874d726f35079b7.ecs.eu-north-1.on.aws/


Comandos ejecución de ejemplo (en local sin contenedores):
Kafka:
    sudo docker compose up -d

    sudo docker exec broker /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092

    Crear topics:
    sudo docker exec broker /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic wm-requests --partitions 1 --replication-factor 1 --bootstrap-server localhost:9092
    sudo docker exec broker /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic wm-responses --partitions 1 --replication-factor 1 --bootstrap-server localhost:9092
    sudo docker exec broker /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic wm-orders --partitions 1 --replication-factor 1 --bootstrap-server localhost:9092
    sudo docker exec broker /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic wm-telemetry --partitions 1 --replication-factor 1 --bootstrap-server localhost:9092
    sudo docker exec broker /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092

Módulos:
    Central:
    python3 wm_central.py 5000 127.0.0.1:9092

    Monitor:
    python3 wm_ws_m.py 6000 127.0.0.1:5000 WS-01 "Alicante"

    Engine:
    python3 wm_ws_e.py 127.0.0.1:9092 127.0.0.1:6000 WS-01

    Operario:
    python3 wm_fo.py 127.0.0.1:9092 FO-01

    Oficina meteorología:
    python3 wm_w.py http://localhost:8080 252b02b4dea7fd4d120b774264320897

    API central:
    python3 api_central.py
