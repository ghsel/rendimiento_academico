# Proyecto: Analítica de desempeño de los estudiantes en tiempo real

Versión integrada: Kafka + Apache Flink + PostgreSQL + API + simulador.

## Arquitectura

```text
                 Python Producer
                       |
                       v
              +------------------+
              | Apache Kafka     |
              | academic-events  |
              +--------+---------+
                       |
                       v
              +------------------+
              | Apache Flink     |
              | keyBy estudiante |
              | estado en tiempo |
              +----+---------+---+
                   |         |
                   |         +--------> student-alerts
                   |
                   +-----------------> academic-results
                   |
                   +-----------------> PostgreSQL
                                          |
                                          v
                                     FastAPI /metrics
```

## Estructura principal

```text
rendimiento_academico/
├── api/
├── database/
├── flink-app/
│   ├── src/main/java/bo/edu/rendimiento/
│   │   └── AcademicAnalyticsJob.java
│   ├── Dockerfile
│   ├── job-controller.sh
│   └── pom.xml
├── kafka/
├── scripts/
├── workers/
├── .env
├── docker-compose.yml
└── requirements.txt
```

## Requisitos

- Linux Mint 22.3
- Docker y Docker Compose
- Python 3.10+
- Java 17 y Maven solo si se desea compilar el Job fuera de Docker

El Dockerfile de Flink ya incluye Maven y Java 17 para compilar el proyecto.

## Implementación completa

### 1. Entrar a la carpeta

```bash
cd rendimiento_academico
```

### 2. Levantar y preparar todo

```bash
bash scripts/start_flink.sh
```

Este script:

1. Construye la imagen de Flink.
2. Inicia PostgreSQL.
3. Inicia Kafka.
4. Inicia Flink JobManager.
5. Inicia Flink TaskManager.
6. Inicia la API.
7. Crea los topics.
8. Envía el Job de Flink.

### 3. Iniciar el simulador

En otra terminal:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python3 workers/producer.py
```

### 4. Verificar Flink

Abrir:

```text
http://localhost:8081
```

### 5. Verificar API

```text
http://localhost:8000
http://localhost:8000/docs
http://localhost:8000/metrics
http://localhost:8000/alerts
```

### 6. Ver eventos Kafka

```bash
docker exec -it rendimiento_kafka \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic academic-results
```

Alertas:

```bash
docker exec -it rendimiento_kafka \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic student-alerts
```

## Importante sobre los workers Python

`workers/analytics_worker.py` y `workers/alert_worker.py` son la versión
alternativa del procesamiento.

Con Flink activo, NO se deben ejecutar esos dos workers sobre
`academic-events`, porque generarían un segundo procesamiento.

La arquitectura principal de esta versión es:

```text
producer.py -> Kafka -> Flink -> PostgreSQL/Kafka
```

## Parada

```bash
bash scripts/stop_all.sh
```

## Reinicio desde cero

Si se desea eliminar también los datos persistidos:

```bash
docker compose down -v
docker compose up -d
```

Después repetir:

```bash
bash scripts/create_topics.sh
bash flink-app/job-controller.sh
```
