# Flink - Analítica académica en tiempo real

Esta carpeta implementa el procesamiento principal con Apache Flink.

## Flujo

```text
academic-events
       |
       v
KafkaSource
       |
       v
Parse JSON
       |
       v
keyBy(student_id)
       |
       v
Estado por estudiante
       |
       +----> academic-results
       |
       +----> student-alerts
       |
       +----> PostgreSQL student_metrics
```

## Estructura

```text
flink-app/
├── src/
│   └── main/java/bo/edu/rendimiento/AcademicAnalyticsJob.java
├── Dockerfile
├── job-controller.sh
├── pom.xml
└── README.md
```

## Compilación local

Si Maven y Java 17 están disponibles:

```bash
cd flink-app
mvn clean package -DskipTests
```

El JAR queda en `target/`.

## Ejecución con Docker Compose

Desde la raíz:

```bash
docker compose build flink-jobmanager flink-taskmanager
docker compose up -d
bash flink-app/job-controller.sh
```

La interfaz de Flink queda disponible en:

```text
http://localhost:8081
```

## Importante

No ejecutes simultáneamente `workers/analytics_worker.py` y el Job de Flink
para el mismo topic, porque ambos procesarían `academic-events` con grupos
de consumidores diferentes y escribirían resultados duplicados.

Cuando se utilice Flink como motor principal, se debe ejecutar:

```text
producer.py -> Kafka -> Flink -> PostgreSQL/Kafka
```

Los workers Python quedan como alternativa de validación y respaldo.
