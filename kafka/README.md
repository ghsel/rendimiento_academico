# Kafka

Topics utilizados:

- academic-events: eventos académicos generados por el simulador.
- academic-results: eventos procesados.
- student-alerts: alertas de rendimiento.

Comandos útiles:

```bash
docker exec -it rendimiento_kafka \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list
```

Consumir eventos:

```bash
docker exec -it rendimiento_kafka \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic academic-events \
  --from-beginning
```
