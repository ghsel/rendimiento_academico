import json
import os

import psycopg
from kafka import KafkaConsumer, KafkaProducer

from common import (
    KAFKA_BOOTSTRAP_SERVERS,
    TOPIC_EVENTS,
    TOPIC_ALERTS,
    POSTGRES,
    dumps,
)

RISK_THRESHOLD = float(os.getenv("RISK_THRESHOLD", "60"))

def get_db():
    return psycopg.connect(**POSTGRES)

def main():
    consumer = KafkaConsumer(
        TOPIC_EVENTS,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id="alert-worker",
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: dumps(v).encode("utf-8"),
        key_serializer=lambda v: v.encode("utf-8"),
    )

    print("Alert worker iniciado.")

    with get_db() as conn:
        for message in consumer:
            event = message.value

            if event.get("score") is None:
                continue

            if float(event["score"]) < RISK_THRESHOLD:
                alert = {
                    "student_id": event["student_id"],
                    "alert_type": "LOW_SCORE",
                    "message": (
                        f"El estudiante {event['student_id']} obtuvo "
                        f"{event['score']} puntos."
                    ),
                    "event_id": event["event_id"],
                }

                with conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO student_alerts
                        (student_id, alert_type, message)
                        VALUES (%s,%s,%s)
                        """,
                        (
                            alert["student_id"],
                            alert["alert_type"],
                            alert["message"],
                        ),
                    )

                conn.commit()

                producer.send(
                    TOPIC_ALERTS,
                    key=event["student_id"],
                    value=alert,
                )
                producer.flush()

                print(
                    f"[ALERTA] {alert['student_id']} | "
                    f"{alert['message']}"
                )

if __name__ == "__main__":
    main()
