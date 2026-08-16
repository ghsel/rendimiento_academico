import json
from datetime import datetime

import psycopg
from kafka import KafkaConsumer, KafkaProducer

from common import (
    KAFKA_BOOTSTRAP_SERVERS,
    TOPIC_EVENTS,
    TOPIC_RESULTS,
    POSTGRES,
    dumps,
)

def get_db():
    return psycopg.connect(**POSTGRES)

def main():
    consumer = KafkaConsumer(
        TOPIC_EVENTS,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id="analytics-worker",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: dumps(v).encode("utf-8"),
        key_serializer=lambda v: v.encode("utf-8"),
    )

    print("Analytics worker iniciado.")

    with get_db() as conn:
        for message in consumer:
            event = message.value

            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO academic_events
                    (event_id, event_timestamp, student_id, course_id,
                     event_type, score, duration_seconds, metadata)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (event_id) DO NOTHING
                    """,
                    (
                        event["event_id"],
                        event["timestamp"],
                        event["student_id"],
                        event["course_id"],
                        event["event_type"],
                        event.get("score"),
                        event.get("duration_seconds"),
                        json.dumps(event.get("metadata", {})),
                    ),
                )

                cur.execute(
                    """
                    INSERT INTO student_metrics
                    (student_id, events_count, average_score,
                     participation_count, total_duration_seconds,
                     last_event_at, updated_at)
                    VALUES (
                        %s, 1,
                        CASE WHEN %s IS NULL THEN NULL ELSE %s END,
                        CASE WHEN %s = 'participation' THEN 1 ELSE 0 END,
                        COALESCE(%s,0),
                        %s, NOW()
                    )
                    ON CONFLICT (student_id) DO UPDATE SET
                        events_count = student_metrics.events_count + 1,
                        average_score = CASE
                            WHEN EXCLUDED.average_score IS NOT NULL THEN
                                CASE
                                    WHEN student_metrics.average_score IS NULL
                                    THEN EXCLUDED.average_score
                                    ELSE ROUND(
                                        (student_metrics.average_score *
                                         student_metrics.events_count + EXCLUDED.average_score)
                                        / (student_metrics.events_count + 1), 2
                                    )
                                END
                            ELSE student_metrics.average_score
                        END,
                        participation_count =
                            student_metrics.participation_count +
                            EXCLUDED.participation_count,
                        total_duration_seconds =
                            student_metrics.total_duration_seconds +
                            EXCLUDED.total_duration_seconds,
                        last_event_at = EXCLUDED.last_event_at,
                        updated_at = NOW()
                    """,
                    (
                        event["student_id"],
                        event.get("score"),
                        event.get("score"),
                        event["event_type"],
                        event.get("duration_seconds"),
                        event["timestamp"],
                    ),
                )

            conn.commit()

            result = {
                "student_id": event["student_id"],
                "course_id": event["course_id"],
                "event_type": event["event_type"],
                "processed_at": datetime.utcnow().isoformat(),
                "status": "processed",
            }

            producer.send(
                TOPIC_RESULTS,
                key=event["student_id"],
                value=result,
            )
            producer.flush()

            print(
                f"[PROCESADO] {event['student_id']} | "
                f"{event['event_type']}"
            )

if __name__ == "__main__":
    main()
