import os
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer
from dotenv import load_dotenv

from common import KAFKA_BOOTSTRAP_SERVERS, TOPIC_EVENTS, dumps

load_dotenv()

STUDENTS = [f"ST{i:03d}" for i in range(1, 11)]
COURSES = ["MAT101", "INF202", "BD301", "PRG204"]

EVENT_TYPES = [
    "login",
    "content_view",
    "assignment_submission",
    "assessment",
    "participation",
    "attendance",
]

def generate_event():
    event_type = random.choice(EVENT_TYPES)

    score = None
    duration = random.randint(30, 900)

    if event_type in {"assessment", "assignment_submission"}:
        score = round(random.uniform(35, 100), 2)

    return {
        "event_id": str(uuid.uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "student_id": random.choice(STUDENTS),
        "course_id": random.choice(COURSES),
        "event_type": event_type,
        "score": score,
        "duration_seconds": duration,
        "metadata": {
            "source": "simulator",
            "device": random.choice(["desktop", "laptop", "mobile"])
        }
    }

def main():
    interval = float(os.getenv("EVENT_INTERVAL_SECONDS", "1"))

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda value: dumps(value).encode("utf-8"),
        key_serializer=lambda value: value.encode("utf-8"),
        acks="all",
    )

    print(f"Producer conectado a {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"Publicando eventos en {TOPIC_EVENTS}. Ctrl+C para detener.")

    try:
        while True:
            event = generate_event()
            producer.send(
                TOPIC_EVENTS,
                key=event["student_id"],
                value=event,
            )
            producer.flush()
            print(
                f"[EVENTO] {event['student_id']} | "
                f"{event['event_type']} | "
                f"score={event['score']}"
            )
            time.sleep(interval)
    except KeyboardInterrupt:
        print("\nProducer detenido.")
    finally:
        producer.close()

if __name__ == "__main__":
    main()
