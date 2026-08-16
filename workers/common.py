import json
import os
from dotenv import load_dotenv

load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_EVENTS = os.getenv("KAFKA_TOPIC_EVENTS", "academic-events")
TOPIC_RESULTS = os.getenv("KAFKA_TOPIC_RESULTS", "academic-results")
TOPIC_ALERTS = os.getenv("KAFKA_TOPIC_ALERTS", "student-alerts")

POSTGRES = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB", "rendimiento_academico"),
    "user": os.getenv("POSTGRES_USER", "postgres"),
    "password": os.getenv("POSTGRES_PASSWORD", "postgres"),
}

def dumps(data):
    return json.dumps(data, ensure_ascii=False)
