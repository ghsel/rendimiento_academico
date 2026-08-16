from fastapi import FastAPI
import psycopg

from workers.common import POSTGRES

app = FastAPI(
    title="API - Analítica de desempeño académico",
    version="1.0.0",
)

def db():
    return psycopg.connect(**POSTGRES)

@app.get("/")
def root():
    return {
        "project": "rendimiento_academico",
        "status": "running"
    }

@app.get("/students")
def students():
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT student_id, full_name, career, semester
                FROM students
                ORDER BY student_id
            """)
            rows = cur.fetchall()

    return [
        {
            "student_id": r[0],
            "full_name": r[1],
            "career": r[2],
            "semester": r[3],
        }
        for r in rows
    ]

@app.get("/metrics")
def metrics():
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT student_id, events_count, average_score,
                       participation_count, total_duration_seconds,
                       risk_level, last_event_at
                FROM student_metrics
                ORDER BY student_id
            """)
            rows = cur.fetchall()

    return [
        {
            "student_id": r[0],
            "events_count": r[1],
            "average_score": float(r[2]) if r[2] is not None else None,
            "participation_count": r[3],
            "total_duration_seconds": r[4],
            "risk_level": r[5],
            "last_event_at": r[6],
        }
        for r in rows
    ]

@app.get("/alerts")
def alerts(limit: int = 20):
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT id, student_id, alert_type, message, created_at
                FROM student_alerts
                ORDER BY created_at DESC
                LIMIT %s
            """, (limit,))
            rows = cur.fetchall()

    return [
        {
            "id": r[0],
            "student_id": r[1],
            "alert_type": r[2],
            "message": r[3],
            "created_at": r[4],
        }
        for r in rows
    ]
