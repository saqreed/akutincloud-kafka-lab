import json
import os
import threading
import time
from contextlib import contextmanager
from typing import Iterator

import psycopg
from fastapi import FastAPI
from kafka import KafkaConsumer


DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://grades_user:grades_password@postgres:5432/grades_db",
)
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "student-grades")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "grades-data-service")

app = FastAPI(title="Kafka Lab Data Service")
stop_event = threading.Event()


@contextmanager
def get_connection() -> Iterator[psycopg.Connection]:
    with psycopg.connect(DATABASE_URL) as connection:
        yield connection


def ensure_schema() -> None:
    with get_connection() as connection:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS students (
                id SERIAL PRIMARY KEY,
                name VARCHAR(120) NOT NULL,
                group_name VARCHAR(40) NOT NULL,
                UNIQUE(name, group_name)
            )
            """
        )
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS grades (
                id SERIAL PRIMARY KEY,
                student_id INTEGER NOT NULL REFERENCES students(id),
                subject VARCHAR(120) NOT NULL,
                grade INTEGER NOT NULL CHECK (grade BETWEEN 1 AND 5),
                created_at TIMESTAMP NOT NULL DEFAULT NOW()
            )
            """
        )


def save_grade(event: dict) -> None:
    with get_connection() as connection:
        student = connection.execute(
            """
            INSERT INTO students (name, group_name)
            VALUES (%s, %s)
            ON CONFLICT (name, group_name)
            DO UPDATE SET name = EXCLUDED.name
            RETURNING id
            """,
            (event["student_name"], event["group_name"]),
        ).fetchone()
        connection.execute(
            """
            INSERT INTO grades (student_id, subject, grade)
            VALUES (%s, %s, %s)
            """,
            (student[0], event["subject"], event["grade"]),
        )


def consume_messages() -> None:
    while not stop_event.is_set():
        try:
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
                group_id=KAFKA_GROUP_ID,
                value_deserializer=lambda message: json.loads(message.decode("utf-8")),
                auto_offset_reset="earliest",
                enable_auto_commit=True,
            )
            for message in consumer:
                if stop_event.is_set():
                    break
                save_grade(message.value)
            consumer.close()
        except Exception as exc:
            print(f"Kafka consumer error: {exc}")
            time.sleep(5)


@app.on_event("startup")
def startup() -> None:
    ensure_schema()
    thread = threading.Thread(target=consume_messages, daemon=True)
    thread.start()


@app.on_event("shutdown")
def shutdown() -> None:
    stop_event.set()


@app.get("/health")
def health() -> dict[str, str]:
    with get_connection() as connection:
        connection.execute("SELECT 1")
    return {"status": "ok"}


@app.get("/grades")
def search_grades(student: str | None = None, subject: str | None = None):
    filters = []
    values = []
    if student:
        filters.append("s.name ILIKE %s")
        values.append(f"%{student}%")
    if subject:
        filters.append("g.subject ILIKE %s")
        values.append(f"%{subject}%")

    where_clause = f"WHERE {' AND '.join(filters)}" if filters else ""
    with get_connection() as connection:
        rows = connection.execute(
            f"""
            SELECT g.id, s.name, s.group_name, g.subject, g.grade, g.created_at
            FROM grades g
            JOIN students s ON s.id = g.student_id
            {where_clause}
            ORDER BY g.id DESC
            LIMIT 100
            """,
            values,
        ).fetchall()
    return [
        {
            "id": row[0],
            "student_name": row[1],
            "group_name": row[2],
            "subject": row[3],
            "grade": row[4],
            "created_at": row[5].isoformat(),
        }
        for row in rows
    ]


@app.get("/reports/{report_name}")
def report(report_name: str):
    queries = {
        "top-students": """
            SELECT s.name, s.group_name, ROUND(AVG(g.grade)::numeric, 2) AS average_grade
            FROM grades g
            JOIN students s ON s.id = g.student_id
            GROUP BY s.id
            ORDER BY average_grade DESC, s.name
            LIMIT 10
        """,
        "subject-average": """
            SELECT g.subject, ROUND(AVG(g.grade)::numeric, 2) AS average_grade, COUNT(*) AS grades_count
            FROM grades g
            GROUP BY g.subject
            ORDER BY average_grade DESC, g.subject
        """,
        "group-average": """
            SELECT s.group_name, ROUND(AVG(g.grade)::numeric, 2) AS average_grade, COUNT(*) AS grades_count
            FROM grades g
            JOIN students s ON s.id = g.student_id
            GROUP BY s.group_name
            ORDER BY average_grade DESC, s.group_name
        """,
    }
    if report_name not in queries:
        return {"available_reports": sorted(queries)}

    with get_connection() as connection:
        cursor = connection.execute(queries[report_name])
        rows = cursor.fetchall()
        columns = [column.name for column in cursor.description]
    return [dict(zip(columns, row)) for row in rows]
