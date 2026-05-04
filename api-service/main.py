import json
import os
from functools import lru_cache

import httpx
from fastapi import FastAPI
from kafka import KafkaProducer
from pydantic import BaseModel, Field


KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "student-grades")
DATA_SERVICE_URL = os.getenv("DATA_SERVICE_URL", "http://data-service:8001")

app = FastAPI(title="Kafka Lab API Service")


class GradeEvent(BaseModel):
    student_name: str = Field(min_length=1, max_length=120)
    group_name: str = Field(min_length=1, max_length=40)
    subject: str = Field(min_length=1, max_length=120)
    grade: int = Field(ge=1, le=5)


@lru_cache
def get_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/grades", status_code=202)
def add_grade(event: GradeEvent) -> dict[str, str]:
    payload = event.model_dump()
    future = get_producer().send(KAFKA_TOPIC, payload)
    future.get(timeout=10)
    return {"status": "queued"}


@app.get("/grades")
def search_grades(student: str | None = None, subject: str | None = None):
    with httpx.Client(timeout=10) as client:
        response = client.get(
            f"{DATA_SERVICE_URL}/grades",
            params={"student": student, "subject": subject},
        )
        response.raise_for_status()
        return response.json()


@app.get("/reports/{report_name}")
def get_report(report_name: str):
    with httpx.Client(timeout=10) as client:
        response = client.get(f"{DATA_SERVICE_URL}/reports/{report_name}")
        response.raise_for_status()
        return response.json()
