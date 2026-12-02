import os
from pathlib import Path

import psycopg
from confluent_kafka import Consumer, TopicPartition
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse

from storage import connect, dashboard_data, latest_edits


app = FastAPI()


@app.get("/", response_class=HTMLResponse)
def home():
    return Path(__file__).with_name("dashboard.html").read_text(encoding="utf-8")


@app.get("/health")
def health():
    try:
        with connect() as connection:
            connection.execute("SELECT 1")
        return {"status": "ok"}
    except (psycopg.Error, KeyError) as error:
        raise HTTPException(status_code=503, detail="Database unavailable") from error


@app.get("/api/stats")
def stats():
    try:
        with connect() as connection:
            return dashboard_data(connection)
    except psycopg.Error as error:
        raise HTTPException(status_code=503, detail="Database not ready") from error


@app.get("/api/lag")
def lag():
    client = None
    try:
        client = Consumer({
            "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            "group.id": os.environ.get("KAFKA_GROUP_ID", "wikipulse-consumers"),
            "enable.auto.commit": False,
            "socket.timeout.ms": 3000,
        })
        topic = os.environ.get("KAFKA_TOPIC", "wiki-edits")
        metadata = client.list_topics(topic, timeout=3)
        topic_metadata = metadata.topics[topic]
        if topic_metadata.error:
            raise RuntimeError(str(topic_metadata.error))
        partitions = [TopicPartition(topic, number) for number in topic_metadata.partitions]
        committed = client.committed(partitions, timeout=3)
        rows = []
        for partition in committed:
            low, high = client.get_watermark_offsets(partition, timeout=3)
            offset = max(low, partition.offset) if partition.offset >= 0 else low
            rows.append(dict(partition=partition.partition, committed=offset, end=high, lag=max(0, high - offset)))
        return dict(available=True, total=sum(row["lag"] for row in rows), partitions=rows)
    except Exception as error:
        return dict(available=False, total=None, error=str(error))
    finally:
        if client is not None:
            client.close()


@app.get("/api/edits")
def edits(title: str = ""):
    try:
        with connect() as connection:
            return latest_edits(connection, title)
    except psycopg.Error as error:
        raise HTTPException(status_code=503, detail="Database not ready") from error
