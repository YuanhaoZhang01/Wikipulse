import os
import socket
import time

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from anomaly import AnomalyDetector
from events import validate_event


SCHEMA = """
CREATE TABLE IF NOT EXISTS edits (
    event_id TEXT PRIMARY KEY,
    wiki TEXT NOT NULL,
    title TEXT NOT NULL,
    event_timestamp BIGINT NOT NULL,
    is_bot BOOLEAN NOT NULL,
    old_length BIGINT,
    new_length BIGINT,
    bytes_changed BIGINT,
    suspicious BOOLEAN NOT NULL,
    anomaly_score DOUBLE PRECISION,
    detection_method TEXT NOT NULL,
    reason TEXT NOT NULL,
    payload JSONB NOT NULL,
    worker TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS edits_event_timestamp_idx ON edits(event_timestamp);
CREATE INDEX IF NOT EXISTS edits_ingested_at_idx ON edits(ingested_at);
"""


def connect(dsn=None):
    return psycopg.connect(dsn or os.environ["DATABASE_URL"], autocommit=True, row_factory=dict_row, connect_timeout=5)


def initialize(connection):
    with connection.transaction():
        connection.execute("SELECT pg_advisory_xact_lock(4207001)")
        connection.execute(SCHEMA)


class EventStore:
    def __init__(self, connection):
        self.connection = connection
        self.detector = AnomalyDetector()
        self.trained_at = 0
        initialize(connection)

    def save(self, event):
        validate_event(event)
        if time.monotonic() - self.trained_at > 30:
            history = self.connection.execute(
                "SELECT old_length, new_length, bytes_changed, is_bot FROM edits WHERE old_length IS NOT NULL AND new_length IS NOT NULL ORDER BY ingested_at DESC LIMIT 500"
            ).fetchall()
            self.detector.train(history)
            self.trained_at = time.monotonic()
        result = self.detector.score(event)
        row = self.connection.execute(
            """
            INSERT INTO edits
                (event_id, wiki, title, event_timestamp, is_bot, old_length, new_length, bytes_changed,
                 suspicious, anomaly_score, detection_method, reason, payload, worker)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING RETURNING event_id
            """,
            (event["event_id"], event["wiki"], event["title"], event["timestamp"], event["is_bot"],
             event.get("old_length"), event.get("new_length"), event.get("bytes_changed"),
             result["suspicious"], result["score"], result["method"], result["reason"],
             Jsonb(event), socket.gethostname()),
        ).fetchone()
        return row is not None


def latest_edits(connection, title=""):
    return connection.execute(
        """
        SELECT event_id, wiki, title, is_bot, event_timestamp, bytes_changed,
            suspicious, detection_method, reason, payload->>'replay_run' AS replay_run,
            payload->>'user' AS editor, payload->>'revision_id' AS revision_id,
            payload->>'server_name' AS server_name
        FROM edits WHERE title ILIKE %s ORDER BY ingested_at DESC LIMIT 20
        """,
        (f"%{title}%",),
    ).fetchall()


def dashboard_data(connection):
    totals = connection.execute(
        """
        SELECT COUNT(*) AS total,
            COUNT(*) FILTER (WHERE event_timestamp >= EXTRACT(EPOCH FROM NOW()) - 300) AS recent,
            COUNT(*) FILTER (WHERE event_timestamp >= EXTRACT(EPOCH FROM NOW()) - 300 AND is_bot) AS bots,
            COUNT(*) FILTER (WHERE event_timestamp >= EXTRACT(EPOCH FROM NOW()) - 300 AND suspicious) AS suspicious,
            COUNT(DISTINCT worker) FILTER (WHERE ingested_at >= NOW() - INTERVAL '30 seconds') AS recent_workers
        FROM edits
        """
    ).fetchone()
    trends = connection.execute(
        """
        SELECT wiki, title, COUNT(*) AS edits FROM edits
        WHERE event_timestamp >= EXTRACT(EPOCH FROM NOW()) - 300
        GROUP BY wiki, title ORDER BY edits DESC, wiki, title LIMIT 10
        """
    ).fetchall()
    languages = connection.execute(
        """
        SELECT wiki, COUNT(*) AS edits FROM edits
        WHERE event_timestamp >= EXTRACT(EPOCH FROM NOW()) - 300
        GROUP BY wiki ORDER BY edits DESC LIMIT 10
        """
    ).fetchall()
    latest = latest_edits(connection)
    suspicious = connection.execute(
        """
        SELECT event_id, wiki, title, bytes_changed, reason, detection_method FROM edits
        WHERE suspicious AND event_timestamp >= EXTRACT(EPOCH FROM NOW()) - 300
        ORDER BY ingested_at DESC LIMIT 10
        """
    ).fetchall()
    return dict(totals=totals, trends=trends, languages=languages, latest=latest, suspicious=suspicious)
