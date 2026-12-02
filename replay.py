import argparse
import json
import os
import time
import uuid
from pathlib import Path

from confluent_kafka import Producer

from events import replay_event, validate_event


def load_recording(path, limit=0):
    lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
    events = []
    for index, line in enumerate(lines):
        if not line.strip():
            continue
        try:
            events.append(validate_event(json.loads(line)))
        except json.JSONDecodeError:
            if index == len(lines) - 1 and not line.endswith("\n"):
                break
            raise
    return events[-limit:] if limit else events


def replay_schedule(events, speed):
    previous = events[0]["timestamp"]
    for event in events:
        timestamp = event["timestamp"]
        yield max(0, timestamp - previous) / speed, event
        previous = max(previous, timestamp)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("file", type=Path)
    parser.add_argument("--speed", type=float, default=20)
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--limit", type=int, default=0)
    args = parser.parse_args()
    if args.speed <= 0 or args.repeat < 1:
        parser.error("--speed and --repeat must be positive")
    if args.limit < 0:
        parser.error("--limit must be zero (all records) or positive")
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS")
    if not bootstrap:
        parser.error("Set KAFKA_BOOTSTRAP_SERVERS")
    events = load_recording(args.file, args.limit)
    if not events:
        parser.error("The recording contains no events")
    producer = Producer({
        "bootstrap.servers": bootstrap,
        "enable.idempotence": True,
        "message.timeout.ms": 15000,
    })
    failures = []
    delivered = 0

    def on_delivery(error, message):
        nonlocal delivered
        if error:
            failures.append(str(error))
        else:
            delivered += 1

    topic = os.environ.get("KAFKA_TOPIC", "wiki-edits")
    run_id = uuid.uuid4().hex[:12]
    print(f"Replay run={run_id} events={len(events) * args.repeat} speed={args.speed}x", flush=True)
    try:
        index = 0
        for cycle in range(args.repeat):
            for delay, event in replay_schedule(events, args.speed):
                time.sleep(delay)
                payload = replay_event(event, run_id, index)
                while True:
                    try:
                        producer.produce(topic, key=payload["event_id"], value=json.dumps(payload).encode(), on_delivery=on_delivery)
                        break
                    except BufferError:
                        producer.poll(0.1)
                producer.poll(0)
                if failures:
                    raise RuntimeError(failures[0])
                index += 1
        pending = producer.flush(20)
        if pending or failures:
            raise RuntimeError(f"Replay delivery failed: pending={pending}, errors={failures[:3]}")
        print(f"Confirmed {delivered} events. Replay run: {run_id}", flush=True)
    finally:
        producer.flush(20)


if __name__ == "__main__":
    main()
