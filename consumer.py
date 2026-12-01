import json
import os
import signal
import sys
import time

from confluent_kafka import Consumer, KafkaError

from events import validate_event


def parse_event(raw):
    try:
        return validate_event(json.loads(raw))
    except (ValueError, TypeError, UnicodeDecodeError):
        return None


def build_consumer():
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS")
    if not bootstrap:
        print("Set KAFKA_BOOTSTRAP_SERVERS to the Kafka address.", file=sys.stderr)
        sys.exit(2)
    return Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": os.environ.get("KAFKA_GROUP_ID", "wikipulse-consumers"),
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })


def process_message(consumer, message, store=None):
    event = parse_event(message.value())
    if event is None:
        print(f"Skipped invalid message: partition={message.partition()} offset={message.offset()}", file=sys.stderr, flush=True)
    else:
        if store is not None:
            store.save(event)
        print(f"{event['event_id']}  {event['title']}  (partition {message.partition()}, offset {message.offset()})", flush=True)
    consumer.commit(message=message, asynchronous=False)
    return event is not None


def main():
    connection = None
    store = None
    if os.environ.get("DATABASE_URL"):
        from storage import EventStore, connect
        connection = connect()
        store = EventStore(connection)
    consumer = build_consumer()
    consumer.subscribe([os.environ.get("KAFKA_TOPIC", "wiki-edits")])
    delay = float(os.environ.get("WORKER_DELAY_SECONDS", "0"))
    running = True

    def stop(*args):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    print("Consumer started", flush=True)
    try:
        while running:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                if message.error().code() != KafkaError._PARTITION_EOF:
                    raise RuntimeError(str(message.error()))
                continue
            process_message(consumer, message, store)
            time.sleep(delay)
    finally:
        consumer.close()
        if connection:
            connection.close()


if __name__ == "__main__":
    main()
