import time


def validate_event(event):
    if not isinstance(event, dict):
        raise ValueError("Event must be a JSON object")
    for field in ("event_id", "wiki", "title"):
        if not isinstance(event.get(field), str) or not event[field].strip():
            raise ValueError(f"Invalid {field}")
    if type(event.get("timestamp")) is not int or event["timestamp"] < 0:
        raise ValueError("Invalid timestamp")
    if type(event.get("is_bot")) is not bool:
        raise ValueError("Invalid is_bot")
    for field in ("old_length", "new_length", "bytes_changed"):
        if event.get(field) is not None and type(event[field]) is not int:
            raise ValueError(f"Invalid {field}")
    return event


def normalize_event(raw):
    lengths = raw.get("length") or {}
    old_length = lengths.get("old")
    new_length = lengths.get("new")
    delta = None
    if type(old_length) is int and type(new_length) is int:
        delta = new_length - old_length
    return validate_event({
        "event_id": raw["meta"]["id"],
        "wiki": raw["wiki"],
        "title": raw["title"],
        "timestamp": raw["timestamp"],
        "is_bot": raw["bot"],
        "old_length": old_length,
        "new_length": new_length,
        "bytes_changed": delta,
        "user": raw.get("user"),
        "revision_id": (raw.get("revision") or {}).get("new"),
        "server_name": raw.get("server_name"),
    })


def replay_event(event, run_id, index, timestamp=None):
    validate_event(event)
    return {
        **event,
        "event_id": f"replay-{run_id}-{index}",
        "source_event_id": event["event_id"],
        "source_timestamp": event["timestamp"],
        "timestamp": int(time.time()) if timestamp is None else timestamp,
        "replay_run": run_id,
    }
