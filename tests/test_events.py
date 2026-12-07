import unittest

from events import normalize_event, replay_event, validate_event


class EventTests(unittest.TestCase):
    def test_normalization_preserves_revision_identity(self):
        raw = {
            "meta": {"id": "a"},
            "wiki": "enwiki",
            "title": "Wikipedia:Sandbox",
            "timestamp": 123,
            "bot": False,
            "user": "Yuanhao1127",
            "server_name": "en.wikipedia.org",
            "revision": {"old": 10, "new": 11},
        }
        event = normalize_event(raw)
        self.assertEqual(event["user"], "Yuanhao1127")
        self.assertEqual(event["revision_id"], 11)
        self.assertEqual(event["server_name"], "en.wikipedia.org")

    def test_normalization_keeps_old_fields_and_edit_sizes(self):
        raw = {
            "meta": {"id": "a"},
            "wiki": "enwiki",
            "title": "Example",
            "timestamp": 123,
            "bot": False,
            "length": {"old": 2000, "new": 100},
        }
        event = normalize_event(raw)
        self.assertEqual(event["event_id"], "a")
        self.assertEqual(event["bytes_changed"], -1900)
        self.assertFalse(event["is_bot"])

    def test_validation_accepts_legacy_event(self):
        event = dict(event_id="a", wiki="enwiki", title="Example", timestamp=1, is_bot=False)
        self.assertEqual(validate_event(event), event)

    def test_invalid_field_types_are_rejected(self):
        base = dict(event_id="a", wiki="enwiki", title="Example", timestamp=1, is_bot=False)
        for changes in [{"timestamp": True}, {"is_bot": "false"}, {"event_id": ""}]:
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                validate_event({**base, **changes})

    def test_replay_gets_unique_identity_and_fresh_timestamp(self):
        source = dict(event_id="a", wiki="enwiki", title="Example", timestamp=1, is_bot=False)
        first = replay_event(source, "run", 0, 500)
        second = replay_event(source, "run", 1, 501)
        self.assertNotEqual(first["event_id"], second["event_id"])
        self.assertEqual(first["source_event_id"], "a")
        self.assertEqual(first["timestamp"], 500)
        self.assertEqual(source["timestamp"], 1)


if __name__ == "__main__":
    unittest.main()
