import json
import tempfile
import unittest
from pathlib import Path

from replay import load_recording, replay_schedule


class ReplayTests(unittest.TestCase):
    def test_recording_limit_uses_most_recent_events(self):
        events = [dict(event_id=str(i), wiki="enwiki", title="Example", timestamp=i, is_bot=False) for i in range(3)]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "edits.jsonl"
            path.write_text("".join(json.dumps(event) + "\n" for event in events), encoding="utf-8")
            self.assertEqual(load_recording(path, 2), events[-2:])

    def test_delayed_source_events_do_not_add_artificial_waits(self):
        events = [{"timestamp": value} for value in (100, 110, 101, 120)]
        delays = [delay for delay, event in replay_schedule(events, 20)]
        self.assertEqual(delays, [0, 0.5, 0, 0.5])

    def test_incomplete_trailing_record_does_not_break_snapshot(self):
        event = dict(event_id="a", wiki="enwiki", title="Example", timestamp=1, is_bot=False)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "edits.jsonl"
            path.write_text(json.dumps(event) + '\n{"event_id":', encoding="utf-8")
            self.assertEqual(load_recording(path), [event])

    def test_malformed_complete_record_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "edits.jsonl"
            path.write_text("broken\n", encoding="utf-8")
            with self.assertRaises(json.JSONDecodeError):
                load_recording(path)


if __name__ == "__main__":
    unittest.main()
