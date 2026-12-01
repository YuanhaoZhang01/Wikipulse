import unittest
from unittest.mock import Mock

from consumer import process_message


class ConsumerTests(unittest.TestCase):
    def test_database_failure_prevents_offset_commit(self):
        consumer = Mock()
        message = Mock()
        message.value.return_value = b'{"event_id":"a","wiki":"enwiki","title":"X","timestamp":1,"is_bot":false}'
        store = Mock()
        store.save.side_effect = RuntimeError("database down")
        with self.assertRaises(RuntimeError):
            process_message(consumer, message, store)
        consumer.commit.assert_not_called()

    def test_database_save_happens_before_offset_commit(self):
        calls = []
        consumer = Mock()
        consumer.commit.side_effect = lambda **kwargs: calls.append("commit")
        message = Mock()
        message.value.return_value = b'{"event_id":"a","wiki":"enwiki","title":"X","timestamp":1,"is_bot":false}'
        store = Mock()
        store.save.side_effect = lambda event: calls.append("save")
        process_message(consumer, message, store)
        self.assertEqual(calls, ["save", "commit"])


if __name__ == "__main__":
    unittest.main()
