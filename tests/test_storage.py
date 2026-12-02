import os
import time
import unittest
import uuid

from psycopg import sql

from storage import EventStore, connect, dashboard_data, latest_edits


@unittest.skipUnless(os.environ.get("TEST_DATABASE_URL"), "Set TEST_DATABASE_URL for PostgreSQL integration tests")
class StorageTests(unittest.TestCase):
    def setUp(self):
        self.connection = connect(os.environ["TEST_DATABASE_URL"])
        self.schema = "test_" + uuid.uuid4().hex
        self.connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(self.schema)))
        self.connection.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(self.schema)))
        self.store = EventStore(self.connection)

    def tearDown(self):
        self.connection.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(self.schema)))
        self.connection.close()

    def test_retry_does_not_duplicate_counts(self):
        event = dict(event_id="a", wiki="enwiki", title="Example", timestamp=int(time.time()), is_bot=True)
        self.assertTrue(self.store.save(event))
        self.assertFalse(self.store.save(event))
        data = dashboard_data(self.connection)
        self.assertEqual(data["totals"]["total"], 1)
        self.assertEqual(data["totals"]["bots"], 1)
        self.assertEqual(data["trends"][0]["edits"], 1)

    def test_old_events_are_excluded_from_five_minute_window(self):
        self.store.save(dict(event_id="old", wiki="enwiki", title="Old", timestamp=1, is_bot=False))
        data = dashboard_data(self.connection)
        self.assertEqual(data["totals"]["total"], 1)
        self.assertEqual(data["totals"]["recent"], 0)
        self.assertEqual(data["trends"], [])

    def test_page_search_finds_sandbox_among_other_edits(self):
        for index, title in enumerate(["Wikipedia:Sandbox", "Other page"]):
            self.store.save(dict(event_id=str(index), wiki="enwiki", title=title, timestamp=int(time.time()), is_bot=False))
        rows = latest_edits(self.connection, "sandbox")
        self.assertEqual([row["title"] for row in rows], ["Wikipedia:Sandbox"])


if __name__ == "__main__":
    unittest.main()
