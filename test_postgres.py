import os
import unittest
from uuid import uuid4
from unittest.mock import Mock


@unittest.skipUnless(os.getenv("SHOREMQ_TEST_DSN"), "requires disposable PostgreSQL")
class Transactions(unittest.TestCase):
    def test_recovery(self):
        from postgres import psycopg, setup, Outbox, relay, apply_snapshot
        with psycopg.connect(os.environ["SHOREMQ_TEST_DSN"], autocommit=True) as db:
            setup(db)
            out = Outbox(db)
            key = uuid4().hex
            db.execute("CREATE TEMP TABLE business(id text)")
            with db.transaction(force_rollback=True):
                db.execute("INSERT INTO business VALUES(%s)", (key,))
                out.publish("test", key, {})
            self.assertFalse(db.execute("SELECT * FROM business").fetchone())
            self.assertFalse(db.execute("SELECT id FROM shoremq.outbox WHERE event_key=%s", (key,)).fetchone())
            out.publish("test", key, {})
            mq = Mock()
            mq.publish.side_effect = [TimeoutError, 1]
            with self.assertRaises(TimeoutError):
                relay(db, mq)
            self.assertTrue(relay(db, mq))
            self.assertEqual(mq.publish.call_args_list[0], mq.publish.call_args_list[1])
            self.assertFalse(relay(db, mq))
            for version in (2, 2, 1):
                apply_snapshot(db, "search", [key, version, [[str(version), "", ""]]])
            self.assertEqual(db.execute("SELECT title FROM shoremq.notices WHERE src=%s", (key,)).fetchall(), [("2",)])
