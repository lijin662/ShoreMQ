"""PostgreSQL adapter. Use a dedicated schema, and an autocommit psycopg connection."""
import os
import sys
import psycopg
from psycopg.types.json import Jsonb
from shorely import ingest, TOPIC
from shoremq import Client


def setup(db):
    with db.transaction():
        db.execute("CREATE SCHEMA IF NOT EXISTS shoremq")
        db.execute("""CREATE TABLE IF NOT EXISTS shoremq.outbox(
            id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            topic text NOT NULL, event_key text NOT NULL, payload jsonb NOT NULL,
            sent_at timestamptz, UNIQUE(topic,event_key))""")
        db.execute("CREATE INDEX IF NOT EXISTS unsent ON shoremq.outbox(id) WHERE sent_at IS NULL")
        db.execute("""CREATE TABLE IF NOT EXISTS shoremq.progress(
            src text, grp text, version bigint NOT NULL, n integer NOT NULL,
            PRIMARY KEY(src,grp))""")
        db.execute("""CREATE TABLE IF NOT EXISTS shoremq.notices(
            src text, title text, url text, region text)""")
        db.execute("CREATE INDEX IF NOT EXISTS notice_source ON shoremq.notices(src)")


class Outbox:
    def __init__(self, db):
        self.db = db

    def publish(self, topic, key, data):
        row = self.db.execute("""INSERT INTO shoremq.outbox AS o(topic,event_key,payload)
            VALUES(%s,%s,%s) ON CONFLICT(topic,event_key) DO UPDATE SET payload=o.payload
            WHERE o.payload=excluded.payload RETURNING id""", (topic, key, Jsonb(data))).fetchone()
        if not row:
            raise ValueError("conflicting event")


def relay(db, mq):
    with db.transaction():
        row = db.execute("""SELECT id,topic,event_key,payload FROM shoremq.outbox
            WHERE sent_at IS NULL ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED""").fetchone()
        if not row:
            return False
        mid, topic, key, payload = row
        mq.publish(topic, key, payload)
        db.execute("UPDATE shoremq.outbox SET sent_at=now() WHERE id=%s", (mid,))
        return True


def apply_snapshot(db, group, data):
    source, version, rows = data
    with db.transaction():
        changed = db.execute("""INSERT INTO shoremq.progress AS p VALUES(%s,%s,%s,%s)
            ON CONFLICT(src,grp) DO UPDATE SET version=excluded.version,n=excluded.n
            WHERE p.version<excluded.version RETURNING src""",
            (source, group, version, len(rows))).fetchone()
        if changed and group == "search":
            db.execute("DELETE FROM shoremq.notices WHERE src=%s", (source,))
            with db.cursor() as cur:
                cur.executemany("INSERT INTO shoremq.notices VALUES(%s,%s,%s,%s)",
                                [(source, *row) for row in rows])


def run(db, mq, folder):
    setup(db)
    ingest(Outbox(db), folder)
    while relay(db, mq):
        pass
    for group in ("search", "counts"):
        mq.subscribe(TOPIC, group)
        while (task := mq.get(TOPIC, group)):
            apply_snapshot(db, group, task.data)
            mq.finish(task)
    print(db.execute("""SELECT (SELECT count(*) FROM shoremq.notices),
        sum(n) FROM shoremq.progress WHERE grp='counts'""").fetchone())


if __name__ == "__main__":
    with psycopg.connect(os.environ["SHOREMQ_DSN"], autocommit=True) as conn:
        run(conn, Client(), sys.argv[1])
