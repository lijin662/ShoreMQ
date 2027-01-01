"""Run separately from the API. Each queued reference covers up to 256 attempts."""
import logging
import os
from pathlib import Path
import sys
import time
from uuid import uuid4

import psycopg
from shoremq import Client

TOPIC = "practice.batch.v1"
GROUP = "practice.daily.v1"


def setup(db):
    db.execute(Path(__file__).with_suffix(".sql").read_text())


def send(db, mq):
    # Reserve work, release locks before socket IO. Recover abandoned batches.
    with db.transaction():
        row = db.execute("""SELECT id FROM practice.batches WHERE retry_at<=now()
            ORDER BY retry_at LIMIT 1 FOR UPDATE SKIP LOCKED""").fetchone()
        n = 256
        if row:
            batch = row[0]
        else:
            batch = uuid4()
            n = db.execute("""WITH todo AS (
                SELECT id FROM practice.events WHERE batch IS NULL ORDER BY id
                LIMIT 256 FOR UPDATE SKIP LOCKED)
                UPDATE practice.events e SET batch=%s FROM todo WHERE e.id=todo.id""",
                           (batch,)).rowcount
            if not n:
                return False
            db.execute("INSERT INTO practice.batches(id) VALUES(%s)", (batch,))
        db.execute("UPDATE practice.batches SET retry_at=now()+interval '60 seconds' WHERE id=%s",
                   (batch,))
    # A fresh delivery ID lets a lost/dead delivery be recovered. The database
    # batch ID, not the transport ID, protects downstream side effects.
    mq.publish(TOPIC, uuid4().hex, str(batch))
    return n


def consume(db, mq):
    task = mq.get(TOPIC, GROUP)
    if not task:
        return False
    with db.transaction():
        if db.execute("DELETE FROM practice.batches WHERE id=%s RETURNING id", (task.data,)).fetchone():
            # Serialize consent changes/deletion with materialization in stable order.
            db.execute("""SELECT id FROM guest_profiles WHERE id IN
                (SELECT profile_id FROM practice.events WHERE batch=%s AND NOT applied)
                ORDER BY id FOR UPDATE""", (task.data,)).fetchall()
            db.execute("""WITH incoming AS (
                UPDATE practice.events SET applied=true WHERE batch=%s AND NOT applied
                RETURNING profile_id,submitted,skill,correct)
                INSERT INTO practice.daily AS d
                SELECT profile_id,(submitted AT TIME ZONE 'UTC')::date,skill,
                       count(*),count(*) FILTER (WHERE NOT correct)
                FROM incoming JOIN guest_profiles p ON p.id=profile_id
                WHERE p.personalized GROUP BY 1,2,3 ORDER BY 1,2,3
                ON CONFLICT(profile_id,day,skill) DO UPDATE SET
                total=d.total+excluded.total, errors=d.errors+excluded.errors""", (task.data,))
    mq.finish(task)
    return True


def main():
    mq = Client(os.environ.get("SHOREMQ_SOCKET", "broker.sock"))
    while True:
        try:
            with psycopg.connect(os.environ["SHOREMQ_DSN"], autocommit=True) as db:
                if sys.argv[1:] == ["init"]:
                    setup(db)
                    return
                mq.subscribe(TOPIC, GROUP)
                maintenance = time.monotonic() + 60
                while True:
                    if time.monotonic() >= maintenance:
                        mq.call("TRIM", TOPIC, 86400000)
                        maintenance = time.monotonic() + 60
                    sent = send(db, mq)
                    received = consume(db, mq)
                    if not received and not sent:
                        time.sleep(.25)
                    elif 0 < sent < 256:
                        # Coalesce light traffic instead of fsync per answer.
                        time.sleep(.05)
        except (OSError, RuntimeError, psycopg.Error) as error:
            if sys.argv[1:]:
                raise
            logging.warning("worker retry: %s", type(error).__name__)
            time.sleep(2)


if __name__ == "__main__":
    main()
