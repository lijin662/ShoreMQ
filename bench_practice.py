"""Disposable PostgreSQL database only. Run from repository root."""
import os
from pathlib import Path
import subprocess
import tempfile
import time
import practice as p


def benchmark(db, directory, count):
    # Keep test data separate. Refuse any pre-existing business table or schema.
    db.execute("CREATE TABLE guest_profiles(id uuid PRIMARY KEY,personalized boolean)")
    db.execute("CREATE SCHEMA practice")
    p.setup(db)
    mq = p.Client(Path(directory)/"broker.sock")
    for _ in range(200):
        try:
            mq.subscribe(p.TOPIC,p.GROUP)
            break
        except OSError:
            time.sleep(.01)
    db.execute("INSERT INTO guest_profiles SELECT gen_random_uuid(),true FROM generate_series(1,%s)", (count,))
    db.execute("""INSERT INTO practice.events(profile_id,attempt_id,question,skill,correct)
                   SELECT id,gen_random_uuid(),'q','math',false FROM guest_profiles""")
    start = time.perf_counter()
    batches = 0
    while p.send(db,mq):
        if not p.consume(db,mq):
            raise RuntimeError("missing delivery")
        batches += 1
    elapsed = time.perf_counter()-start
    assert db.execute("SELECT count(*),sum(total),sum(errors) FROM practice.daily").fetchone()==(count,)*3
    assert db.execute("SELECT count(*) FROM practice.events WHERE NOT applied").fetchone()==(0,)
    print(f"{count} events, {batches} batches, {elapsed:.3f}s, {count/elapsed:.1f} events/s")


if __name__=="__main__":
    with tempfile.TemporaryDirectory(dir="/tmp") as root, p.psycopg.connect(
        os.environ["SHOREMQ_TEST_DSN"], autocommit=True
    ) as conn:
        if conn.execute("SELECT to_regclass('guest_profiles'),to_regnamespace('practice')").fetchone()!=(None,None):
            raise SystemExit("requires a fresh disposable database")
        broker = subprocess.Popen([Path("build/shoremq").resolve()], cwd=root)
        try:
            benchmark(conn, root, int(os.getenv("EVENTS","100000")))
        finally:
            broker.kill()
            broker.wait()
