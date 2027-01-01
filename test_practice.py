import os
import unittest
import tempfile
import time
from pathlib import Path
import subprocess
from uuid import uuid4


@unittest.skipUnless(os.getenv("SHOREMQ_TEST_DSN"), "requires empty PostgreSQL fixture")
class Practice(unittest.TestCase):
    def test_batch_recovery(self):
        import practice as p
        from unittest.mock import patch
        with tempfile.TemporaryDirectory(dir="/tmp") as base, p.psycopg.connect(
            os.environ["SHOREMQ_TEST_DSN"], autocommit=True
        ) as db:
            with db.transaction(force_rollback=True):
                db.execute("CREATE TABLE guest_profiles(id uuid primary key,personalized boolean)")
                p.setup(db)
                user = uuid4()
                db.execute("INSERT INTO guest_profiles VALUES(%s,true)", (user,))
                db.execute("""INSERT INTO practice.events(profile_id,attempt_id,question,skill,correct)
                              SELECT %s,gen_random_uuid(),'q','math',mod(i,2)=0 FROM generate_series(1,257) i""", (user,))
                mq = p.Client(Path(base)/"broker.sock")
                with self.assertRaises(OSError):
                    p.send(db, mq)
                db.execute("UPDATE practice.batches SET retry_at=now()")
                broker = subprocess.Popen([Path("build/shoremq").resolve()], cwd=base)
                try:
                    for _ in range(200):
                        try:
                            mq.subscribe(p.TOPIC,p.GROUP)
                            break
                        except OSError:
                            time.sleep(.01)
                    self.assertTrue(p.send(db,mq))
                    db.execute("UPDATE practice.batches SET retry_at=now()")
                    self.assertTrue(p.send(db,mq))
                    with patch.object(mq, "finish", side_effect=TimeoutError):
                        with self.assertRaises(TimeoutError):
                            p.consume(db,mq)
                    self.assertTrue(p.consume(db,mq))
                    self.assertEqual(db.execute("SELECT total,errors FROM practice.daily").fetchone(), (256,128))
                    self.assertTrue(p.send(db,mq))
                    db.execute("DELETE FROM guest_profiles")
                    self.assertTrue(p.consume(db,mq))
                    for table in ("events","daily","batches"):
                        self.assertEqual(db.execute("SELECT count(*) FROM practice."+table).fetchone()[0],0)
                finally:
                    broker.kill()
                    broker.wait()
