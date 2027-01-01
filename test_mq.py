import concurrent.futures
import subprocess
import tempfile
import time
import unittest
from pathlib import Path
from shoremq import Client


class Broker(unittest.TestCase):
    def start(self):
        self.p = subprocess.Popen([Path("build/shoremq").resolve()], cwd=self.tmp.name)
        for _ in range(150):
            if self.p.poll() is not None:
                self.fail("startup failed")
            try:
                self.c.stats("a", "g")
                return
            except OSError:
                time.sleep(.02)
        self.fail("startup timeout")

    def stop(self):
        self.p.kill()
        self.p.wait()

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(self.tmp.cleanup)
        self.c = Client(Path(self.tmp.name) / "broker.sock")
        self.start()
        self.addCleanup(self.stop)

    def test_crash(self):
        c = self.c
        c.subscribe("a", "g")
        mid = c.publish("a", "key", {"x": 1})
        c.subscribe("a", "h")
        c.finish(c.get("a", "h"))
        old = c.get("a", "g", 80)
        self.stop()
        time.sleep(.1)
        self.start()
        self.assertIsNone(c.get("a", "h"))
        new = c.get("a", "g")
        self.assertEqual((new.id, new.attempt), (mid, 2))
        with self.assertRaisesRegex(RuntimeError, "stale"):
            c.finish(old)
        c.finish(new)

    def test_retry(self):
        c = self.c
        c.subscribe("a", "g")
        mid = c.publish("a", "key", {}, int(time.time()*1000)+150)
        self.assertIsNone(c.get("a", "g"))
        time.sleep(.18)
        for _ in range(3):
            task = c.get("a", "g")
            c.finish(task, "EXTEND", 5000)
            c.finish(task, "FAIL")
        self.assertEqual(c.call("DEAD", "a", "g"), [str(mid)])
        c.call("REPLAY", "a", "g", mid)
        self.assertEqual(c.get("a", "g").attempt, 1)

    def test_trim(self):
        c = self.c
        for g in ("x", "y"):
            c.subscribe("a", g)
        c.publish("a", "a", 1)
        c.publish("a", "b", 2)
        c.finish(c.get("a","x"))
        time.sleep(.02)
        self.assertEqual(c.call("TRIM","a",5), ["0"])
        c.finish(c.get("a","y"))
        time.sleep(.02)
        self.assertEqual(c.call("TRIM","a",5), ["1"])
        c.subscribe("a","new")
        self.assertEqual(c.get("a","new").data, 2)

    def test_race(self):
        c = self.c
        c.subscribe("a", "g")
        with concurrent.futures.ThreadPoolExecutor(8) as pool:
            ids = list(pool.map(lambda i: c.publish("a", str(i%20), {}), range(100)))
            self.assertEqual(len(set(ids)), 20)
            tasks = list(pool.map(lambda _: c.get("a", "g"), range(30)))
            self.assertEqual(len([x for x in tasks if x]), 20)
            self.assertEqual({x.id for x in tasks if x}, set(ids))
        with self.assertRaisesRegex(RuntimeError, "conflict"):
            c.publish("a", "1", "changed")
