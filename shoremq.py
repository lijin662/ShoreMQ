import base64
import json
import socket
from dataclasses import dataclass


@dataclass(frozen=True)
class Task:
    topic: str
    group: str
    id: int
    token: str
    attempt: int
    data: object


class Client:
    def __init__(self, path="broker.sock"):
        self.path = str(path)

    def call(self, *parts):
        fields = [str(x) for x in parts]
        if any(not x or any(c.isspace() or c == '\0' for c in x) for x in fields):
            raise ValueError("invalid field")
        line = (" ".join(fields) + "\n").encode()
        if len(line) > 4 * 1024**2:
            raise ValueError("frame too large")
        with socket.socket(socket.AF_UNIX) as s:
            s.settimeout(8)
            s.connect(self.path)
            s.sendall(line)
            with s.makefile("rb") as f:
                reply = f.readline()
        if not reply.endswith(b"\n"):
            raise ConnectionError("incomplete reply")
        status, *values = reply.decode().split()
        if status == "ERR":
            raise RuntimeError(values[0])
        return values

    def publish(self, topic, key, data, due_ms=0):
        raw = json.dumps(data, sort_keys=True, ensure_ascii=False, allow_nan=False).encode()
        return int(self.call("PUB", topic, key, due_ms, base64.b64encode(raw).decode())[0])

    def subscribe(self, topic, group):
        self.call("SUB", topic, group)

    def get(self, topic, group, lease_ms=30000):
        row = self.call("GET", topic, group, lease_ms)
        if row:
            mid, token, attempt, body = row
            return Task(topic, group, int(mid), token, int(attempt), json.loads(base64.b64decode(body)))

    def finish(self, task, op="ACK", ms=0):
        if op not in ("ACK", "FAIL", "EXTEND"):
            raise ValueError(op)
        self.call(op, task.topic, task.group, task.id, task.token, ms)

    def stats(self, topic, group):
        return {k: int(n) for k, n in (v.split("=") for v in self.call("STATS", topic, group))}
