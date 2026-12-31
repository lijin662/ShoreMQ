"""Read public notice feeds only. Run in a dedicated broker directory."""
import hashlib
import json
import re
import sqlite3
import sys
from pathlib import Path
from shoremq import Client

TOPIC = "notice.snapshot.v1"


def ingest(client, root):
    for path in sorted(Path(root).glob("*.json")):
        if not re.fullmatch(r"[a-z]+_.*\.json", path.name):
            continue
        try:
            with path.open("rb") as stream:
                import os
                version = os.fstat(stream.fileno()).st_mtime_ns
                raw = stream.read()
            obj = json.loads(raw.decode("utf-8-sig"))
        except (UnicodeError, ValueError):
            print("skipped invalid feed", path.name)
            continue
        if not isinstance(obj, dict) or not isinstance(obj.get("items"), list):
            continue
        rows = [[str(item.get(field) or "") for field in ("title", "url", "region")]
                for item in obj["items"] if isinstance(item, dict)]
        key = hashlib.sha256(path.name.encode() + str(version).encode() + raw).hexdigest()
        client.publish(TOPIC, key, [path.name, version, rows])


def project(client, db, group):
    client.subscribe(TOPIC, group)
    while (task := client.get(TOPIC, group)):
        source, version, rows = task.data
        with db:
            db.execute("BEGIN IMMEDIATE")
            prev = db.execute("SELECT version FROM progress WHERE src=? AND grp=?", (source, group)).fetchone()
            if not prev or version > prev[0]:
                if group == "search":
                    db.execute("DELETE FROM notices WHERE src=?", (source,))
                    db.executemany("INSERT INTO notices VALUES(?,?,?,?)", ((source, *r) for r in rows))
                db.execute("INSERT OR REPLACE INTO progress VALUES(?,?,?,?)", (source, group, version, len(rows)))
        client.finish(task)


if __name__ == "__main__":
    mq = Client()
    ingest(mq, sys.argv[1])
    db = sqlite3.connect("view.db")
    db.execute("CREATE TABLE IF NOT EXISTS progress(src,grp,version INTEGER,n,PRIMARY KEY(src,grp))")
    db.execute("CREATE VIRTUAL TABLE IF NOT EXISTS notices USING fts5(src UNINDEXED,title,url UNINDEXED,region,tokenize='trigram')")
    for group in ("search", "counts"):
        project(mq, db, group)
        print(group, mq.stats(TOPIC, group))
    print("indexed", db.execute("SELECT count(*) FROM notices").fetchone()[0],
          "counted", db.execute("SELECT sum(n) FROM progress WHERE grp='counts'").fetchone()[0])
