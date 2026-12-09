"""Create a real two-round WAL scenario for continuation tests.

The field station archives one WAL before a checkpoint and one after it:

  main1.db        checkpointed main database before round 1
  round1.wal      all commits since that checkpoint
  main2.db        main database after a TRUNCATE checkpoint of round 1
                  (this is the "hand-over sheet" digest source)
  round2.wal      commits written after that checkpoint (fresh generation)

Returns a dict with those paths.
"""

import hashlib
import os
import shutil
import sqlite3


def _sha(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def make_two_round_wal(work_dir, prefix="two", page_size=4096,
                       rows=50, round1_dup_passes=3, round2_rows=30):
    os.makedirs(work_dir, exist_ok=True)
    db = os.path.join(work_dir, prefix + ".db")
    for suf in ("", "-wal", "-shm"):
        if os.path.exists(db + suf):
            os.remove(db + suf)

    con = sqlite3.connect(db)
    con.execute("PRAGMA page_size=%d" % page_size)
    assert con.execute("PRAGMA journal_mode=WAL").fetchone()[0].lower() == "wal"
    con.execute("PRAGMA wal_autocheckpoint=0")
    con.execute("PRAGMA synchronous=FULL")

    con.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT NOT NULL)")
    for i in range(1, rows + 1):
        con.execute("INSERT INTO t(v) VALUES (?)", ("A%04d" % i + "x" * 3000,))
    con.commit()
    con.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()

    main1 = os.path.join(work_dir, prefix + "-main1.db")
    shutil.copyfile(db, main1)

    # ---- round 1: two small commits; the first rewrites the same rows
    # several times, producing duplicate frames for the same pages ----
    con.execute("PRAGMA cache_size=10")
    for rnd in range(1, round1_dup_passes + 1):
        for i in range(1, 4):
            con.execute("UPDATE t SET v=? WHERE id=?",
                        ("B%d_%04d" % (rnd, i) + "y" * 3000, i))
    con.commit()
    for i in range(4, 7):
        con.execute("UPDATE t SET v=? WHERE id=?",
                    ("C%04d" % i + "z" * 3000, i))
    con.commit()
    with open(db + "-wal", "rb") as f:
        wal1 = f.read()
    round1 = os.path.join(work_dir, prefix + "-round1.wal")
    with open(round1, "wb") as f:
        f.write(wal1)

    # ---- checkpoint between the rounds: main2 is the hand-over digest ----
    con.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
    main2 = os.path.join(work_dir, prefix + "-main2.db")
    shutil.copyfile(db, main2)

    # ---- round 2: fresh WAL generation, several commits ----
    for i in range(10, 10 + round2_rows):
        con.execute("UPDATE t SET v=? WHERE id=?",
                    ("D%04d" % i + "w" * 3000, i))
    con.commit()
    for i in range(1, 10):
        con.execute("UPDATE t SET v=? WHERE id=?",
                    ("E%04d" % i + "v" * 3000, i))
    con.commit()
    with open(db + "-wal", "rb") as f:
        wal2 = f.read()
    round2 = os.path.join(work_dir, prefix + "-round2.wal")
    with open(round2, "wb") as f:
        f.write(wal2)
    con.close()

    return {
        "main1": main1,
        "main2": main2,
        "round1": round1,
        "round2": round2,
        "main2_sha256": _sha(main2),
        "main1_sha256": _sha(main1),
    }


if __name__ == "__main__":
    import json
    import sys
    print(json.dumps(make_two_round_wal(sys.argv[1]), indent=2))
