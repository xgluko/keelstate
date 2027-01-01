"""Single-volume durable receiver model. No network or authority client.

Only a trusted controller may install a term after external fencing. The
sequence is global across terms. Keep the complete log for this experiment.
"""
from contextlib import closing, contextmanager
import sqlite3


class Refused(Exception):
    pass


class Peer:
    def __init__(self, path):
        self.path = path

    @contextmanager
    def transaction(self):
        with closing(sqlite3.connect(self.path)) as db:
            db.execute("PRAGMA synchronous=FULL")
            with db:
                db.execute("BEGIN IMMEDIATE")
                yield db

    def initialize(self, epoch):
        if epoch <= 0:
            raise ValueError("invalid epoch")
        with self.transaction() as db:
            db.execute("CREATE TABLE owner(epoch INTEGER NOT NULL)")
            db.execute("INSERT INTO owner VALUES (?)", (epoch,))
            db.execute("CREATE TABLE log(seq INTEGER PRIMARY KEY, epoch INTEGER, "
                       "offset INTEGER, data BLOB)")

    @staticmethod
    def check(db, epoch):
        if db.execute("SELECT epoch FROM owner").fetchone() != (epoch,):
            raise Refused("stale or unknown epoch")
        return db.execute("SELECT coalesce(max(seq),0) FROM log").fetchone()[0]

    def fence(self, old, new):
        # Serialize the cut with every append, including already open sessions.
        with self.transaction() as db:
            last = self.check(db, old)
            if new <= old:
                raise Refused("epoch must advance")
            db.execute("UPDATE owner SET epoch=?", (new,))
        return last

    def append(self, epoch, seq, offset, data):
        if offset < 0 or offset % 4096 or len(data) != 4096:
            raise ValueError("one aligned 4 KiB block required")
        with self.transaction() as db:
            last = self.check(db, epoch)
            record = (epoch, offset, bytes(data))
            if seq == last + 1:
                db.execute("INSERT INTO log VALUES (?,?,?,?)", (seq, *record))
            elif db.execute("SELECT epoch,offset,data FROM log WHERE seq=?",
                            (seq,)).fetchone() != record:
                raise Refused("gap or conflicting retry")
        # ACK is emitted only after FULL commit, including for ordinary writes.
        return seq

    def replay(self, epoch, through, image):
        with self.transaction() as db:
            if self.check(db, epoch) != through:
                raise Refused("unexpected recovery frontier")
            seen = 0
            for seq, offset, data in db.execute("SELECT seq,offset,data FROM log ORDER BY seq"):
                if seq != seen + 1 or offset + len(data) > len(image):
                    raise Refused("invalid replay")
                image[offset:offset + len(data)] = data
                seen = seq
            if seen != through:
                raise Refused("incomplete replay")
