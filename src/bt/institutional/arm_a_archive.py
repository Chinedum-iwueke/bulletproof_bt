"""Lossless public evidence on VM1. Private account data never enters the archive."""

import hashlib
import hmac
import json
import shutil
import sqlite3
import time
from contextlib import closing
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from .arm_a_risk import mac, verify_frame
from .receipt import canonical_bytes, digest, is_sha256

DAY = 86400000
GIB = 1024**3
MAX = 16 * 1024**2
SHARDS = 16
CODEC = pa.Codec("zstd", compression_level=5)


def pack(data):
    if not 0 < len(data) <= MAX:
        raise ValueError("invalid evidence length")
    return len(data).to_bytes(4, "big") + CODEC.compress(data, asbytes=True)


def unpack(blob):
    n = int.from_bytes(blob[:4], "big")
    if not 0 < n <= MAX or len(blob) > MAX + 65536:
        raise ValueError("invalid archive length")
    try:
        data = CODEC.decompress(blob[4:], n, asbytes=True)
    except (pa.ArrowException, OSError) as e:
        raise ValueError("damaged evidence") from e
    if len(data) != n:
        raise ValueError("incomplete evidence")
    return data


def shard(name):
    return hashlib.sha256(name.encode()).digest()[0] % SHARDS


def quotes(frame):
    for row in frame["rows"]:
        if row["state"] == "fresh" and row["stream"] == "subscribed":
            q = row["quote"]
            yield row["listing_id"], row["revision"], q["exchange_time"], q["view"]


def columns(frame, ref):
    # One as-of sample per minute. Decimal strings are never rounded or cast to floats.
    rows = []
    for row in frame["rows"]:
        if row["product"] != "linear_usdt_perpetual":
            continue
        q = row.get("quote") or {}
        p = (row.get("research") or {}).get("point", {})
        rows.append(
            dict(
                at=frame["as_of"],
                frame=ref,
                listing=row["listing_id"],
                revision=row["revision"],
                state=row["state"],
                exchange_ms=q.get("exchange_time"),
                **{
                    k: q.get("view", {}).get(k)
                    for k in (
                        "bid",
                        "ask",
                        "bid_size",
                        "ask_size",
                        "markPrice",
                        "indexPrice",
                        "fundingRate",
                    )
                },
                **{k: p.get(k) for k in ("volume24h", "open_interest", "depth_usdt")},
            )
        )
    if not rows:
        return None
    schema = pa.schema(
        [
            (k, pa.int64() if k in ("at", "exchange_ms") else pa.string())
            for k in rows[0]
        ]
    )
    table = pa.Table.from_pylist(rows, schema=schema)
    sink = pa.BufferOutputStream()
    pq.write_table(
        table,
        sink,
        compression="zstd",
        use_dictionary=False,
        column_encoding={
            f.name: "DELTA_BINARY_PACKED"
            if pa.types.is_integer(f.type)
            else "DELTA_BYTE_ARRAY"
            for f in schema
        },
        write_page_checksum=True,
    )
    return sink.getvalue().to_pybytes()


def clock():
    return time.time_ns() // 1000000


class Archive:
    """Single local WAL per release. Raw, projection and sampled tiers have distinct lifetimes."""

    def __init__(self, path, key, commit, limit=90 * GIB, floor=20 * GIB):
        if len(key) < 32 or limit <= 0 or floor < 0:
            raise ValueError("invalid archive configuration")
        self.path = Path(path)
        self.key = key
        self.commit = commit
        self.limit = limit
        self.floor = floor
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with closing(self.connect()) as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript("""
            CREATE TABLE IF NOT EXISTS raw(ref TEXT PRIMARY KEY, at INTEGER NOT NULL, pin INTEGER NOT NULL, body BLOB NOT NULL);
            CREATE INDEX IF NOT EXISTS expires ON raw(pin,at);
            CREATE TABLE IF NOT EXISTS samples(at INTEGER PRIMARY KEY, ref TEXT UNIQUE, proof TEXT NOT NULL, hashes TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS blocks(at INTEGER, part INTEGER, body BLOB NOT NULL,PRIMARY KEY(at,part)) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS minutes(bucket INTEGER PRIMARY KEY,at INTEGER,ref TEXT,proof TEXT,body BLOB);
            CREATE TABLE IF NOT EXISTS activity(bucket INTEGER PRIMARY KEY, stamp INTEGER, hot INTEGER, kept INTEGER, cols INTEGER);
            CREATE TABLE IF NOT EXISTS readers(id TEXT PRIMARY KEY,through INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS meta(id INTEGER PRIMARY KEY, release TEXT, cleaned INTEGER, binding TEXT);
            """)
            with db:
                binding = mac(key, digest(["archive-v1", commit]))
                db.execute(
                    "INSERT OR IGNORE INTO meta VALUES (1,?,0,?)", (commit, binding)
                )
                if db.execute("SELECT release,binding FROM meta").fetchone() != (
                    commit,
                    binding,
                ):
                    raise ValueError("archive release mismatch")

    def connect(self):
        return sqlite3.connect(self.path, timeout=2)

    def put(self, packet, *, pin=False, sample=False):
        if set(packet) != {"receipt", "signature"} or not (pin or sample):
            raise ValueError("only signed public frames")
        frame = verify_frame(packet, self.key, self.commit)
        ref = packet["receipt"]["receipt_digest"]
        at = frame["as_of"]
        if not is_sha256(ref) or type(at) != int or at <= 0 or at > clock() + 5000:
            raise ValueError("invalid frame")
        bucket = at // 60000
        with closing(self.connect()) as db:
            prior = db.execute("SELECT pin FROM raw WHERE ref=?", (ref,)).fetchone()
            if prior:
                if self.read(ref) != packet:
                    raise ValueError("conflicting frame")
                if prior[0] and not sample:
                    return ref
            data = pack(canonical_bytes(packet)) if not prior else None
            minute = None
            if sample:
                parts = [{} for _ in range(SHARDS)]
                for name, rev, ms, view in quotes(frame):
                    parts[shard(name)][name] = [rev, ms, view]
                blobs = [pack(canonical_bytes(p)) for p in parts]
                hashes = [hashlib.sha256(b).hexdigest() for b in blobs]
                proof = mac(
                    self.key, digest(["sample-v1", self.commit, ref, at, hashes])
                )
                if not db.execute(
                    "SELECT 1 FROM minutes WHERE bucket=?", (bucket,)
                ).fetchone():
                    minute = columns(frame, ref)
            with db:
                db.execute("BEGIN IMMEDIATE")
                previous = db.execute(
                    "SELECT pin,length(body) FROM raw WHERE ref=?", (ref,)
                ).fetchone()
                retained = (
                    (previous[1] if previous else len(data))
                    if pin and (not previous or not previous[0])
                    else 0
                )
                temporary = 0 if previous else len(data)
                analytics = 0
                if prior:
                    if not db.execute(
                        "UPDATE raw SET pin=max(pin,?) WHERE ref=?", (int(pin), ref)
                    ).rowcount:
                        raise ValueError("concurrent expiry")
                else:
                    db.execute(
                        "INSERT INTO raw VALUES(?,?,?,?) ON CONFLICT(ref) DO UPDATE SET pin=max(pin,excluded.pin)",
                        (ref, at, int(pin), data),
                    )
                if sample:
                    exists = db.execute(
                        "SELECT ref FROM samples WHERE at=?", (at,)
                    ).fetchone()
                    if exists and exists[0] != ref:
                        raise ValueError("conflicting time")
                    if not exists:
                        temporary += sum(map(len, blobs)) + len(json.dumps(hashes))
                        db.execute(
                            "INSERT INTO samples VALUES(?,?,?,?)",
                            (at, ref, proof, json.dumps(hashes)),
                        )
                        db.executemany(
                            "INSERT INTO blocks VALUES(?,?,?)",
                            [(at, i, b) for i, b in enumerate(blobs)],
                        )
                    if minute:
                        token = mac(
                            self.key,
                            digest(
                                [
                                    "parquet-v1",
                                    self.commit,
                                    ref,
                                    at,
                                    hashlib.sha256(minute).hexdigest(),
                                ]
                            ),
                        )
                        written = db.execute(
                            "INSERT OR IGNORE INTO minutes VALUES(?,?,?,?,?)",
                            (bucket, at, ref, token, minute),
                        )
                        analytics = written.rowcount * len(minute)
                now = clock()
                db.execute(
                    """INSERT INTO activity VALUES(?,?,?,?,?) ON CONFLICT(bucket) DO UPDATE SET
                    hot=hot+excluded.hot,kept=kept+excluded.kept,cols=cols+excluded.cols""",
                    (now // 60000, now, temporary, retained, analytics),
                )
        return ref

    def read(self, ref):
        if not is_sha256(ref):
            raise ValueError("invalid reference")
        with closing(self.connect()) as db:
            row = db.execute("SELECT at,body FROM raw WHERE ref=?", (ref,)).fetchone()
        if not row:
            raise FileNotFoundError(ref)
        packet = json.loads(unpack(row[1]))
        frame = verify_frame(packet, self.key, self.commit)
        if (
            packet["receipt"]["receipt_digest"] != ref
            or frame["as_of"] != row[0]
            or set(packet) != {"receipt", "signature"}
        ):
            raise ValueError("misbound frame")
        return packet

    def contains_sample(self, ref, at):
        with closing(self.connect()) as db:
            return (
                db.execute(
                    "SELECT 1 FROM samples WHERE at=? AND ref=?", (at, ref)
                ).fetchone()
                is not None
            )

    def points(self, listing, start, end):
        part = shard(listing)
        with closing(self.connect()) as db:
            for at, ref, proof, raw, blob in db.execute(
                """SELECT s.at,s.ref,s.proof,s.hashes,b.body FROM samples s
                LEFT JOIN blocks b ON s.at=b.at AND b.part=? WHERE s.at BETWEEN ? AND ? ORDER BY s.at""",
                (part, start, end),
            ):
                hashes = json.loads(raw)
                if (
                    not blob
                    or not hmac.compare_digest(
                        proof,
                        mac(
                            self.key,
                            digest(["sample-v1", self.commit, ref, at, hashes]),
                        ),
                    )
                    or hashes[part] != hashlib.sha256(blob).hexdigest()
                ):
                    raise ValueError("damaged reflection projection")
                p = json.loads(unpack(blob)).get(listing)
                if p is not None:
                    rev, ms, view = p
                    yield {
                        "frame": ref,
                        "listing": listing,
                        "revision": rev,
                        "ms": ms,
                        "as_of": at,
                        "view": view,
                    }

    def history(self, start, end):
        with closing(self.connect()) as db:
            for at, ref, proof, body in db.execute(
                "SELECT at,ref,proof,body FROM minutes WHERE at BETWEEN ? AND ? ORDER BY at",
                (start, end),
            ):
                expected = mac(
                    self.key,
                    digest(
                        [
                            "parquet-v1",
                            self.commit,
                            ref,
                            at,
                            hashlib.sha256(body).hexdigest(),
                        ]
                    ),
                )
                if not hmac.compare_digest(proof, expected):
                    raise ValueError("damaged columns")
                yield pq.ParquetFile(
                    pa.BufferReader(body), page_checksum_verification=True
                ).read()

    def acknowledge(self, reader, through):
        if not is_sha256(reader) or not 0 <= through <= clock():
            raise ValueError("invalid reader checkpoint")
        with closing(self.connect()) as db, db:
            db.execute(
                "INSERT INTO readers VALUES(?,?) ON CONFLICT(id) DO UPDATE SET through=max(through,excluded.through)",
                (reader, through),
            )

    def collect(self, at, limit=128):
        if not 0 < at <= clock() or not 1 <= limit <= 1024:
            raise ValueError("invalid collection bound")
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            last = db.execute("SELECT cleaned FROM meta").fetchone()[0]
            if at < last:
                raise ValueError("archive clock regression")
            # Leases never expire merely because a reader went offline.
            mark = db.execute("SELECT min(through) FROM readers").fetchone()[0]
            cut = min(at - DAY, mark if mark is not None else at)
            db.execute(
                "DELETE FROM raw WHERE ref IN (SELECT ref FROM raw WHERE pin=0 AND at<? ORDER BY at LIMIT ?)",
                (at - DAY, limit),
            )
            old = db.execute(
                "SELECT at FROM samples WHERE at<? ORDER BY at LIMIT ?", (cut, limit)
            ).fetchall()
            db.executemany("DELETE FROM blocks WHERE at=?", old)
            db.executemany("DELETE FROM samples WHERE at=?", old)
            db.execute(
                "DELETE FROM minutes WHERE bucket IN (SELECT bucket FROM minutes WHERE at<? ORDER BY at LIMIT ?)",
                (at - 30 * DAY, limit),
            )
            db.execute("DELETE FROM activity WHERE bucket<?", ((at - DAY) // 60000,))
            db.execute("UPDATE meta SET cleaned=?", (at,))

    def status(self):
        with closing(self.connect()) as db:
            size = db.execute("PRAGMA page_size").fetchone()[0]
            used = (
                db.execute("PRAGMA page_count").fetchone()[0]
                - db.execute("PRAGMA freelist_count").fetchone()[0]
            ) * size
            latest = db.execute("SELECT max(at) FROM samples").fetchone()[0]
            oldest = db.execute("SELECT min(through) FROM readers").fetchone()[0]
            now = clock()
            first, hot, kept, cols = db.execute(
                "SELECT min(stamp),sum(hot),sum(kept),sum(cols) FROM activity WHERE bucket>=?",
                ((now - 3600000) // 60000,),
            ).fetchone()
        forecast = None
        if first is not None and now - first >= 300000:
            # Conservative additional allowance. No credit for future reclamation.
            days = 30 if oldest is not None and now - oldest > DAY else 1
            forecast = used + int(
                (hot * days + 30 * (kept + cols)) * DAY / (now - first) * 1.2
            )
        free = shutil.disk_usage(self.path.parent).free
        return {
            "used": used,
            "limit": self.limit,
            "free": free,
            "floor": self.floor,
            "forecast": forecast,
            "last": latest,
            "oldest_reader": oldest,
            "ok": free > self.floor and used < self.limit,
        }
