"""Read-only, point-in-time event adapters. Publication and first sight are distinct."""

import json
import re
import sqlite3
from decimal import Decimal
from collections import deque
from .receipt import digest
from .arm_a import positive


class Liquidations:
    def __init__(self):
        self.start = None
        self.batches = deque(maxlen=4096)
        self.seen = set()

    def ingest(self, msg, now):
        topic = msg["topic"]
        if not topic.startswith("allLiquidation.") or msg["type"] != "snapshot":
            raise ValueError("wrong_topic")
        symbol = topic.split(".", 1)[1]
        total = {"Buy": Decimal(0), "Sell": Decimal(0)}
        stamp = msg["ts"]
        if type(stamp) is not int or not 0 <= now - stamp <= 15000:
            raise ValueError("late_liquidation")
        for event in msg["data"]:
            if event["s"] != symbol or not 0 <= now - event["T"] <= 15000:
                raise ValueError("invalid_liquidation")
            total[event["S"]] += positive(event["v"]) * positive(event["p"])
        ref = digest(msg)
        if ref in self.seen:
            return
        if len(self.batches) == self.batches.maxlen:
            self.seen.discard(self.batches[0][0])
            self.start = now
            self.batches.clear()
            self.seen.clear()
        self.batches.append((ref, now, total))
        self.seen.add(ref)

    def sample(self, now):
        if self.start is None:
            return None
        if self.start > now or self.batches and self.batches[-1][1] > now:
            return None
        while self.batches and self.batches[0][1] < max(self.start, now - 60000):
            self.seen.remove(self.batches.popleft()[0])
        return dict(
            from_ms=max(self.start, now - 60000),
            at_ms=now,
            long_bankruptcy_usdt=str(sum(x[2]["Buy"] for x in self.batches)),
            short_bankruptcy_usdt=str(sum(x[2]["Sell"] for x in self.batches)),
            evidence=digest([x[0] for x in self.batches]),
        )


class Catalysts:
    """Append-only revision history. Only an explicit allow-list of source IDs is accepted."""

    def __init__(self, path, sources=("bybit",)):
        self.sources = set(sources)
        self.db = sqlite3.connect(path)
        self.db.execute("""CREATE TABLE IF NOT EXISTS revisions(
          source TEXT, identity TEXT, seen INTEGER, published INTEGER, version TEXT, payload TEXT,
          PRIMARY KEY(source,identity,seen))""")

    def add(
        self,
        source,
        identity,
        published,
        seen,
        title,
        *,
        symbols=(),
        scheduled=None,
        kind="news",
    ):
        if (
            source not in self.sources
            or kind not in ("news", "macro", "announcement")
            or type(seen) is not int
            or type(published) is not int
            or not 0 < published <= seen
            or not isinstance(identity, str)
            or not 0 < len(identity) <= 512
            or not isinstance(title, str)
            or not 1 <= len(title) <= 320
            or (
                scheduled is not None and (type(scheduled) is not int or scheduled <= 0)
            )
            or len(symbols) > 32
            or any(not re.fullmatch("[A-Z0-9]{2,20}USDT", s) for s in symbols)
        ):
            raise ValueError("invalid_event")
        identity = digest([source, identity])
        item = dict(
            source=source,
            identity=identity,
            published=published,
            title=" ".join(title.split()),
            symbols=sorted(set(symbols)),
            scheduled=scheduled,
            kind=kind,
        )
        version = digest(item)
        with self.db:
            old = self.db.execute(
                "SELECT seen,version FROM revisions WHERE source=? AND identity=? ORDER BY seen DESC LIMIT 1",
                (source, identity),
            ).fetchone()
            if old and old[0] > seen:
                raise ValueError("backdated_event")
            if old and old[1] == version:
                return
            self.db.execute(
                "INSERT INTO revisions VALUES(?,?,?,?,?,?)",
                (source, identity, seen, published, version, json.dumps(item)),
            )

    def fetch(self, client, clock):
        response = client.get("/v5/announcements/index", dict(locale="en-US", limit=20))
        seen = clock()
        if response["retCode"] != 0 or abs(seen - response["time"]) > 15000:
            raise ValueError("unavailable_announcements")
        for item in response["result"]["list"]:
            title = item["title"]
            names = sorted(set(re.findall(r"\b[A-Z0-9]{2,20}USDT\b", title)))
            self.add(
                "bybit",
                item["url"],
                item["publishTime"],
                seen,
                title,
                symbols=names,
                kind="announcement",
            )
        return seen

    def at(self, cutoff, limit=20):
        if not 1 <= limit <= 100:
            raise ValueError("invalid_limit")
        data = self.db.execute(
            """SELECT seen,version,payload FROM revisions r WHERE seen<=? AND published<=?
        AND NOT EXISTS(SELECT 1 FROM revisions n WHERE n.source=r.source AND n.identity=r.identity
        AND n.seen>r.seen AND n.seen<=?) ORDER BY seen DESC,published DESC,identity LIMIT ?""",
            (cutoff, cutoff, cutoff, limit),
        )
        return [
            json.loads(p) | dict(seen=t, version=v)
            for t, v, p in data
            if json.loads(p)["source"] in self.sources
        ]


def import_release(db, source, raw, signature, key, clock):
    """Authenticated offline news/calendar adapters. VM1 assigns first sight."""
    import hmac

    if (
        source == "bybit"
        or not re.fullmatch("[A-Za-z0-9_-]{1,40}", source)
        or len(key) < 32
        or len(raw) > 65536
        or not hmac.compare_digest(
            signature,
            hmac.digest(
                key, b"arm-news/1:" + source.encode() + b":" + raw, "sha256"
            ).hex(),
        )
    ):
        raise ValueError("unapproved release")
    data = json.loads(raw)
    if data.get("kind") not in ("macro", "news") or not set(data) <= set(
        ("identity", "published", "title", "symbols", "scheduled", "kind")
    ):
        raise ValueError("invalid fields")
    db.add(source, seen=clock(), **data)
