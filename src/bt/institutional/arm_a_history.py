"""As-of sampled observations. Retain compact history on VM1, sign features with the frame."""

from decimal import Decimal, InvalidOperation
import sqlite3

HORIZONS = (10, 30, 60, 300, 900, 3600, 14400, 86400)
# seconds per bucket, retention in seconds
LEVELS = ((1, 90), (10, 1020), (60, 86700))
FIELDS = (
    "mid",
    "volume24h",
    "open_interest",
    "depth_usdt",
    "spread_bp",
    "basis_bp",
    "funding_bp",
    "imbalance",
)


def ratio(x, y):
    if x is None or y is None or not y:
        return None
    return str(round(10000 * (x - y) / y, 4))


def point(row):
    q = row["quote"]["view"]
    bid, ask = Decimal(q["bid"]), Decimal(q["ask"])
    b, a = bid * Decimal(q["bid_size"]), ask * Decimal(q["ask_size"])

    def optional(key):
        try:
            n = Decimal(row["book"][key])
            if n.is_finite() and 0 <= n < Decimal("1e28"):
                return n
        except (InvalidOperation, KeyError, TypeError):
            pass
        return None

    return (
        (bid + ask) / 2,
        optional("volume24h"),
        optional("openInterest"),
        min(b, a),
        20000 * (ask - bid) / (ask + bid),
        10000 * (Decimal(q["markPrice"]) / Decimal(q["indexPrice"]) - 1),
        10000 * Decimal(q["fundingRate"]),
        (b - a) / (b + a),
    )


class History:
    def __init__(self, path):
        self.db = sqlite3.connect(path)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("""CREATE TABLE IF NOT EXISTS samples (
          symbol TEXT, revision TEXT, step INTEGER, bucket INTEGER, at INTEGER, epoch INTEGER,
          mid TEXT, volume TEXT, oi TEXT, depth TEXT, spread TEXT, basis TEXT, funding TEXT, imbalance TEXT,
          PRIMARY KEY(symbol,revision,step,bucket)) WITHOUT ROWID""")
        self.db.execute("CREATE INDEX IF NOT EXISTS retention ON samples(step,bucket)")
        self.last = {}
        self.cleaned = 0
        self.latest = self.db.execute("SELECT coalesce(max(at),0) FROM samples").fetchone()[0]

    def close(self):
        self.db.close()

    def window(self, symbol, revision, cutoff, seconds, limit=120):
        """Bounded investigation query. Availability time, never backdated to exchange time."""
        if seconds not in HORIZONS or not 1 <= limit <= 1500:
            raise ValueError("unsupported history window")
        step = self.step(seconds)
        rows = self.db.execute(
            """SELECT at,epoch,mid,volume,oi,depth,spread,basis,funding,imbalance
            FROM samples WHERE symbol=? AND revision=? AND step=? AND bucket BETWEEN ? AND ?
            AND at BETWEEN ? AND ? ORDER BY bucket DESC LIMIT ?""",
            (
                symbol,
                revision,
                step,
                (cutoff - 1000 * seconds) // (step * 1000),
                cutoff // (step * 1000),
                cutoff - 1000 * seconds,
                cutoff,
                limit,
            ),
        )
        return [dict(zip(("at", "epoch", *FIELDS), r)) for r in reversed(list(rows))]

    @staticmethod
    def step(seconds):
        return 1 if seconds <= 60 else 10 if seconds <= 900 else 60

    def describe(self, k, rev, now, epoch, values):
        result = {"at": now, "point": dict(zip(FIELDS, values)), "windows": {}}
        for seconds in HORIZONS:
            step = self.step(seconds)
            target = now - 1000 * seconds
            bucket = target // (step * 1000)
            prev = self.db.execute(
                """SELECT at,epoch,mid,volume,oi,depth FROM samples
             WHERE symbol=? AND revision=? AND step=? AND bucket BETWEEN ? AND ? AND at<=?
             ORDER BY bucket DESC LIMIT 1""",
                (k, rev, step, bucket - 3, bucket, target),
            ).fetchone()
            if not prev or target - prev[0] > max(3000, step * 2000):
                w = {"state": "incomplete"}
            elif prev[1] != epoch:
                w = {"state": "gap"}
            else:
                w = {
                    "state": "ok",
                    "from_ms": prev[0],
                    "change_bp": [
                        ratio(Decimal(x) if x else None, Decimal(y) if y else None)
                        for x, y in zip(values[:4], prev[2:])
                    ],
                }
            result["windows"][str(seconds)] = w
        return result

    def record(self, inventory):
        now = inventory.clock()
        if now < self.latest:
            raise ValueError("history clock regression")
        self.latest = now
        with self.db:
            if now - self.cleaned >= 60000:
                for step, retention in LEVELS:
                    self.db.execute(
                        "DELETE FROM samples WHERE step=? AND bucket<?",
                        (step, (now // 1000 - retention) // step),
                    )
                self.cleaned = now
            for k in sorted(inventory.watch):
                r = inventory.rows[k]
                r.pop("research", None)
                q = r["quote"]
                if (
                    not q
                    or r["status"] != "Trading"
                    or r["stream"] != "subscribed"
                    or inventory.health["linear"] != "ok"
                    or now - inventory.last_scan["linear"] > 120000
                    or not 0 <= now - q["exchange_time"] <= 15000
                ):
                    self.last.pop(k, None)
                    continue
                rev = r["revision"]
                prior = self.last.get(k)
                if prior and now < prior[0]:
                    raise ValueError("history clock regression")
                epoch = (
                    prior[1]
                    if prior and prior[2] == rev and now - prior[0] <= 5000
                    else now
                )
                values = tuple(
                    str(round(v, 16)) if v is not None else None for v in point(r)
                )
                for step, _ in LEVELS:
                    bucket = now // (1000 * step)
                    if (
                        prior
                        and prior[2] == rev
                        and prior[0] // (1000 * step) == bucket
                    ):
                        continue
                    self.db.execute(
                        "INSERT OR IGNORE INTO samples VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (k, rev, step, bucket, now, epoch, *values),
                    )
                self.last[k] = (now, epoch, rev)
                r["research"] = self.describe(k, rev, now, epoch, values)
