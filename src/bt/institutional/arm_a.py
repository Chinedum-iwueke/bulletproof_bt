"""Shared public Bybit inventory and point-in-time observations. No account access."""

from __future__ import annotations

import hmac
import re
import time
from collections import Counter
from decimal import Decimal, InvalidOperation

from .receipt import build_receipt, digest

CATEGORIES = ("linear", "inverse", "option", "spot")
PRODUCER = "bt.institutional.arm_a.coverage_receipt"
MAX_AGE = 15000
MAX_SKEW = 5000


def millis():
    return time.time_ns() // 1_000_000


def positive(value):
    x = Decimal(str(value))
    if not x.is_finite() or not 0 < x < Decimal("1e20"):
        raise ValueError("invalid quote")
    return x


def product(category, item):
    kind = item.get("contractType")
    if category == "spot":
        return "spot" if item.get("quoteCoin") == "USDT" else "other_spot"
    if (
        category == "linear"
        and kind == "LinearPerpetual"
        and item.get("settleCoin") == item.get("quoteCoin") == "USDT"
    ):
        return "linear_usdt_perpetual"
    return kind or category


class Coverage:
    def __init__(self, clock=millis):
        self.clock = clock
        self.rows = {}
        self.health = dict.fromkeys(CATEGORIES, "never_scanned")
        self.last_scan = {}
        self.discovery = None
        self.watch = set()
        self.cooldown = 0

    def _get(self, client, endpoint, params):
        if self.clock() < self.cooldown:
            raise RuntimeError("rate_limit")
        try:
            data = client.get("/v5/market/" + endpoint, params)
        except Exception as exc:
            if (
                "429" in str(exc)
                or "10006" in str(exc)
                or getattr(exc.__cause__, "code", None) == 429
            ):
                self.cooldown = self.clock() + 60000
                raise RuntimeError("rate_limit") from exc
            raise RuntimeError("unavailable") from exc
        if data.get("retCode") in (10006, 429):
            self.cooldown = self.clock() + 60000
            raise RuntimeError("rate_limit")
        if data.get("retCode") != 0 or data["result"]["category"] != params["category"]:
            raise ValueError("invalid page")
        stamp = int(data["time"])
        if abs(self.clock() - stamp) > MAX_SKEW:
            raise RuntimeError("clock_skew")
        return data["result"], stamp

    def inventory(self, client, category):
        """Commit a removal only after the cursor chain closes without ambiguity."""
        if category not in CATEGORIES:
            raise ValueError("unknown category")
        staged = {}
        cursors = set()
        params = {"category": category}
        if category != "spot":
            params["limit"] = 500
        try:
            for _ in range(40):
                page, stamp = self._get(client, "instruments-info", params)
                if not isinstance(page["list"], list) or not page["list"]:
                    raise ValueError("empty page")
                for raw in page["list"]:
                    symbol = raw["symbol"]
                    if not re.fullmatch(r"[A-Za-z0-9_.-]{1,80}", symbol):
                        raise ValueError("symbol")
                    key = f"bybit:{category}:{symbol}"
                    if key in staged:
                        raise ValueError("duplicate listing")
                    revision = digest(raw)
                    prior = self.rows.get(key)
                    row = dict(
                        venue_id="bybit",
                        listing_id=key,
                        instrument_id=key,
                        category=category,
                        symbol=symbol,
                        product=product(category, raw),
                        status=raw["status"],
                        revision=revision,
                        available_at=self.clock(),
                        observed_at=stamp,
                        event="listed" if not prior else "revision",
                        quote=None,
                        bars=[],
                        stream="off",
                    )
                    if (
                        prior
                        and prior["revision"] == revision
                        and prior["status"] == raw["status"]
                    ):
                        row = prior | {
                            "available_at": self.clock(),
                            "observed_at": stamp,
                        }
                    staged[key] = row
                cursor = (
                    page.get("nextPageCursor", "")
                    if category == "spot"
                    else page["nextPageCursor"]
                )
                if cursor == "":
                    break
                if (
                    not isinstance(cursor, str)
                    or cursor in cursors
                    or category == "spot"
                ):
                    raise ValueError("inconsistent cursor")
                cursors.add(cursor)
                params["cursor"] = cursor
            else:
                raise ValueError("page budget")
        except (KeyError, TypeError, ValueError, AttributeError, RuntimeError) as exc:
            self.health[category] = (
                str(exc) if isinstance(exc, RuntimeError) else "partial"
            )
            return
        for key, row in self.rows.items():
            if row["category"] == category and key not in staged:
                row.update(status="removed", quote=None, event="removed", stream="off")
        self.rows.update(staged)
        self.health[category] = "ok"
        self.last_scan[category] = self.clock()

    def quote(self, key, data, stamp, sequence=None):
        row = self.rows[key]
        now = self.clock()
        prior = row["quote"]
        if (
            stamp > now
            or now - stamp > MAX_AGE
            or (prior and stamp < prior["exchange_time"])
        ):
            row.update(quote=None, event="clock_skew")
            return
        try:
            bid, ask = positive(data["bid1Price"]), positive(data["ask1Price"])
            if bid > ask:
                raise ValueError("crossed")
            mid = (ask + bid) / 2
            view = {
                "bid": str(bid),
                "ask": str(ask),
                "spread": str(ask - bid),
                "bid_size": str(positive(data["bid1Size"])),
                "ask_size": str(positive(data["ask1Size"])),
            }
            if row["product"] == "linear_usdt_perpetual":
                for field in ("markPrice", "indexPrice", "lastPrice"):
                    view[field] = str(positive(data[field]))
                rate = Decimal(data["fundingRate"])
                if not rate.is_finite() or abs(rate) > 1:
                    raise ValueError("funding")
                view["fundingRate"] = str(rate)
            bucket = stamp // 60000
            bars = row["bars"]
            if not bars or bars[-1][0] != bucket:
                bars.append([bucket, str(mid), str(mid), str(mid), str(mid)])
                del bars[:-10]
            else:
                bar = bars[-1]
                bar[2:] = [
                    str(max(Decimal(bar[2]), mid)),
                    str(min(Decimal(bar[3]), mid)),
                    str(mid),
                ]
            row["quote"] = dict(
                exchange_time=stamp,
                source_time=stamp,
                receive_time=now,
                sequence=sequence,
                view=view,
            )
            if row["event"] not in ("listed", "revision") and (
                not prior or prior["view"] != view
            ):
                row["event"] = "quote"
        except (KeyError, TypeError, InvalidOperation, ValueError):
            row.update(quote=None, event="malformed_quote")

    def tickers(self, client, category):
        try:
            reply, stamp = self._get(client, "tickers", {"category": category})
            by_symbol = {q["symbol"]: q for q in reply["list"]}
            if reply.get("nextPageCursor") or len(by_symbol) != len(reply["list"]):
                raise ValueError("duplicates")
        except (KeyError, TypeError, ValueError, RuntimeError, AttributeError) as exc:
            self.health[category] = (
                str(exc) if isinstance(exc, RuntimeError) else "ticker_failure"
            )
            return
        if category == "linear":
            from .arm_a_discovery import rank

            self.discovery = rank(self.rows, by_symbol, stamp)
        for key, row in self.rows.items():
            if (
                row["category"] != category
                or key in self.watch
                or row["status"] != "Trading"
            ):
                continue
            if row["product"] in ("linear_usdt_perpetual", "spot"):
                self.quote(key, by_symbol.get(row["symbol"], {}), stamp)

    def subscribe(self, keys):
        keys = set(keys)
        if len(keys) > 100 or any(
            self.rows[k]["product"] != "linear_usdt_perpetual" for k in keys
        ):
            raise ValueError("unsupported subscription")
        for k in self.watch | keys:
            self.rows[k].update(
                quote=None,
                stream="waiting" if k in keys else "off",
                sequence=None,
                book={},
            )
        self.watch = keys

    def disconnect(self, reason="disconnected"):
        for key in self.watch:
            self.rows[key].update(quote=None, stream=reason, event=reason)

    def stream(self, message):
        """Bybit ticker snapshots and sparse deltas. cs is cross-symbol, not contiguous."""
        key = "bybit:linear:" + message["data"]["symbol"]
        if (
            key not in self.watch
            or message["topic"] != "tickers." + self.rows[key]["symbol"]
        ):
            return
        row = self.rows[key]
        seq = int(message["cs"])
        if message["type"] == "snapshot":
            row.update(book={}, sequence=None, stream="subscribed", quote=None)
        elif message["type"] != "delta" or row["stream"] != "subscribed":
            return
        previous = row["sequence"]
        if previous is not None:
            if seq == previous:
                return
            if seq < previous or message.get("previous_sequence", previous) != previous:
                row.update(stream="gap", quote=None, event="gap")
                return
        row["book"].update(message["data"])
        row["sequence"] = seq
        # A funding-only delta cannot refresh the age of the executable quote.
        if any(
            k in message["data"]
            for k in ("bid1Price", "ask1Price", "bid1Size", "ask1Size")
        ):
            self.quote(key, row["book"], int(message["ts"]), seq)
        elif row["quote"]:
            # Update context without refreshing top-of-book age.
            self.quote(key, row["book"], row["quote"]["exchange_time"], seq)

    def snapshot(self):
        now = self.clock()
        rows = []
        groups = {}
        health = {
            c: (
                "inventory_expired"
                if state == "ok" and now - self.last_scan[c] > 120000
                else state
            )
            for c, state in self.health.items()
        }
        for key in sorted(self.rows):
            raw = self.rows[key]
            category = raw["category"]
            group = groups.setdefault(
                raw["product"],
                dict(
                    listed=0,
                    supported=0,
                    subscribed=0,
                    fresh=0,
                    stale=0,
                    excluded=0,
                    unobserved=0,
                    reasons=Counter(),
                ),
            )
            q = raw["quote"]
            group["listed"] += int(raw["status"] != "removed")
            if raw["status"] != "Trading":
                reason = "lifecycle_" + raw["status"]
            elif raw["product"] not in ("linear_usdt_perpetual", "spot"):
                reason = "unsupported"
            else:
                group["supported"] += 1
                group["subscribed"] += int(raw["stream"] == "subscribed")
                if health[category] != "ok":
                    reason = health[category]
                elif raw["stream"] not in ("off", "subscribed"):
                    reason = raw["stream"]
                elif not q:
                    reason = raw["event"] or "no_quote"
                elif not 0 <= now - q["exchange_time"] <= MAX_AGE:
                    reason = "stale"
                else:
                    reason = "fresh"
            state = (
                "excluded"
                if reason.startswith("lifecycle_") or reason == "unsupported"
                else "fresh"
                if reason == "fresh"
                else "stale"
                if q
                else "unobserved"
            )
            group[state] += 1
            group["reasons"][reason] += 1
            rows.append(
                {k: v for k, v in raw.items() if k not in ("book", "sequence")}
                | {"state": state, "reason": reason}
            )
        for group in groups.values():
            group["reasons"] = dict(group["reasons"])
        return dict(
            schema="arm-a-002/v1",
            **({"catalysts": self.catalysts} if getattr(self,"catalysts",None) else {}),
            as_of=now,
            inventory=health,
            groups=groups,
            rows=rows,
            **(
                {"discovery": self.discovery}
                if self.discovery
                and health["linear"] == "ok"
                and 0 <= now - self.discovery["stamp"] <= MAX_AGE
                else {}
            ),
        )


def coverage_receipt(coverage, commit, secret):
    if len(secret) < 32:
        raise ValueError("signing key too short")
    result = coverage.snapshot()
    rows = result["rows"]
    receipt = build_receipt(
        milestone="ARM-A-002",
        producer=PRODUCER,
        producer_version="1.0.0",
        source_commit=commit,
        inputs=[r["revision"] for r in rows],
        dataset_digest=digest(rows),
        configuration={"max_age_ms": MAX_AGE, "categories": CATEGORIES},
        artifacts=result["groups"],
        result=result,
    ).as_dict()
    return {
        "receipt": receipt,
        "signature": hmac.digest(
            secret, receipt["receipt_digest"].encode(), "sha256"
        ).hex(),
    }
