"""Public USDT perpetual surveillance. Subscription membership never grants order rights."""

import json
import threading
import time
from copy import deepcopy
from concurrent.futures import ThreadPoolExecutor

import websocket

from .arm_a import Coverage, coverage_receipt
from .arm_a_events import Liquidations


def universe(snapshot):
    return {
        k: r["revision"]
        for k, r in snapshot.rows.items()
        if r["status"] == "Trading" and r["product"] == "linear_usdt_perpetual"
    }


class Partition:
    """Only the receiver thread mutates this book. Copy a consistent image at publication."""

    def __init__(self, client, inventory, keys):
        self.client = client
        self.book = Coverage(inventory.clock)
        self.book.rows = {k: deepcopy(inventory.rows[k]) for k in keys}
        self.book.subscribe(keys)
        self.keys = {k: inventory.rows[k]["revision"] for k in keys}
        self.liquidations = {}
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.expires = float("inf")
        self.thread = threading.Thread(target=self.receive, daemon=True)

    def receive(self):
        delay = 1
        while not self.stop.is_set():
            ws = None
            try:
                ws = self.client.connect()
                ws.settimeout(0.5)
                topics = [
                    "tickers." + self.book.rows[k]["symbol"] for k in sorted(self.keys)
                ]
                with self.lock:
                    self.book.subscribe(self.keys)
                    self.liquidations = {k: Liquidations() for k in self.keys}
                topics += [
                    "allLiquidation." + self.book.rows[k]["symbol"]
                    for k in sorted(self.keys)
                ]
                ws.send(json.dumps({"op": "subscribe", "args": topics}))
                start = heartbeat = last = time.monotonic()
                self.expires = start + 60
                while not self.stop.is_set():
                    now = time.monotonic()
                    if now - last > 30 or now - start >= 60:
                        raise ConnectionError("resync")
                    if now - heartbeat >= 15:
                        ws.send('{"op":"ping"}')
                        heartbeat = now
                    try:
                        msg = json.loads(ws.recv())
                    except websocket.WebSocketTimeoutException:
                        continue
                    last = time.monotonic()
                    if msg.get("success") is False:
                        raise ConnectionError("subscription refused")
                    if msg.get("op") == "subscribe" and msg.get("success") is True:
                        with self.lock:
                            for tape in self.liquidations.values():
                                tape.start = self.book.clock()
                    if not msg.get("topic"):
                        continue
                    with self.lock:
                        if msg["topic"].startswith("allLiquidation."):
                            k = "bybit:linear:" + msg["topic"].split(".", 1)[1]
                            try:
                                self.liquidations[k].ingest(msg, self.book.clock())
                            except (ValueError, KeyError, TypeError, ArithmeticError):
                                if k in self.liquidations:
                                    self.liquidations[k].start = None
                            continue
                        self.book.stream(msg)
                        key = "bybit:linear:" + msg["data"]["symbol"]
                        self.book.rows[key]["stream_ms"] = int(msg["ts"])
                        if self.book.rows[key]["stream"] == "gap":
                            raise ConnectionError("stream gap")
                        if self.book.rows[key]["stream"] == "subscribed":
                            delay = 1
            except (
                OSError,
                websocket.WebSocketException,
                ValueError,
                TypeError,
                KeyError,
                AttributeError,
                ArithmeticError,
            ):
                pass
            finally:
                with self.lock:
                    self.book.disconnect()
                if ws:
                    try:
                        ws.close(timeout=1)
                    except (OSError, websocket.WebSocketException):
                        pass
            self.stop.wait(delay)
            delay = min(30, delay * 2)

    def project(self, inventory):
        with self.lock:
            for key, rev in self.keys.items():
                target = inventory.rows[key]
                if target["revision"] != rev or target["status"] != "Trading":
                    continue
                live = self.book.rows[key]
                for field in ("stream", "sequence", "quote", "event", "bars"):
                    target[field] = deepcopy(live[field])
                live["event"] = None
                target.pop("liquidations", None)
                if key in self.liquidations and live["stream"] == "subscribed":
                    sample = self.liquidations[key].sample(self.book.clock())
                    if sample:
                        target["liquidations"] = sample
                target["stream_ms"] = (
                    live.get("stream_ms") if live["stream"] == "subscribed" else None
                )
                # Rolling 24h exchange counters. Never interpret their difference as traded volume.
                target["book"] = {
                    k: live["book"][k]
                    for k in ("volume24h", "openInterest")
                    if k in live["book"]
                }


class Streams:
    def __init__(self, client, partition=Partition):
        self.client = client
        self.partition = partition
        self.parts = []
        self.next = {}

    def reconcile(self, inventory):
        remaining = universe(inventory)
        keep = []
        for part in self.parts:
            if part.thread.is_alive() and all(
                remaining.get(k) == v for k, v in part.keys.items()
            ):
                keep.append(part)
                for key in part.keys:
                    del remaining[key]
            else:
                part.stop.set()
                if part in self.next:
                    self.next.pop(part).stop.set()
        self.parts = keep
        keys = sorted(remaining)
        for start in range(0, len(keys), 80):
            part = self.partition(self.client, inventory, keys[start : start + 80])
            self.parts.append(part)
            part.thread.start()
        inventory.watch = set(universe(inventory))

    def project(self, inventory):
        for i, part in enumerate(self.parts):
            # Subscribe before the 60-second hard reset. Keep the incumbent until
            # a complete new snapshot, without mixing deltas between connections.
            replacement = self.next.get(part)
            if replacement and not replacement.thread.is_alive():
                del self.next[part]
                replacement = None
            if not replacement and part.expires - time.monotonic() <= 12 + (i * 7) % 25:
                replacement = self.partition(self.client, inventory, list(part.keys))
                self.next[part] = replacement
                replacement.thread.start()
            if replacement:
                with replacement.lock, part.lock:
                    ready = all(
                        r["stream"] == "subscribed"
                        and r.get("stream_ms", 0)
                        >= part.book.rows[k].get("stream_ms", 0)
                        for k, r in replacement.book.rows.items()
                    )
                if ready:
                    self.parts[i] = self.next.pop(part)
                    part.stop.set()
                    part = replacement
            part.project(inventory)

    def close(self):
        active = self.parts + list(self.next.values())
        for part in active:
            part.stop.set()
        end = time.monotonic() + 9
        for part in active:
            part.thread.join(max(0, end - time.monotonic()))


def observe(
    client,
    refresh,
    secret,
    commit,
    publish,
    *,
    history=None,
    frame_worker=None,
    stop=None,
    event_db=None,
    sources=("bybit",),
):
    """Run through the existing VPS1 transport only. Continue aging data during REST stalls."""
    if history is not None and frame_worker is not None:
        raise ValueError("Choose one history writer")
    stop = stop or threading.Event()
    streams = Streams(client)
    inventory = Coverage()
    scan = broad = emit = 0
    pending = None

    def catalysts():
        from .arm_a_events import Catalysts

        events = Catalysts(event_db, sources)
        try:
            at = (
                events.fetch(client, inventory.clock)
                if "bybit" in sources
                else inventory.clock()
            )
            return {"as_of": at, "events": events.at(at)}
        finally:
            events.db.close()

    calendar = None
    renew = 0
    latest = None
    with ThreadPoolExecutor(max_workers=2) as pool:
        try:
            while not stop.is_set():
                now = time.monotonic()
                if event_db and calendar is None and now >= renew:
                    calendar = pool.submit(catalysts)
                    renew = now + 120
                if calendar and calendar.done():
                    latest = None if calendar.exception() else calendar.result()
                    calendar = None
                if pending is None and now >= broad:
                    copy = deepcopy(inventory)
                    for row in copy.rows.values():
                        row.pop("research", None)
                    pending = pool.submit(refresh, client, copy, now >= scan)
                    if now >= scan:
                        scan = now + 60
                if pending and pending.done():
                    inventory = pending.result()
                    pending = None
                    streams.reconcile(inventory)
                    broad = now + 5
                if inventory.rows and now >= emit:
                    streams.project(inventory)
                    if history:
                        history.record(inventory)
                    inventory.catalysts = (
                        latest
                        if latest and 0 <= inventory.clock() - latest["as_of"] <= 180000
                        else None
                    )
                    if frame_worker is None:
                        publish(coverage_receipt(inventory, commit, secret))
                    else:
                        publish(frame_worker(inventory, commit, secret))
                    for row in inventory.rows.values():
                        row["event"] = None
                    emit = now + 1
                stop.wait(0.05)
        finally:
            streams.close()
