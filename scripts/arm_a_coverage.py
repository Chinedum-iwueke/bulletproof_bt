"""One public collector. Write signed frames to stdout for the authorized publisher."""

import argparse
import json
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from pathlib import Path

import websocket

from bt.institutional.arm_a import CATEGORIES, Coverage, coverage_receipt
from bt.institutional.arm_a_transport import vps1


def refresh(client, snapshot, inventory):
    if inventory:
        for category in CATEGORIES:
            snapshot.inventory(client, category)
    for category in ("spot", "linear"):
        if snapshot.health[category] == "ok":
            snapshot.tickers(client, category)
    return snapshot


def merge(snapshot, current, keys):
    # REST never overwrites newer stream data or revives a lost subscription.
    ready = {
        k
        for k in keys
        if k in snapshot.rows
        and snapshot.rows[k]["product"] == "linear_usdt_perpetual"
        and snapshot.rows[k]["status"] == "Trading"
    }
    reset = ready != current.watch or any(
        current.rows[k]["revision"] != snapshot.rows[k]["revision"] for k in ready
    )
    if reset:
        snapshot.subscribe(ready)
    else:
        for k in ready:
            row = snapshot.rows[k]
            snapshot.rows[k] = current.rows[k] | {
                "available_at": row["available_at"],
                "observed_at": row["observed_at"],
            }
    return reset


def run(client, secret, commit, symbols, publish, *, once=False, dynamic=False):
    if dynamic and symbols:
        raise ValueError("Do not replace a pinned book subscription")
    rotation = 0
    coverage = Coverage()
    ws = None
    scan = broad = emit = retry = heartbeat = 0
    backoff = 1
    dirty = False
    keys = {f"bybit:linear:{s}" for s in symbols}
    pool = ThreadPoolExecutor(max_workers=1)
    pending = None
    try:
        while True:
            now = time.monotonic()
            if pending is None and now >= broad:
                pending = pool.submit(refresh, client, deepcopy(coverage), now >= scan)
                if now >= scan:
                    scan = now + 60
            if pending is not None and (pending.done() or once):
                snapshot = pending.result()
                if (
                    dynamic
                    and now >= rotation
                    and snapshot.discovery
                    and snapshot.health["linear"] == "ok"
                ):
                    keys = set(snapshot.discovery["monitored"])
                    rotation = now + 60
                if merge(snapshot, coverage, keys) and ws:
                    ws.close()
                    ws = None
                coverage = snapshot
                pending = None
                broad = now + 5
                dirty = True
            if dirty and now >= emit:
                publish(coverage_receipt(coverage, commit, secret))
                for row in coverage.rows.values():
                    row["event"] = None
                emit = now + 1
                dirty = False
            if once:
                return
            if not coverage.watch or now < retry:
                time.sleep(0.2)
                continue
            try:
                if ws is None:
                    ws = client.connect()
                    ws.send(
                        json.dumps(
                            {
                                "op": "subscribe",
                                "args": [
                                    "tickers." + coverage.rows[k]["symbol"]
                                    for k in sorted(coverage.watch)
                                ],
                            }
                        )
                    )
                    ws.settimeout(0.2)
                    heartbeat = now + 15
                    last_message = now
                    resync = now + 60
                if now >= resync:
                    # Cross-sequence gaps alone cannot prove missing deltas.
                    # Bound drift by requiring a new full ticker image.
                    coverage.subscribe(coverage.watch)
                    ws.close()
                    ws = None
                    dirty = True
                    continue
                if now - last_message > 30:
                    raise ConnectionError("heartbeat")
                if now >= heartbeat:
                    ws.send('{"op":"ping"}')
                    heartbeat = now + 15
                message = json.loads(ws.recv())
                last_message = now
                if message.get("success") is False:
                    raise ConnectionError("subscription")
                if message.get("topic"):
                    coverage.stream(message)
                    dirty = True
                    if any(coverage.rows[k]["stream"] == "gap" for k in coverage.watch):
                        raise ConnectionError("gap")
                    backoff = 1
            except websocket.WebSocketTimeoutException:
                if ws is not None:
                    continue
                retry = now + backoff
                backoff = min(60, backoff * 2)
            except (
                websocket.WebSocketException,
                OSError,
                ValueError,
                KeyError,
                TypeError,
                AttributeError,
            ):
                coverage.disconnect()
                dirty = True
                if ws:
                    ws.close()
                    ws = None
                retry = now + backoff
                backoff = min(60, backoff * 2)
    finally:
        pool.shutdown(wait=True)
        if ws:
            ws.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--key-file", type=Path, required=True)
    parser.add_argument("--watch", nargs="*", default=[])
    parser.add_argument("--dynamic", action="store_true")
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    if len(args.watch) > 100 or (args.once and args.watch):
        parser.error("use up to 100 streams in continuous mode only")
    root = Path(__file__).resolve().parents[1]
    commit = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=root, text=True
    ).strip()
    if subprocess.check_output(
        [
            "git",
            "status",
            "--porcelain",
            "--",
            "scripts/arm_a_coverage.py",
            "src/bt/institutional",
        ],
        cwd=root,
    ):
        parser.error("Use a clean pinned producer checkout")
    with vps1() as client:
        run(
            client,
            args.key_file.read_bytes().strip(),
            commit,
            args.watch,
            lambda frame: print(json.dumps(frame, separators=(",", ":")), flush=True),
            once=args.once,
            dynamic=args.dynamic,
        )
