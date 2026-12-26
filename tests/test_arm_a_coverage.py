from collections import deque
from copy import deepcopy

import pytest

from bt.institutional.arm_a import Coverage, coverage_receipt
from bt.institutional.receipt import verify_receipt

NOW = 1893456000000
KEY = "bybit:linear:BTCUSDT"
RAW = {
    "symbol": "BTCUSDT",
    "status": "Trading",
    "quoteCoin": "USDT",
    "settleCoin": "USDT",
    "contractType": "LinearPerpetual",
}
TICK = {
    "symbol": "BTCUSDT",
    "bid1Price": "100",
    "ask1Price": "101",
    "bid1Size": "2",
    "ask1Size": "4",
    "markPrice": "100.4",
    "lastPrice": "100.5",
    "indexPrice": "100.3",
    "fundingRate": "0.0001",
}


class Client:
    def __init__(self, *pages):
        self.pages = deque(pages)
        self.calls = []

    def get(self, path, params):
        self.calls.append(params.copy())
        return self.pages.popleft()


def page(*rows, cursor="", stamp=NOW, category="linear"):
    return {
        "retCode": 0,
        "time": stamp,
        "result": {"category": category, "nextPageCursor": cursor, "list": list(rows)},
    }


def example(n=1):
    c = Coverage(lambda: NOW)
    symbols = ["BTCUSDT"] + [f"ALT{i}USDT" for i in range(n - 1)]
    c.inventory(Client(page(*(RAW | {"symbol": s} for s in symbols))), "linear")
    c.tickers(Client(page(*(TICK | {"symbol": s} for s in symbols))), "linear")
    return c


def test_new_listing_halt_removal_and_partial():
    c = example()
    alt = RAW | {"symbol": "ETHUSDT"}
    client = Client(page(RAW, cursor="more"), page(alt))
    c.inventory(client, "linear")
    assert client.calls[-1]["cursor"] == "more"
    assert c.rows["bybit:linear:ETHUSDT"]["event"] == "listed"
    c.inventory(Client(page(alt, cursor="x"), page(alt, cursor="x")), "linear")
    assert c.health["linear"] == "partial" and c.rows[KEY]["status"] == "Trading"
    assert c.snapshot()["groups"]["linear_usdt_perpetual"]["fresh"] == 0
    c.inventory(Client(page(RAW | {"status": "Suspended"})), "linear")
    assert c.rows["bybit:linear:ETHUSDT"]["status"] == "removed"
    assert c.snapshot()["groups"]["linear_usdt_perpetual"]["excluded"] == 2


def test_class_separation_and_unsupported():
    c = example()
    c.inventory(Client(page(RAW, category="spot")), "spot")
    c.inventory(
        Client(page(RAW | {"contractType": "InversePerpetual"}, category="inverse")),
        "inverse",
    )
    assert len(c.rows) == 3
    assert c.snapshot()["groups"]["InversePerpetual"]["reasons"] == {"unsupported": 1}
    assert c.snapshot()["groups"]["spot"]["unobserved"] == 1


def test_stream_gap_disconnect_snapshot_and_staleness():
    c = example()
    c.subscribe([KEY])
    msg = {
        "topic": "tickers.BTCUSDT",
        "ts": NOW,
        "type": "snapshot",
        "cs": 100,
        "data": TICK,
    }
    c.stream(msg)
    c.stream(
        msg
        | {"type": "delta", "cs": 110, "data": {"symbol": "BTCUSDT", "ask1Size": "9"}}
    )
    assert c.rows[KEY]["quote"]["view"]["ask_size"] == "9"
    c.stream(msg | {"type": "delta", "cs": 112, "previous_sequence": 111})
    assert c.rows[KEY]["stream"] == "gap"
    c.stream(msg | {"type": "delta", "cs": 114})
    assert c.rows[KEY]["quote"] is None
    c.stream(msg)
    c.disconnect()
    assert c.snapshot()["rows"][0]["reason"] == "disconnected"
    c.stream(msg)
    assert c.snapshot()["rows"][0]["state"] == "fresh"
    c.clock = lambda: NOW + 15001
    assert c.snapshot()["rows"][0]["state"] == "stale"


@pytest.mark.parametrize(
    "change",
    [
        {"ask1Price": "90"},
        {"bid1Size": "0"},
        {"fundingRate": "NaN"},
        {"markPrice": "Infinity"},
    ],
)
def test_invalid_derivative_quote(change):
    c = example()
    c.quote(KEY, TICK | change, NOW)
    assert c.rows[KEY]["quote"] is None


def test_signed_deterministic_receipt_and_bars():
    c = example()
    c.clock = lambda: NOW + 60000
    c.quote(KEY, TICK, NOW + 60000)
    first = coverage_receipt(c, "a" * 40, b"b" * 32)
    assert len(first["receipt"]["result"]["rows"][0]["bars"]) == 2
    assert first == coverage_receipt(c, "a" * 40, b"b" * 32)
    assert verify_receipt(first["receipt"])
    altered = deepcopy(first["receipt"])
    altered["result"]["as_of"] += 1
    assert not verify_receipt(altered)


def test_rate_limit_skew_and_budget():
    c = example()
    c.inventory(Client(page(RAW, stamp=NOW + 6000)), "linear")
    assert c.health["linear"] == "clock_skew"
    client = Client({"retCode": 10006})
    c.inventory(client, "linear")
    c.inventory(client, "spot")
    assert len(client.calls) == 1 and c.health["spot"] == "rate_limit"
    with pytest.raises(ValueError):
        c.subscribe(range(101))


if __name__ == "__main__":
    # Deterministic synthetic replay for the isolated Hermes integration suite.
    import json
    import subprocess

    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    coverage = example(12)
    first = coverage_receipt(coverage, commit, b"b" * 32)
    coverage.clock = lambda: NOW + 100
    coverage.subscribe([KEY])
    coverage.disconnect()
    print(json.dumps([first, coverage_receipt(coverage, commit, b"b" * 32)]))


def test_no_direct_fallback(tmp_path, monkeypatch):
    from bt.institutional.arm_a_transport import PublicFeed

    feed = PublicFeed(tmp_path)

    def missing_socket(host):
        raise FileNotFoundError(host)

    monkeypatch.setattr(feed, "_socket", missing_socket)
    with pytest.raises(ValueError):
        feed.get("/v5/order/create", {})
    with pytest.raises(FileNotFoundError):
        feed.get("/v5/market/tickers", {"category": "linear"})
    with pytest.raises(FileNotFoundError):
        feed.connect()


def test_background_refresh_cannot_resurrect_a_dropped_stream():
    from scripts.arm_a_coverage import merge

    current = example()
    current.subscribe([KEY])
    current.stream(
        {
            "topic": "tickers.BTCUSDT",
            "ts": NOW,
            "type": "snapshot",
            "cs": 100,
            "data": TICK,
        }
    )
    pending = deepcopy(current)
    current.disconnect()
    assert not merge(pending, current, {KEY})
    assert pending.rows[KEY]["quote"] is None
    assert pending.rows[KEY]["stream"] == "disconnected"
