import pytest
from bt.institutional.arm_a_investigation import investigate
from bt.institutional.receipt import digest


def test_read_only_reports_and_gaps():
    now = 1200000
    names = ["bybit:linear:" + s + "USDT" for s in ("BTC", "ETH")]
    rows = [
        dict(
            listing_id=k,
            state="fresh",
            stream="subscribed",
            status="Trading",
            quote=dict(
                exchange_time=now,
                view=dict(
                    bid="99",
                    ask="101",
                    bid_size="10",
                    ask_size="10",
                    fundingRate="0.001",
                    markPrice="100",
                    indexPrice="100",
                ),
            ),
            research=dict(
                at=now,
                windows={
                    "300": dict(
                        state="ok",
                        from_ms=now - 300000,
                        change_bp=[str(i * 50), None, "10", "8"],
                    )
                },
            ),
            bars=[[m, "100", "110", "90", "100"] for m in range(15, 20)],
        )
        for i, k in enumerate(names)
    ]
    frame = dict(rows=rows, as_of=now, discovery=dict(eligible=names))
    req = [
        dict(listing=names[1], seconds=300, method=m)
        for m in (
            "structure",
            "relative",
            "positioning",
            "volatility",
            "liquidity",
            "execution",
        )
    ]
    with pytest.raises(ValueError, match="budget"):
        investigate(frame, "a" * 64, req, [])
    data = investigate(frame, "a" * 64, req, [], limit=6)
    for r in data:
        assert not r["order_rights"] and not r["within_mandate"]
        assert digest({k: v for k, v in r.items() if k != "id"}) == r["id"]
    a, b, c, d, e, f = [r["result"] for r in data]
    assert (a["high"], a["low"]) == ("110", "90")
    assert float(b["relative_bp"]) == 50 and float(c["funding_bp"]) == 10
    assert (
        float(d["sample_std_bp"]) == 0
        and float(e["spread_bp"]) == 200
        and float(f["visible_round_trip_bp"]) == 200
    )
    rows[1]["bars"].pop()
    assert "unavailable" in investigate(frame, "a" * 64, req[:1], [])[0]["result"]
    rows[1]["quote"]["exchange_time"] += 1
    assert all(
        "unavailable" in r["result"] for r in investigate(frame, "a" * 64, req[:4], [])
    )


def test_tape_and_catalyst_replay(tmp_path):
    from bt.institutional.arm_a_events import Catalysts, Liquidations

    tape = Liquidations()
    assert tape.sample(5000) is None
    tape.start = 4000
    msg = dict(
        topic="allLiquidation.BTCUSDT",
        type="snapshot",
        ts=5000,
        data=[dict(T=4999, s="BTCUSDT", S="Buy", v="2", p="90")],
    )
    tape.ingest(msg, 5000)
    tape.ingest(msg, 5100)
    assert tape.sample(5100)["long_bankruptcy_usdt"] == "180"
    assert tape.sample(66000)["long_bankruptcy_usdt"] == "0"
    events = Catalysts(tmp_path / "events", ["calendar"])
    events.add(
        "calendar", "cpi", 100, 200, "inflation release", kind="macro", scheduled=500
    )
    events.add(
        "calendar", "cpi", 100, 400, "revised release", kind="macro", scheduled=700
    )
    assert events.at(199) == []
    assert events.at(399)[0]["scheduled"] == 500
    assert events.at(400)[0]["scheduled"] == 700
    with pytest.raises(ValueError):
        events.add("foreign", "a", 100, 200, "a")
    with pytest.raises(ValueError):
        events.add("calendar", "future", 300, 200, "future")


def test_isolated_methods_limits_and_asof():
    import time

    stamp = 1200000
    listing = "bybit:linear:ETHUSDT"
    r = dict(
        listing_id=listing,
        symbol="ETHUSDT",
        revision="e" * 64,
        status="Trading",
        stream="subscribed",
        state="fresh",
        quote={"exchange_time": stamp},
        bars=[[i, "100", "110", "90", str(100 + i - 15)] for i in range(15, 21)],
    )
    f = dict(rows=[r], as_of=stamp, discovery={"eligible": [listing]})
    req = [
        dict(
            listing=listing,
            seconds=300,
            method=m,
            brief="Compare five recent midpoint observations",
        )
        for m in ("trend", "reversal", "candles", "depth")
    ]
    order = dict(
        received=stamp,
        revision=r["revision"],
        raw=dict(
            retCode=0,
            result=dict(
                ts=stamp,
                s="ETHUSDT",
                b=[["100", "2"], ["99", "3"]],
                a=[["101", "3"], ["102", "1"]],
            ),
        ),
    )

    def run(**kwargs):
        return [
            row["result"]
            for row in investigate(
                f, "f" * 64, req, [], depths={listing: order}, **kwargs
            )
        ]

    trend, reversal, candles, depth = run()
    assert float(trend["slope_bp_per_min"]) == 100
    assert 1.26 < float(reversal["last_close_z"]) < 1.27
    assert "105" not in candles["sampled_ohlc"]
    assert depth["bid_within_10bp_usdt"] == "200" and depth["ask_vwap"] == "101.25"
    assert all(
        i["unavailable"] == "time_budget" for i in run(deadline=time.monotonic() - 1)
    )
    assert all(i["unavailable"] == "cancelled" for i in run(cancelled=lambda: True))
    order["received"] += 1
    assert "unavailable" in run()[-1]


def test_authenticated_macro(tmp_path):
    import hmac
    from bt.institutional.arm_a_events import Catalysts, import_release

    db = Catalysts(tmp_path / "cal", ["statistics"])
    raw = b'{"kind":"macro","identity":"cpi","published":10,"title":"Initial CPI","scheduled":1000}'
    key = b"x" * 32
    sig = hmac.digest(key, b"arm-news/1:statistics:" + raw, "sha256").hex()
    import_release(db, "statistics", raw, sig, key, lambda: 20)
    assert not db.at(19) and db.at(20)[0]["scheduled"] == 1000
    with pytest.raises(ValueError):
        import_release(db, "statistics", raw + b" ", sig, key, lambda: 30)
