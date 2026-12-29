from decimal import Decimal as D

import pytest
from bt.institutional.arm_a_reflection import assess
from bt.institutional.receipt import digest


def job():
    return {
        "phase": "horizon",
        "start": 0,
        "due": 1000,
        "age": 500,
        "events": [],
        "corrections": [],
        "snapshot": {"view": {"bid": "99", "ask": "101"}, "revision": "a"},
        "answer": {
            "action": "abstain",
            "listing": "BTC",
            "forecast": "P(mid up)=0.60 | a mild upwards bias",
            "assumptions": "bid > 98; liquidity persists",
            "opportunity": "long",
            "invalidation": "ask < 100",
            "expected_cost_usdt_cents": 10,
            "strongest_objection": "Expensive spread",
            "alternative_explanation": "Transient inventory",
            "horizon_ms": 1000,
        },
    }


def point(ms, mid):
    return {
        "ms": ms,
        "as_of": ms,
        "listing": "BTC",
        "revision": "a",
        "frame": str(ms),
        "view": {"bid": str(mid - 1), "ask": str(mid + 1)},
    }


def test_census_hypothetical_and_no_future_leakage():
    j = job()
    result = assess(j, [point(500, 98), point(1000, 105), point(1001, 70)])
    assert result["hypothetical_move_per_unit"] == "5"
    assert result["fill_count"] == 0 and result["net_usdt"] is None
    assert D(result["brier"]) == D("0.16")
    assert [x["status"] for x in result["claims"]] == ["supported", "unknown"]
    assert result["first_observed_invalidation_ms"] == 500
    assert result["adverse"] == "-2" and result["favorable"] == "5"
    missing = assess(
        j,
        [
            point(499, 100),
            point(900, 104) | {"as_of": 1001},
            point(950, 101) | {"revision": "b"},
        ],
    )
    assert missing["brier"] is None and missing["terminal_frame"] is None
    assert "missing terminal quote" in missing["unresolved"]


def test_empty_portfolio_and_scale_in():
    j = job() | {"phase": "daily", "counts": {"abstain": 2}}
    assert assess(j, [])["net_usdt"] == "0"
    for i, (qty, px, entry, held, gross) in enumerate(
        [(1, 100, 100, 1, 0), (1, 102, 101, 2, 0), (-2, 104, 0, 0, 6)]
    ):
        e = {
            "mode": "paper",
            "order_rights": False,
            "previous": j["events"][-1]["event_id"] if i else "0" * 64,
            "observed_ms": 100 * (i + 1),
            "decision_id": str(i),
            "fill_quantity": str(qty),
            "fill_price": str(px),
            "fee": "1",
            "fees": str(i + 1),
            "funding": "0",
            "realized": str(gross),
            "quantity": str(held),
            "entry": str(entry),
            "net": str(gross - i - 1),
            "kind": "filled" if held else "closed",
            "halt": None,
        }
        j["events"].append(e | {"event_id": digest(e)})
    assert assess(j, [])["net_usdt"] == "3"
    j["start"] = 250
    assert assess(j, [])["net_usdt"] == "5"
    j.update(start=0, phase="close", due=300)
    result = assess(j, [point(200, 103)])
    assert result["forecast_status"] == "unknown"
    assert [p["decision"] for p in result["position_path"]] == ["0", "1", "2"]
    j["events"][1]["entry"] = "108"
    with pytest.raises(ValueError, match="invalid execution"):
        assess(j, [])
