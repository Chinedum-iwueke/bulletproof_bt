from decimal import Decimal as D

import pytest
from bt.institutional.arm_a_audit import VERSION, evaluate, lessons, relation, replay
from bt.institutional.arm_a_reflection import assess


def test_duplicate_and_insufficient_history_never_score():
    data = {"plan": {"version": VERSION}, "gate": {"status": "insufficient_history"}}
    with pytest.raises(ValueError, match="insufficient history"):
        evaluate(data, None)
    data["gate"]["status"] = "eligible"
    data["cases"] = [
        {"episode": "reused", "job": {"decision_id": str(i)}} for i in range(2)
    ]
    with pytest.raises(ValueError, match="duplicate"):
        evaluate(data, None)


def test_hindsight_and_calibration_ignore_later_quotes():
    a = {
        "listing": "X",
        "action": "abstain",
        "invalidation": "mid < 90",
        "opportunity": "long",
        "alternative_explanation": "noise",
        "strongest_objection": "mid < 99 | decline",
        "forecast": "P(mid up)=0.75 | rising",
        "assumptions": "bid > 90",
        "horizon_ms": 1000,
    }
    j = {
        "start": 0,
        "due": 1000,
        "answer": a,
        "phase": "horizon",
        "events": [],
        "corrections": [],
        "decision_id": "d",
        "evidence": ["f"],
        "age": 1000,
        "snapshot": {
            "view": {"bid": "99", "ask": "101"},
            "exchange_time": 0,
            "revision": "r",
        },
    }
    p = {
        "listing": "X",
        "revision": "r",
        "frame": "end",
        "ms": 1000,
        "as_of": 1000,
        "view": {"bid": "97", "ask": "99"},
    }
    c = {
        "episode": "e",
        "regime": "tight",
        "job": j,
        "close": None,
        "review": None,
        "forced": False,
        "assessment": "a",
        "finished": 10,
        "reflection": assess(j, [p]) | {"assessment": "supported"},
        "debate": {
            "original": a,
            "review": {"finding": "objection", "explanation": "mid < 99"},
        },
    }
    row = replay(
        c,
        lambda *_: [
            p,
            p | {"ms": 1001, "as_of": 1001, "view": {"bid": "79", "ask": "81"}},
        ],
    )
    assert D(row["brier"]) == D("0.5625")
    assert (
        row["breach_ms"] is None
        and row["objection_status"] == row["critic_status"] == "supported"
    )
    assert row["errors"] == ["reflection_conflict"] and row["net_usdt"] is None
    with pytest.raises(ValueError, match="terminal"):
        replay(c, lambda *_: [])


def test_paired_market_beta_and_unidentified_correlations():
    pairs = [("a", D(-1), D(2)), ("b", D(0), D(0)), ("c", D(1), D(-2))]
    assert relation(pairs[:2])["beta"] is None
    assert D(relation(pairs)["beta"]) == -2 and D(relation(pairs)["correlation"]) == -1
    assert relation([("a", D(1), D(0))] * 3)["beta"] is None


def test_lesson_excludes_simultaneous_unscored_and_foreign_cases():
    case = {
        "listing": "X",
        "regime": "wide",
        "net_usdt": "1",
        "original_status": "supported",
        "final_status": "supported",
        "errors": [],
        "review": None,
        "episode": "later",
        "start": 21,
        "end": 30,
    }
    prior = case | {
        "episode": "source",
        "start": 1,
        "end": 10,
        "review": {"id": "r", "at": 20},
        "errors": ["forecast_miss"],
    }
    test = lessons(
        [
            prior,
            case,
            case | {"start": 20},
            case | {"regime": "tight"},
            case | {"listing": "Y"},
            case | {"original_status": "unknown"},
        ]
    )[0]
    assert (
        test["after"] == ["later"]
        and test["adoption"] == "unverified"
        and D(test["rate_change"]) == -1
    )
    assert lessons([prior])[0]["rate_change"] is None
