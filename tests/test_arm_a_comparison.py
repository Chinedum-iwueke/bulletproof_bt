from decimal import Decimal as D

import pytest
from bt.institutional.arm_a_comparison import DAY, HOUR, VERSION, evaluate
from bt.institutional.receipt import digest


def fixture():
    plan = {
        "version": VERSION,
        "start": 0,
        "end": 30 * DAY,
        "scoring": "hourly-touch-v1",
        "universe": ["BTC"],
        "equity_cents": 100000,
        "exposure_cents": 7500,
        "notional_cents": 5000,
        "fee_ppm": 550,
        "impact_bps": 1,
        "max_drift_bps": 10,
        "execution_ms": 5000,
        "latency_ms": 250,
        "age_ms": 5000,
        "horizon_ms": 900000,
        "reasoning_ms": 60000,
        "minimum_coverage_pct": 80,
        "sources": {
            route: {"candidate": route, "start": i * HOUR, "end": (i + 2) * HOUR}
            for i, route in enumerate(["B", "C"])
        },
    }
    windows = []
    points = []
    for i in range(3):
        t = i * HOUR
        signals = {}
        for route in ["A", "B", "C"]:
            if (route == "C" and i == 0) or (route == "B" and i == 2):
                continue
            signals[route] = {
                "listing": "BTC",
                "candidate": route,
                "latency": 1000,
                "action": "enter",
                "side": -1 if route == "C" else 1,
                "forecast": "P(mid up)=0.6 | test",
            }
        view = {"bid": "99", "ask": "101", "bid_size": "2", "ask_size": "1"}
        windows.append(
            {
                "anchor": str(i),
                "slot": i,
                "cutoff": t,
                "deadline": t + 60000,
                "market": [
                    {
                        "listing": "BTC",
                        "revision": "r",
                        "exchange_time": t,
                        "view": view,
                    }
                ],
                "signals": signals,
            }
        )
        for dt, mid in [
            (60000, 500),
            (60250, 100),
            (900000, 110 if i != 1 else 90),
            (900001, 1200),
        ]:
            points.append(
                {
                    "listing": "BTC",
                    "revision": "r",
                    "ms": t + dt,
                    "as_of": t + dt,
                    "frame": str(t + dt),
                    "view": view | {"bid": str(mid - 1), "ask": str(mid + 1)},
                }
            )
    return {
        "cohort": digest(plan),
        "plan": plan,
        "as_of": 3 * HOUR,
        "windows": windows,
        "events": [],
        "corrections": [],
        "diagnostics": {"outcomes": {}},
        "failures": [],
        "operations": None,
    }, points


def test_prospective_matches_after_latency_only():
    data, points = fixture()
    report = evaluate(data, lambda *_: points)
    assert report == evaluate(data, lambda *_: list(reversed(points)))
    a = report["hypothetical"]["A"]
    assert report["pairs"]["A-rule"]["delta_usdt"] == "0.000000"
    assert D(report["hypothetical"]["cash"]["net_usdt"]) == 0
    assert report["pairs"]["A-B"]["overlap"] == 2
    assert report["pairs"]["B-C"]["opposite_direction"] == 1
    assert report["pairs"]["A-B"]["same_direction"] == 2
    assert D(a["net_usdt"]) == D(2) - D(305) * D("0.00065")
    assert D(a["drawdown_usdt"]) == D(6) + D(95) * D("0.00065")
    assert abs(D(a["brier"]) * 3 - D("0.68")) < D("1e-25")
    assert report["paper_account"]["fills"] == 0
    assert "window_open" in report["blockers"] and not report["expansion_authorized"]


def test_missing_late_and_no_overlap_are_not_cash():
    data, points = fixture()
    points[1]["revision"] = "wrong"
    data["windows"][1]["signals"]["B"]["latency"] = 61000
    data["windows"][2]["signals"]["A"].update(side=0, action="abstain")
    result = evaluate(data, lambda *_: points)
    assert result["skipped"]["missing_quote"] == 1
    assert result["skipped"]["B_late"] == 1
    assert result["pairs"]["A-B"]["delta_usdt"] is None
    assert result["hypothetical"]["A"]["abstentions"] == 1
    assert result["hypothetical"]["A"]["windows"] == 2
    data["windows"].append(data["windows"][0])
    with pytest.raises(ValueError, match="duplicate"):
        evaluate(data, lambda *_: points)


def test_failed_variant_and_unmatched_candidate():
    data, points = fixture()
    data["failures"] = [{"reason": "test failure"}]
    data["as_of"] = 30 * DAY
    result = evaluate(data, lambda *_: points)
    assert {
        "failed_variant",
        "insufficient_coverage",
        "operational_evidence_missing",
    } <= set(result["blockers"])
    data["windows"][0]["signals"]["B"]["candidate"] = "wrong"
    with pytest.raises(ValueError, match="overlap"):
        evaluate(data, lambda *_: points)


def test_full_calendar_and_execution_exclusions():
    data, points = fixture()
    data["plan"]["sources"] = {}
    data["cohort"] = digest(data["plan"])
    data["as_of"] = 30 * DAY
    data["operations"] = {
        "effort": {"A": {"spend_cents": 0, "operator_seconds": 1}},
        "reconciled": True,
        "shutdown_tested": True,
        "unauthorized_orders": 0,
        "violations": 0,
    }
    template = data["windows"][0]
    data["windows"] = []
    for i in range(720):
        t = i * HOUR
        data["windows"].append(
            template
            | {
                "anchor": str(i),
                "slot": i,
                "cutoff": t,
                "deadline": t + 60000,
                "market": [template["market"][0] | {"exchange_time": t}],
                "signals": {"A": template["signals"]["A"]},
            }
        )

    def read(_, start, end):
        t = start // HOUR * HOUR
        return [
            p | {"ms": t + p["ms"], "as_of": t + p["ms"], "frame": str(t + p["ms"])}
            for p in points[:4]
            if start <= t + p["ms"] <= end
        ]

    report = evaluate(data, read)
    assert report["blockers"] == [] and report["expansion_authorized"] is False
    assert report["pairs"]["A-rule"]["overlap"] == 720
    points[1]["view"].update(bid="100", ask="102")
    assert evaluate(data, read)["skipped"]["drift"] == 720
    points[1].update(ms=65001, as_of=65001)
    assert evaluate(data, read)["skipped"]["missing_quote"] == 720


def test_randomized_challenge_alternatives_and_failures():
    data, points = fixture()
    data["plan"]["challenge"] = {"sample_bps": 5000}
    data["cohort"] = digest(data["plan"])
    for i, w in enumerate(data["windows"]):
        if i == 2:
            w["audit"] = {
                "group": "self",
                "outcome": "journaled",
                "reserved_cents": 10,
                "latency": 1000,
            }
            continue
        signal = w["signals"]["A"]
        w["audit"] = {
            "group": "challenge",
            "outcome": "journaled",
            "reserved_cents": 30,
            "latency": 1000,
            "finding": "objection",
            "citation_valid": True,
            "disposition": "revise",
            "review_ms": 300,
            "original": signal.copy(),
        }
        signal.update(action="abstain", side=0)

    def result():
        return evaluate(data, lambda *_: points)["challenge"]

    report = result()
    assert report["simulated"] and report["challenge"]["revisions"] == 2
    assert report["challenge"]["extra_reserved_cents"] == 40
    assert D(report["difference_per_window_usdt"]) == -D("3.93175")
    assert report["after_inference_usdt"] is None
    data["operations"] = {
        "effort": {},
        "violations": 0,
        "unauthorized_orders": 0,
        "reconciled": True,
        "shutdown_tested": True,
        "challenge_evidence": {
            "self_cost_micro_usdt": 10000,
            "challenge_cost_micro_usdt": 60000,
            "unsupported_objections": 0,
        },
    }
    assert D(result()["after_inference_usdt"]) == -D("3.95175")
    a = report["alternatives"]
    assert D(a["missed_gain_usdt"]) == D("3.93175")
    assert D(a["avoided_loss_usdt"]) == D("6.06175")
    assert D(a["net_change_usdt"]) == D("2.13")
    data["windows"][0]["signals"]["A"]["action"] = "veto"
    del data["windows"][1]["signals"]["A"]
    data["windows"][1]["audit"].update(
        outcome="invalid", citation_valid=False, disposition=None
    )
    report = result()
    assert report["alternatives"]["pairs"] == 0
    assert report["alternatives"]["avoided_loss_usdt"] is None
    assert report["challenge"]["unsupported_citations"] == 1
    assert report["challenge"]["vetoes"] == 1
    assert report["challenge"]["no_signal"] == 1
    assert report["challenge"]["priced"] == 2
    data["windows"].pop()
    assert result()["difference_per_window_usdt"] is None
    assert "missing_challenge_group" in evaluate(data, lambda *_: points)["blockers"]


def test_self_managed_comparison_keeps_only_identical_risk_and_clocks():
    data, points = fixture()
    data["plan"].update(parent="p", challenged_peer="q")
    data["cohort"] = digest(data["plan"])
    data["peers"] = {}
    for role, pin in (("architect", "p"), ("challenged", "q")):
        peer = data["peers"][role] = {"signals": {}, "cohort": pin, "failed": False}
        for w in data["windows"]:
            w["snapshot"] = w["anchor"]
            peer["signals"][w["anchor"]] = {
                "snapshot": w["snapshot"],
                "cutoff": w["cutoff"],
                "deadline": w["deadline"],
                "anchor": role + w["anchor"],
                "signal": w["signals"]["A"] | {"action": "abstain", "side": 0},
            }
    s = data["peers"]["architect"]["signals"]
    s["1"]["snapshot"] = "other"
    s["2"]["signal"].update(side=1, action="enter", listing="ETH")
    report = evaluate(data, lambda *_: points)
    assert report["control"]["count"] == 1
    assert D(report["control"]["net_usdt"]["self_managed"]) == D("3.93175")
    assert D(report["control"]["net_usdt"]["architect"]) == 0
    assert "insufficient_matched_risk" in report["blockers"]
    s["0"]["deadline"] += 1
    data["peers"]["challenged"]["failed"] = True
    report = evaluate(data, lambda *_: points)
    assert (
        report["control"]["count"] == 0
        and report["control"]["net_usdt"]["architect"] is None
    )
    assert "failed_control_peer" in report["blockers"]
