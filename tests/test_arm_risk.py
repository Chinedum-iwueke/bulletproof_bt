"""Offline synthetic public rules, account and chronological paired observations."""

import json
import os
from copy import deepcopy
from decimal import Decimal as D
from pathlib import Path

import pytest

from bt.institutional.arm_a_competency import capture
from bt.institutional.arm_risk import drawdowns, size, stress
from bt.institutional.arm_risk_study import calculate, independent_checks
from bt.institutional.receipt import digest
from tests.arm_a_public_fixture import Public
from tests.test_arm_a_execution import MS, NOW, OK, ack, fixture, quote


def study(tmp_path):
    book, _, ctx, *_ = fixture(
        tmp_path / "research", cohort="generalist", continuous=True, basket=True
    )
    key = book.keys["feed"]
    rows = [[NOW - 100 + i, (i % 7 - 3) * 10, i % 4 - 1] for i in range(60)]
    data = {
        "environment": book.env,
        "frame": ctx["frame"],
        "history": rows,
        "capture": capture(Public(book.env, NOW), book.symbols, lambda: NOW, key),
        "account": {
            "as_of": NOW,
            "equity_cents": 5000,
            "free_cents": 5000,
            "isolated_cents": 0,
            "held_cents": 0,
            "pending_cents": 0,
            "reserved_cents": 0,
        },
    }
    data["source"] = {
        "history": digest(rows),
        "available_ms": NOW,
        "artifact": "d" * 64,
        "benchmark": "synthetic",
        "unit": "net_bps",
        "horizon_seconds": 3600,
    }
    a = {
        "source": digest(data["source"]),
        "contract": "paper",
        "products": book.symbols,
        "environment": digest(book.env),
        "history": digest(rows),
        "commit": ctx["commit"],
        "rule_version": "test-linear-1",
        "end_ms": NOW + 86400000,
        "age_ms": 5000,
        "hold_seconds": 3600,
        "margin": "cross",
        "budget_cents": 5000,
        "gross_cents": 5000,
        "venue_leverage": 1,
        "ceiling_bps": 10000,
        "loss_cents": 100,
        "total_cents": 300,
        "buffer_cents": 100,
        "gap_bps": 100,
        "slippage_bps": 10,
        "divergence_bps": 100,
        "vol_target_bps": 50,
    }
    choice = {
        "allocation_bps": 3000,
        "stressed_loss_bps": 200,
        "method": "fixed_fractional_bps",
    }
    return a, data, key, choice


def test_policy_and_reproduction(tmp_path):
    a, data, key, choice = study(tmp_path)
    report = calculate(a, data, MS, key, choice)
    assert report["status"] == "proposed" and report["paths"]["paths"] == 6
    assert report == calculate(a, data, MS, key, choice)
    checks = independent_checks(a, data, choice, report)
    assert len(checks["outage"]) == 4 and checks["tail_bps"] == 30
    report["cases"]["BTCUSDT:buy"]["stress"]["initial_margin_cents"] += 1
    with pytest.raises(ValueError, match="disagreement"):
        independent_checks(a, data, choice, report)
    if os.getenv("ARM_RISK_FIXTURE"):
        Path(os.environ["ARM_RISK_FIXTURE"]).write_text(
            json.dumps(data, sort_keys=True, indent=2) + "\n"
        )


def test_insufficient_or_stale_evidence(tmp_path):
    a, data, key, c = study(tmp_path)
    with pytest.raises(ValueError, match="stale"):
        calculate(a, data, MS + 5001, key, c)
    data["history"].pop()
    with pytest.raises(ValueError, match="unbound"):
        calculate(a, data, MS, key, c)
    data["history"] = data["history"][:12]
    for rows in (data["history"], []):
        data["history"] = rows
        data["source"]["history"] = digest(rows)
        pinned = a | {"history": digest(rows), "source": digest(data["source"])}
        assert calculate(pinned, data, MS, key, c)["status"] == "abstain"
    data["source"]["benchmark"] = "changed"
    with pytest.raises(ValueError, match="unbound_source"):
        calculate(pinned, data, MS, key, c)


def test_near_ruin_is_not_bankruptcy():
    assert drawdowns([[i, -9000, 0] for i in range(10)], 10000)["ruined"] == 0


def test_leverage_setting_not_target_and_isolation(tmp_path):
    a, data, key, c = study(tmp_path)
    with pytest.raises(ValueError, match="study_only"):
        calculate(a | {"venue_leverage": 3}, data, MS, key, c)
    spec = data["environment"]["members"]["BTCUSDT"]
    book = data["account"]
    high = a | {
        "venue_leverage": 3,
        "contract": "study",
        "gross_cents": 15000,
        "ceiling_bps": 30000,
    }
    one = stress(a, spec, book, D(1200))
    three = stress(high, spec, book, D(1200))
    tripled = stress(high, spec, book, D(3600))
    assert (
        one["initial_margin_cents"],
        three["initial_margin_cents"],
        tripled["initial_margin_cents"],
    ) == (1200, 400, 1200)
    assert (
        one["effective_bps"] == three["effective_bps"] == tripled["effective_bps"] // 3
    )
    assert (
        one["worst_loss_cents"]
        == three["worst_loss_cents"]
        < tripled["worst_loss_cents"]
    )
    isolated = stress(
        high | {"margin": "isolated"}, spec, book | {"isolated_cents": 400}, D(1200)
    )
    assert isolated["worst_headroom_cents"] < three["worst_headroom_cents"]
    assert "collateral" in isolated["vetoes"]
    assert (
        calculate(a, data, MS, key, c | {"allocation_bps": 7000})["status"]
        == "rejected"
    )
    assert drawdowns([[i, -5000, 0] for i in range(30)], 30000)["ruined"] == 3


def test_maximal_lot_tier_crossing_and_pending(tmp_path):
    a, data, _, _ = study(tmp_path)
    e = deepcopy(data["environment"]["members"]["BTCUSDT"])
    book = data["account"]
    view = {"markPrice": "100", "ask": "100", "bid": "99.9", "ask_size": "10"}
    a.update(loss_cents=1000)
    exact = size(a, e, book, view, "1", "buy")
    assert D(exact["permitted"]) == D("0.4") and exact["binding"] == "collateral"
    assert D(
        size(
            a,
            e,
            book | {"pending_cents": 1000, "reserved_cents": 1000},
            view,
            "1",
            "buy",
        )["permitted"]
    ) == D("0.2")
    assert D(size(a, e, book, view, "0.099", "buy")["permitted"]) == 0
    first = e["tiers"][0]
    e["tiers"] = [
        first | {"notional_cap": "20"},
        first | {"notional_floor": "20", "maximum_leverage": "2", "tier": 2},
    ]
    assert D(
        size(a | {"venue_leverage": 3}, e, book, view, "1", "buy")["permitted"]
    ) == D("0.1")


@pytest.mark.parametrize("allocation,expected", [(2000, "0.5"), (100, "0")])
def test_registry_policy_enforced_before_order_and_fill(tmp_path, allocation, expected):
    book, _, ctx, intent, envelope, _ = fixture(
        tmp_path / "policy",
        cohort="architect",
        continuous=True,
        allocation=allocation,
        veto=expected == "0",
    )
    result = envelope["receipt"]["result"]
    assert D(result["sizing"]["permitted"]) == D(intent.quantity) == D(expected)
    created = book.submit(intent, envelope, MS)
    if expected == "0":
        assert created["kind"] == "veto" and result["reasons"] == ["no_permitted_lot"]
        return
    ack(book)
    filled = book.tick(
        MS + 100, quote(ctx, MS + 100, size="2"), qualification=ctx["exam"], **OK
    )
    assert filled["kind"] == "filled" and D(filled["quantity"]) == D(expected)


@pytest.mark.parametrize("denied", [False, True])
def test_concurrent_pool_ack_required_and_replayed(tmp_path, denied):
    from bt.institutional.arm_a_risk import mac

    pool = {"tightened_bps": 5000}
    book, reopen, ctx, intent, risk, _ = fixture(
        tmp_path / "shared",
        cohort="architect",
        continuous=True,
        allocation=2000,
        pool=pool,
    )
    with pytest.raises(ValueError, match="unjournaled reservation"):
        reopen().reconcile(shutdown=True)
    working = book.submit(intent, risk, MS)
    event = working["event_id"]
    key = book.keys["execution"]
    proof = mac(key, "vm2:" + event)
    with pytest.raises(ValueError, match="portfolio proof"):
        book.acknowledge(event, proof)

    def tick(n, factor=10000):
        return reopen().tick(
            MS + n,
            quote(ctx, MS + n, size="2"),
            qualification=ctx["exam"],
            pool_factor=factor,
            **OK,
        )

    assert tick(80) is None

    def confirm(event):
        packet = {
            "portfolio_receipt": "e" * 64,
            "pool_denied": denied,
            "pool_factor": 10000,
        }
        packet["signature"] = mac(key, "pool:" + digest([event, packet]))
        with pytest.raises(ValueError, match="portfolio proof"):
            book.acknowledge(
                event,
                mac(key, "vm2:" + event),
                pool_ack=packet | {"pool_denied": not denied},
            )
        book.acknowledge(event, mac(key, "vm2:" + event), pool_ack=packet)

    confirm(event)
    outcome = tick(100)
    assert outcome["kind"] == ("veto" if denied else "filled")
    confirm(outcome["event_id"])
    assert reopen().reconcile(shutdown=True) == outcome
    if not denied:
        stop = tick(200, 5000)
        assert stop["protecting"] and stop["halt"] == "margin"
        assert tick(300, 0)["kind"] == "closed"


def test_interruption_matrix(tmp_path):
    from scripts.arm_risk_drills import exercise

    results = exercise(tmp_path)
    assert set(results) == {"quota", "journal", "manual_stop", "stale", "disconnect"}
    assert all(
        e["path"] == ["working", "partial", "halt", "closed"] for e in results.values()
    )


def test_large_paper_quarantine_and_reinstatement(tmp_path):
    from tests.test_arm_a_execution import resign

    a, data, key, c = study(tmp_path)
    members = data["environment"]["members"]
    rows = data["frame"]["receipt"]["result"]["rows"]
    original = next(r for r in rows if r["listing_id"] == "bybit:linear:BTCUSDT")
    for i in range(12):
        symbol = f"XX{i}USDT"
        spec = deepcopy(members["BTCUSDT"])
        spec["listing"].update(symbol=symbol, baseCoin=f"XX{i}")
        members[symbol] = spec
        row = deepcopy(original)
        row.update(
            symbol=symbol,
            listing_id="bybit:linear:" + symbol,
            revision=digest(spec["listing"]),
        )
        rows.append(row)
    a.update(products=list(members), environment=digest(data["environment"]))
    data["capture"] = capture(
        Public(data["environment"], NOW), a["products"], lambda: NOW, key
    )
    clean = deepcopy(data)
    rows[-1]["state"] = "stale"
    rows[-2]["quote"]["view"]["indexPrice"] = "1"
    rows[-3]["quote"]["view"]["ask_size"] = "0.00001"
    from bt.institutional.arm_a_competency import signature

    cap = data["capture"]
    cap["body"]["rows"].pop("XX8USDT")
    cap["signature"] = signature(key, "arm-a-public-capture/v1", cap["body"])
    resign(data["frame"], key)
    report = calculate(a, data, MS, key, c)
    assert report["status"] == "proposed"
    assert set(report["excluded"]) == {"XX8USDT", "XX9USDT", "XX10USDT", "XX11USDT"}
    assert len(report["executable_at_snapshot"]) == 10
    assert len(independent_checks(a, data, c, report)["outage"]) == 28
    assert report["cases"]["XX8USDT:buy"]["sizing"] is None
    rows[-5]["state"] = "stale"
    resign(data["frame"], key)
    with pytest.raises(ValueError, match="insufficient_fresh_coverage"):
        calculate(a, data, MS, key, c)
    resign(clean["frame"], key)
    assert len(calculate(a, clean, MS, key, c)["executable_at_snapshot"]) == 14
    clean["capture"]["signature"] = "0" * 64
    with pytest.raises(ValueError):
        calculate(a, clean, MS, key, c)


def test_extreme_floor_and_pinned_budget(tmp_path):
    from bt.institutional.arm_risk_study import evidence
    from bt.institutional.arm_risk import dispatch_limits

    a, data, key, c = study(tmp_path)
    a.update(controls={"loss_bps": 200}, qualification="f" * 64)
    f = evidence(a, data, MS, key)
    assert 0 < f["feasibility"]["max_bps"] < 150
    assert not f["feasibility"]["two_sided_at_max"]
    report = calculate(a, data, MS, key, c)
    assert report["status"] == "rejected"
    stress_case = report["cases"]["BTCUSDT:sell"]["stress"]["matrix"]
    assert stress_case["short_squeeze"]["loss_cents"] > 1950
    assert stress_case["long_wipeout"]["loss_cents"] > 1500
    with pytest.raises(ValueError, match="changed_loss_budget"):
        calculate(a, data, MS, key, c | {"stressed_loss_bps": 199})
    policy = c | dict(tail_floor="extreme-v1")
    terms = dict(
        experiment={"policy": policy},
        paper_risk=a | dict(cluster_cents=5000, net_cents=5000),
        max_hold_seconds=3600,
        daily_drawdown_usdt_cents=100,
        total_drawdown_usdt_cents=300,
    )
    limits = dispatch_limits(terms, D(5000), D(0), D(0))
    spec = f["specifications"]["BTCUSDT"]
    assert "loss" in stress(limits, spec, data["account"], D(1500))["vetoes"]
    assert (
        D(
            size(limits, spec, data["account"], f["prices"]["BTCUSDT"], "1", "sell")[
                "permitted"
            ]
        )
        == 0
    )


def test_portfolio_diagnostics():
    from bt.institutional.arm_risk_study import portfolio_diagnostics

    rows = [[i, (-1) ** i, 2 * (-1) ** (i // 2)] for i in range(40)]
    report = portfolio_diagnostics(rows)
    assert report["diagnostic_only"]
    methods = report["methods"]
    assert methods["inverse_volatility"]["first_weight_bps"] == 6666
    assert methods["minimum_variance"]["first_weight_bps"] == 8000
    assert methods["equal_weight"]["first_weight_bps"] == 5000
    assert all(
        x["perfect_correlation_vol_bps"] >= x["vol_bps"] for x in methods.values()
    )
    assert not portfolio_diagnostics(rows[:5])["available"]
    assert not portfolio_diagnostics([[i, i, i] for i in range(40)])["available"]


@pytest.mark.parametrize("side,exit_side", [("buy", "bid"), ("sell", "ask")])
def test_managed_lot_requires_exit_depth(tmp_path, side, exit_side):
    a, data, _, _ = study(tmp_path)
    a.update(controls={"loss_bps": 8000}, loss_cents=4000)
    env = data["environment"]["members"]["BTCUSDT"]
    view = dict(markPrice="100", ask="100", bid="99.9", ask_size="10", bid_size="10")
    view[exit_side + "_size"] = "0.15"
    result = size(a, env, data["account"], view, "1", side)
    assert D(result["permitted"]) == D("0.1")
    assert result["binding"] == "exit_depth"
    account = data["account"] | {"quantity": "0.1" if side == "buy" else "-0.1"}
    assert D(size(a, env, account, view, "1", side)["permitted"]) == 0
    view[exit_side + "_size"] = "0.3"
    assert D(size(a, env, account, view, "1", side)["permitted"]) == D("0.2")
