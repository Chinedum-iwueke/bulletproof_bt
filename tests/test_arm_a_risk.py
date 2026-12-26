"""Offline exam, dispatch and cross-repository replay. Synthetic dependencies only."""

from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from dataclasses import replace
from uuid import uuid4

import pytest

from bt.institutional.arm_a import Coverage, coverage_receipt
from bt.institutional.arm_a_qualification import exam_key
from bt.institutional.arm_a_risk import Intent, SOURCES, mac, paper_risk_receipt
from bt.institutional.receipt import digest, build_receipt, verify_receipt
from tests.test_arm_a_coverage import NOW, RAW, TICK, Client, page, KEY

KEYS = {k: k.encode() * 12 for k in ("risk", "authority", "feed")}
MS = NOW + 100
CAND = "b" * 64
POOL = "12345678-1234-4567-8234-567812345678"


def sample(commit="a" * 40):
    raw = RAW | {
        "lotSizeFilter": {
            "qtyStep": "0.1",
            "minOrderQty": "0.1",
            "maxOrderQty": "100",
            "minNotionalValue": "5",
        },
        "priceFilter": {"tickSize": "0.1"},
        "fundingInterval": "480",
    }
    c = Coverage(lambda: NOW)
    for cat in c.health:
        c.inventory(Client(page(raw, category=cat)), cat)
    c.subscribe([KEY])
    c.stream(
        {
            "topic": "tickers.BTCUSDT",
            "type": "snapshot",
            "ts": NOW,
            "cs": 1,
            "data": TICK,
        }
    )
    frame = coverage_receipt(c, commit, KEYS["feed"])
    env = {
        "listing": raw,
        "version": "test-linear-1",
        "mode": "paper",
        "account": "cross_one_way",
        "venue": "bybit",
        "tiers": [
            {
                "tier": 1,
                "notional_floor": "0",
                "notional_cap": "10000",
                "maximum_leverage": "10",
                "maintenance_margin_rate": "0.05",
                "maintenance_amount": "0",
            }
        ],
        "fee_rate": "0.001",
        "funding_cap": "0.001",
        "funding_interval_hours": "8",
        "observed_ms": NOW - 5000,
        "expires_ms": NOW + 60000,
    }
    agent = str(uuid4())
    exam = {
        "environment": digest(env),
        "answers": exam_key(env),
        "tested_ms": NOW - 500,
        "agent_id": agent,
    }
    policy = {
        "version": "arm-a-003/v1",
        "portfolio": POOL,
        "candidate": CAND,
        "rule_version": env["version"],
        "environment": digest(env),
        "exam": digest(exam),
        "leverage": 1,
        "gross_cents": 18000,
        "net_cents": 17500,
        "cluster_cents": 17000,
        "loss_cents": 1800,
        "buffer_cents": 500,
        "gap_bps": 1000,
        "slippage_bps": 20,
        "divergence_bps": 100,
        "max_orders": 5,
    }
    terms = {
        "objective": "Study perpetual trades",
        "start": "2030-01-01T00:00:00Z",
        "end": "2030-01-02T00:00:00Z",
        "reporting_timezone": "UTC",
        "bybit_linear_perpetual": ["BTCUSDT"],
        "bybit_spot": [],
        "max_hold_seconds": 3600,
        "tools": ["snapshot"],
        "model": "fixture",
        "model_version": "offline",
        "review_seconds": 60,
        "max_quote_age_ms": 1000,
        "max_calls": 10,
        "max_cost_usd_cents": 10,
        "max_exposure_usdt_cents": 20000,
        "daily_drawdown_usdt_cents": 2000,
        "total_drawdown_usdt_cents": 3000,
        "expiry": "block_entries_monitor_until_reconciled",
        "paper_risk": policy,
    }
    contract = {
        "agent_id": agent,
        "version": "arm-a-001/v1",
        "previous": None,
        "mode": "paper_only",
        "terms": terms,
        "registration": {"identity": "pilot", "slot": 1, "virtual_usdt_cents": 30000},
        "interpretation": "Explore BTCUSDT on Bybit USDT linear perpetuals without leverage for at most 3600 seconds per position. Report daily net P&L in UTC, including flat days. No trade quota or loss chasing.",
    }
    dossier = {
        "schema_version": "portfolio-candidate-dossier-v1.0.0",
        "authority": dict.fromkeys(
            ("portfolio_allocation", "capital", "orders", "self_promotion"),
            "prohibited",
        ),
        "allocated": False,
        "decision": "candidate",
        "candidate_digests": [CAND],
    }
    dossier["dossier_digest"] = digest(dossier)
    deps = {}
    for kind, result in {
        "RISK-001": {"admissible": True},
        "RISK-003": {"qualified": True, "budget_capital": 300},
        "EXEC-001": {"reconstructable": True},
        "EXEC-004": {"qualified": True, "reconciliation": {"submission_allowed": True}},
        "RISK-004": {
            "port001_dossier_digest": dossier["dossier_digest"],
            "automatic_transition": False,
            "candidate_digest": CAND,
            "eligible_for_authority_review": True,
            "recommended_action": "allocate",
            "requested_action": "allocate",
            "known_at": "2030-01-01T00:00:00Z",
            "expires_at": "2030-01-01T01:00:00Z",
        },
    }.items():
        if kind == "RISK-004":
            result["dependency_receipts"] = {
                "RISK-003": deps["RISK-003"]["receipt_digest"]
            }
        deps[kind] = build_receipt(
            milestone=kind,
            producer="bt.institutional." + SOURCES[kind],
            producer_version="fixture",
            source_commit=commit,
            inputs={},
            dataset_digest="a" * 64,
            configuration={},
            artifacts={},
            result=result,
        ).as_dict()
    return {
        "environment": env,
        "exam": exam,
        "dependencies": deps,
        "portfolio": dossier,
        "frame": frame,
        "commit": commit,
        "account": {
            "portfolio": POOL,
            "mode": "cross_one_way",
            "as_of": NOW,
            "version": 1,
            "journal_confirmed": True,
            "reconciled": True,
            "connector_ok": True,
            "exit_rejected": False,
            "kill": False,
            "incidents": 0,
            "orders": 0,
            "equity": "300",
            "daily_loss": "0",
            "rolling_drawdown": "0",
            "quantity": "0",
            "other_gross": "0",
            "pending_gross": "0",
            "pending_exit_quantity": "0",
            "symbol": "BTCUSDT",
        },
        "episode": str(uuid4()),
        "parent": str(uuid4()),
        "expected_version": 1,
        "received_ms": NOW + 10,
        "deadline_ms": NOW + 800,
    }, contract


def run(path, ctx, contract, intent=None, clock=lambda: MS):
    return paper_risk_receipt(
        path,
        intent=intent or Intent(str(uuid4()), "buy", "1", "100.4", False),
        context=ctx,
        approval={
            "proposal": contract,
            "signature": mac(
                KEYS["authority"],
                digest(contract) + ctx["frame"]["receipt"]["receipt_digest"],
            ),
        },
        keys=KEYS,
        clock=clock,
    )


def test_exact_replay_and_conflict(tmp_path):
    ctx, contract = sample()
    intent = Intent(str(uuid4()), "buy", "1", "100.4", False)
    path = tmp_path / "pool"
    envelope = run(path, ctx, contract, intent)
    assert envelope == run(path, ctx, contract, intent)
    doc = envelope["receipt"]
    assert verify_receipt(doc) and doc["result"]["status"] == "reserved", doc["result"]
    assert not any(doc["authority"].values())
    assert doc["result"]["metrics"]["initial_margin"] == "100.4"
    with pytest.raises(ValueError, match="conflict"):
        run(path, ctx, contract, replace(intent, quantity="2"))


@pytest.mark.parametrize(
    ("field", "value", "reason"),
    [
        ("equity", "10", "liquidation_buffer"),
        ("other_gross", "85", "gross_limit"),
        ("pending_gross", "72", "correlation_limit"),
        ("daily_loss", "12", "daily_stop"),
        ("rolling_drawdown", "21", "rolling_stop"),
        ("reconciled", False, "unreconciled_or_unavailable"),
        ("exit_rejected", True, "unreconciled_or_unavailable"),
        ("connector_ok", False, "unreconciled_or_unavailable"),
        ("kill", True, "kill_active"),
        ("as_of", NOW - 2000, "stale_account"),
    ],
)
def test_contagion_loss_chasing_and_outages(tmp_path, field, value, reason):
    ctx, contract = sample()
    ctx["account"][field] = value
    result = run(tmp_path / "pool", ctx, contract)["receipt"]["result"]
    assert result["status"] == "veto" and reason in result["reasons"]


def test_exam_divergence_and_renewal(tmp_path):
    ctx, contract = sample()
    path = tmp_path / "pool"
    original = deepcopy(ctx)
    ctx["exam"]["answers"]["reduce_only_flip"] = "allow"
    assert (
        "qualification_mismatch"
        in run(path, ctx, contract)["receipt"]["result"]["reasons"]
    )
    ctx = original
    frame = ctx["frame"]
    doc = frame["receipt"]
    for row in doc["result"]["rows"]:
        if row["listing_id"] == KEY:
            row["quote"]["view"]["lastPrice"] = "90"
    with pytest.raises(ValueError, match="untrusted_frame"):
        run(path, ctx, contract)
    doc.pop("receipt_digest")
    doc["result_digest"] = digest(doc["result"])
    doc["receipt_digest"] = digest(doc)
    frame["signature"] = mac(KEYS["feed"], doc["receipt_digest"])
    assert (
        "price_divergence" in run(path, ctx, contract)["receipt"]["result"]["reasons"]
    )


def test_shared_pool_serialization(tmp_path):
    args = [sample(), sample()]
    with ThreadPoolExecutor(2) as pool:
        results = list(
            pool.map(lambda a: run(tmp_path / "pool", *a)["receipt"]["result"], args)
        )
    assert sorted(r["status"] for r in results) == ["reserved", "veto"]
    assert any("gross_limit" in r["reasons"] for r in results)


def test_protection_cannot_reverse_or_duplicate(tmp_path):
    ctx, contract = sample()
    ctx["account"].update(quantity="1", kill=True, daily_loss="50")

    def exit_order(qty):
        return run(
            tmp_path / "pool",
            ctx,
            contract,
            Intent(str(uuid4()), "sell", qty, "100.4", True),
        )["receipt"]["result"]["status"]

    assert exit_order("1.1") == "veto"
    assert exit_order("0.6") == "reserved"
    assert exit_order("0.6") == "veto"


def test_missing_admission_tick_and_timeout(tmp_path):
    ctx, contract = sample()
    del ctx["dependencies"]["RISK-004"]
    intent = Intent(str(uuid4()), "buy", "1.01", "100.41", False)
    result = run(tmp_path / "pool", ctx, contract, intent)["receipt"]["result"]
    assert {
        "candidate_admission_missing",
        "quantity_increment_violation",
        "price_increment_violation",
    } <= set(result["reasons"])
    ctx, contract = sample()
    assert (
        "expired_during_check"
        in run(tmp_path / "pool", ctx, contract, clock=iter([MS, NOW + 801]).__next__)[
            "receipt"
        ]["result"]["reasons"]
    )


def test_stale_and_unsupported_qualification(tmp_path):
    ctx, contract = sample()
    path = tmp_path / "pool"
    assert (
        "stale_or_disconnected"
        in run(path, ctx, contract, clock=lambda: NOW + 1001)["receipt"]["result"][
            "reasons"
        ]
    )
    ctx["environment"]["listing"]["contractType"] = "InversePerpetual"
    assert (
        "unsupported_environment"
        in run(path, ctx, contract)["receipt"]["result"]["reasons"]
    )


def test_vps_failures_no_direct_network(tmp_path, monkeypatch):
    from bt.institutional import arm_a_transport as transport
    from unittest.mock import MagicMock
    import socket

    feed = transport.PublicFeed(tmp_path)

    def forbidden(*args, **kwargs):
        pytest.fail("direct fallback")

    monkeypatch.setattr(socket, "create_connection", forbidden)
    monkeypatch.setattr(socket, "getaddrinfo", forbidden)
    with pytest.raises(ValueError):
        feed._socket("other.host")
    child = MagicMock()
    child.__enter__.return_value.stdout.readline.return_value = b"wrong-host\n"
    monkeypatch.setattr(transport.subprocess, "Popen", lambda *a, **k: child)
    with pytest.raises(ConnectionError):
        with transport.vps1():
            pytest.fail("unverified host")
    http = MagicMock()
    http.return_value.getresponse.return_value.status = 403
    monkeypatch.setattr(transport.http.client, "HTTPSConnection", http)
    monkeypatch.setattr(feed, "_socket", lambda _: MagicMock())
    c = Coverage(lambda: NOW)
    c.inventory(feed, "linear")
    assert c.health["linear"] == "unavailable"
    assert http.return_value.auto_open is False
    assert http.call_count == 1


if __name__ == "__main__":
    import json
    import subprocess
    import tempfile
    from pathlib import Path

    with tempfile.TemporaryDirectory() as folder:
        ctx, contract = sample(
            subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
        )
        first = run(Path(folder) / "pool", ctx, contract)
        veto = run(Path(folder) / "pool", ctx, contract)
        print(
            json.dumps(
                {"contract": contract, "frame": ctx["frame"], "events": [first, veto]}
            )
        )
