"""Synthetic signed frames. No strategy history, exchange or model invocation."""

from copy import deepcopy
from decimal import Decimal
from uuid import uuid4

import pytest
from bt.institutional.arm_a_execution import PaperBook, candidate
from bt.institutional.arm_a_risk import decision_intent, mac, paper_risk_receipt
from bt.institutional.receipt import digest

from tests.test_arm_a_risk import KEY, KEYS, MS, NOW, sample

KEYSET = KEYS | {"execution": b"execution" * 6}
OK = {"connected": True, "quota_ok": True, "journal_ok": True}


def resign(envelope, key):
    doc = envelope["receipt"]
    doc.pop("receipt_digest")
    doc["result_digest"] = digest(doc["result"])
    doc["receipt_digest"] = digest(doc)
    envelope["signature"] = mac(key, doc["receipt_digest"])
    return envelope


def quote(ctx, ms, *, ask="100.8", bid="100.4", size="0.4"):
    frame = deepcopy(ctx["frame"])
    result = frame["receipt"]["result"]
    result["as_of"] = ms
    row = next(r for r in result["rows"] if r["listing_id"] == KEY)
    q = row["quote"]
    q.update(exchange_time=ms, source_time=ms, receive_time=ms, sequence=ms)
    q["view"].update(
        ask=ask,
        bid=bid,
        ask_size=size,
        bid_size=size,
        spread=str(Decimal(ask) - Decimal(bid)),
    )
    frame["receipt"]["dataset_digest"] = digest(result["rows"])
    return resign(frame, KEYS["feed"])


def fixture(
    path,
    *,
    protection="reduce_at_touch",
    veto=False,
    cohort=None,
    preflight=None,
    target=10100,
    timed=False,
    basket=False,
    expanded=False,
    continuous=False,
    allocation=None,
    pool=None,
    leverage=None,
):
    ctx, contract = sample()
    terms = contract["terms"]
    terms.update(model="codex", tools=["snapshot", "own_journal", "own_account"])
    keys = KEYSET.copy()
    if cohort:
        keys["experiment"] = b"experiment" * 5
        terms["paper_risk"]["max_orders"] = 1
        terms["experiment"] = dict(
            version="arm-a-experiment/v1",
            cohort=cohort,
            source_commit=ctx["commit"],
            latency_ms=50,
            impact_bps=1,
            protection=protection,
            policy=None,
            challenge=None,
        )
        if cohort == "architect":
            terms["experiment"]["policy"] = dict(
                architect_signature="a" * 128,
                reviewer_signature="b" * 128,
                allocation_bps=100,
                stressed_loss_bps=100,
            )
            if allocation:
                terms["experiment"]["policy"].update(
                    registry="d" * 64, allocation_bps=allocation, stressed_loss_bps=600
                )
            if pool:
                terms["experiment"]["policy"]["pool"] = pool | {
                    "sleeves": {
                        contract["agent_id"]: {"gross_cents": 7000, "loss_cents": 1500}
                    }
                }
        if cohort == "self_managed":
            contract["registration"]["slot"] = 5
            contract["interpretation"] = contract["interpretation"].replace(
                "3600 seconds", "86400 seconds"
            )
            terms.update(
                max_hold_seconds=86400,
                max_exposure_usdt_cents=30000,
                daily_drawdown_usdt_cents=30000,
                total_drawdown_usdt_cents=30000,
            )
            terms["paper_risk"].update(
                gross_cents=30000,
                net_cents=30000,
                cluster_cents=30000,
                loss_cents=30000,
            )
    if cohort == "hyro_one_step":
        from bt.institutional.arm_a_onestep import OBJECTIVE

        contract["registration"]["slot"] = 6
        terms.update(
            objective=OBJECTIVE,
            reporting_timezone="UTC",
            max_hold_seconds=86400,
            max_exposure_usdt_cents=30000,
            daily_drawdown_usdt_cents=1200,
            total_drawdown_usdt_cents=2400,
        )
        terms["paper_risk"].update(
            gross_cents=30000, net_cents=30000, cluster_cents=30000, loss_cents=1200
        )
        if not veto:
            terms["experiment"]["classifications"] = {
                "ETHUSDT": dict(
                    observed_ms=NOW,
                    market_cap_usd=200000000,
                    turnover_usd=6000000,
                    innovation_zone=False,
                    evidence="e" * 64,
                )
            }
    if basket:
        terms["bybit_linear_perpetual"].append("ETHUSDT")
        terms["experiment"].update(timing={"execution_ms": 900}, flat_scan_seconds=180)
        env = ctx["environment"]
        eth = env | {
            "listing": env["listing"] | {"symbol": "ETHUSDT", "baseCoin": "ETH"}
        }
        ctx["environment"] = {"members": {"BTCUSDT": env, "ETHUSDT": eth}}
        ctx["exam"] = {
            "BTCUSDT": ctx["exam"],
            "ETHUSDT": ctx["exam"] | {"environment": digest(eth)},
        }
        terms["paper_risk"].update(
            environment=digest(ctx["environment"]), exam=digest(ctx["exam"])
        )
        rows = ctx["frame"]["receipt"]["result"]["rows"]
        other = deepcopy(next(r for r in rows if r["listing_id"] == KEY))
        other.update(
            symbol="ETHUSDT",
            listing_id=ETH,
            instrument_id=ETH,
            revision=digest(eth["listing"]),
        )
        rows.append(other)
        if expanded:
            for i in range(12):
                symbol = f"XX{i}USDT"
                spec = deepcopy(eth)
                spec["listing"].update(symbol=symbol, baseCoin=f"XX{i}")
                ctx["environment"]["members"][symbol] = spec
                terms["bybit_linear_perpetual"].append(symbol)
                r = deepcopy(other)
                r.update(
                    symbol=symbol,
                    listing_id="bybit:linear:" + symbol,
                    revision=digest(spec["listing"]),
                )
                rows.append(r)
            terms["paper_risk"]["environment"] = digest(ctx["environment"])
        resign(ctx["frame"], KEYS["feed"])
        ctx["account"]["symbol"] = "ETHUSDT"
    if leverage:
        ctx["account"]["mode"] = "cross_hedge"
        terms["experiment"]["positions"] = {"mode": "hedge", "max_legs": 4}
        terms["paper_risk"].update(
            leverage=leverage,
            gross_cents=30000 * leverage,
            net_cents=30000 * leverage,
            cluster_cents=30000 * leverage,
        )
        terms["max_exposure_usdt_cents"] = 30000 * leverage
    if timed:
        terms["experiment"]["timing"] = {
            "execution_ms": 900,
            "max_drift_bps": 10,
            "horizon_seconds": 120,
            "reasoning_seconds": 60,
        }
    if continuous:
        from tests.arm_a_public_fixture import enroll

        enroll(ctx, contract, keys)
    policy = candidate(
        terms, ctx["commit"], latency_ms=50, impact_bps=1, protection=protection
    )
    nominated = digest(policy)
    terms["paper_risk"]["candidate"] = nominated
    dossier = ctx["portfolio"]
    dossier.pop("dossier_digest")
    dossier["candidate_digests"] = [nominated]
    dossier["dossier_digest"] = digest(dossier)
    doc = ctx["dependencies"]["RISK-004"]
    doc["result"].update(
        candidate_digest=nominated, port001_dossier_digest=dossier["dossier_digest"]
    )
    resign({"receipt": doc}, KEYS["risk"])
    if veto and cohort not in ("architect", "hyro_one_step"):
        ctx["account"]["kill"] = True
    binding = {k: ctx[k] for k in ("episode", "parent", "deadline_ms")}
    binding.update(intent_id=str(uuid4()), target_signed_cents=target, action="enter")
    if basket:
        binding["listing"] = ETH
    if leverage:
        binding["side"] = "long" if target > 0 else "short"
    if continuous:
        from tests.arm_a_public_fixture import renew

        ctx["exam"]["validation"] = renew(
            ctx["environment"], digest(contract), NOW, keys
        )
    frame = ctx["frame"]["receipt"]["receipt_digest"]
    grant = binding | {
        "proposal": contract,
        "frame": frame,
        "signature": mac(KEYS["authority"], digest(contract) + frame + digest(binding)),
    }
    if cohort:
        grant["admission"] = mac(
            keys["experiment"], "arm-a-experiment/v1:" + digest(contract)
        )
        del ctx["portfolio"], ctx["dependencies"]
        dossier = None
    intent = decision_intent(grant, ctx)

    def reopen():
        return PaperBook(
            path,
            contract,
            policy,
            dossier,
            ctx["environment"],
            keys,
            admission=grant.get("admission"),
        )

    book = reopen()
    if preflight is not None and cohort:
        preflight.update(book.preflight(ctx["frame"], ctx["exam"], NOW))
    envelope = paper_risk_receipt(
        path, intent=intent, context=ctx, approval=grant, keys=keys, clock=lambda: MS
    )
    assert envelope["receipt"]["result"]["status"] == (
        "veto" if veto else "reserved"
    ), envelope["receipt"]["result"]
    return book, reopen, ctx, intent, envelope, grant


def ack(book):
    for packet in list(book.pending()):
        event = packet["event"]["event_id"]
        book.acknowledge(event, mac(KEYSET["execution"], "vm2:" + event))


def test_restart_partial_exit_and_replay(tmp_path):
    book, reopen, ctx, intent, risk, grant = fixture(tmp_path / "pool")
    first = book.submit(intent, risk, MS)
    book = reopen()
    assert book.submit(intent, risk, MS + 1) == first
    early = quote(ctx, MS + 100)
    assert book.tick(MS + 100, early, **OK)["kind"] == "mark"
    with pytest.raises(ValueError, match="acknowledgement"):
        book.acknowledge(first["event_id"], "0" * 64)
    ack(book)
    assert book.tick(MS + 110, early, **OK) is None
    assert (
        book.tick(MS + 120, quote(ctx, MS + 120, ask="102"), **OK)["kind"] == "no_fill"
    )
    ack(book)
    frame = quote(ctx, MS + 150)
    partial = book.tick(MS + 150, frame, **OK)
    assert partial["kind"] == "partial" and partial["fill_price"] == "100.9"
    assert book.tick(MS + 150, frame, **OK) == partial
    assert book.tick(MS + 151, frame, **OK) is None
    ack(book)
    full = book.tick(MS + 220, quote(ctx, MS + 220, size="1"), **OK)
    assert full["kind"] == "filled" and Decimal(full["quantity"]) == 1
    with pytest.raises(ValueError, match="unconfirmed"):
        book.reconcile()
    ack(book)
    assert book.reconcile() == full
    halt = book.tick(book.end, None, **OK)
    assert (
        halt["halt"] == "expiry"
        and halt["protecting"]
        and Decimal(halt["quantity"]) == 1
    )
    assert book.tick(book.end + 1, None, **OK) is None
    closed = book.tick(
        book.end + 100,
        quote(ctx, book.end + 100, size="1"),
        **(OK | {"journal_ok": False}),
    )
    assert closed["kind"] == "closed" and not Decimal(closed["quantity"])
    assert (
        Decimal(closed["fees"]) > 0
        and Decimal(closed["funding"]) > 0
        and Decimal(closed["net"]) < 0
    )
    ack(book)
    assert reopen().reconcile() == closed
    assert book.seal(
        tmp_path / "shadow.jsonl", ctx["frame"]["receipt"]["dataset_digest"]
    )["sealed"]


@pytest.mark.parametrize(
    "flag,reason",
    [
        ("connected", "disconnect"),
        ("journal_ok", "journal"),
        ("quota_ok", "quota"),
        ("manual_stop", "manual_stop"),
    ],
)
def test_independent_guard(tmp_path, flag, reason):
    book, _, ctx, intent, risk, _ = fixture(tmp_path / "pool")
    book.submit(intent, risk, MS)
    ack(book)
    stopped = book.tick(
        MS + 100, quote(ctx, MS + 100), **(OK | {flag: flag == "manual_stop"})
    )
    assert stopped["halt"] == reason and not Decimal(stopped["remaining"])
    assert book.tick(MS + 200, quote(ctx, MS + 200), **OK) is None


def test_veto_and_tampering(tmp_path):
    path = tmp_path / "pool"
    book, _, ctx, intent, risk, grant = fixture(path, veto=True)
    with pytest.raises(ValueError):
        paper_risk_receipt(
            path,
            intent=intent,
            context=ctx,
            approval=grant | {"target_signed_cents": 1},
            keys=KEYS,
            clock=lambda: MS,
        )
    with pytest.raises(ValueError):
        book.submit(intent, risk | {"signature": "0" * 64}, MS)
    assert book.submit(intent, risk, MS)["kind"] == "veto"
    ack(book)
    assert book.reconcile()["quantity"] == "0"
    early = quote(ctx, MS + 100)
    assert book.tick(MS + 100, early, **OK) is None


def test_stale_and_unfilled(tmp_path):
    book, _, ctx, intent, risk, _ = fixture(tmp_path / "pool")
    book.submit(intent, risk, MS)
    ack(book)
    stale = book.tick(MS + 100, quote(ctx, MS + 101), **OK)
    assert stale["halt"] == "stale"
    other, _, ctx, intent, risk, _ = fixture(tmp_path / "next")
    other.submit(intent, risk, MS)
    ack(other)
    assert other.tick(NOW + 800, quote(ctx, NOW + 800), **OK)["kind"] == "expired"


def test_loss_protection_and_missing_admission(tmp_path):
    book, _, ctx, intent, risk, grant = fixture(tmp_path / "loss")
    book.submit(intent, risk, MS)
    ack(book)
    book.tick(MS + 100, quote(ctx, MS + 100, size="2"), **OK)
    ack(book)
    stopped = book.tick(MS + 200, quote(ctx, MS + 200, bid="60", ask="61"), **OK)
    assert stopped["halt"] == "loss" and stopped["protecting"]
    with pytest.raises(ValueError, match="experimental admission"):
        PaperBook(
            tmp_path / "other",
            grant["proposal"],
            book.policy | {"impact_bps": 2},
            ctx["portfolio"],
            ctx["environment"],
            KEYSET,
        )


if __name__ == "__main__":
    import json
    import os
    import tempfile
    from pathlib import Path

    with tempfile.TemporaryDirectory() as directory:
        if os.getenv("TEST_CERT"):
            from bt.institutional.arm_a_competency import capture
            from tests.arm_a_public_fixture import Public

            book, _, ctx, _, _, grant = fixture(
                Path(directory) / "cert", cohort="generalist", continuous=True
            )
            env = ctx["environment"]
            print(
                json.dumps(
                    {
                        "frame": ctx["frame"],
                        "contract": grant["proposal"],
                        "environment": env,
                        "competency": ctx["exam"]["competency"],
                        "snapshot": capture(
                            Public(env, NOW), ["BTCUSDT"], lambda: NOW, KEYS["feed"]
                        ),
                    }
                )
            )
            raise SystemExit
        preflight = {}
        book, _, ctx, intent, risk, grant = fixture(
            Path(directory) / "book",
            cohort=os.getenv("TEST_COHORT"),
            preflight=preflight,
        )
        packets = []
        frames = []

        def capture():
            packets.extend(book.pending())
            ack(book)

        book.submit(intent, risk, MS)
        capture()
        for offset in (100, 200, 300, 400):
            frame = quote(ctx, MS + offset, size="0.4" if offset == 100 else "2")
            frames.append(frame)
            book.tick(MS + offset, frame, manual_stop=offset == 300, **OK)
            capture()
        assert book.reconcile()["kind"] == "closed"
        print(
            json.dumps(
                {
                    "frame": ctx["frame"],
                    "contract": grant["proposal"],
                    "grant": grant,
                    "risk": risk,
                    "preflight": preflight,
                    "packets": packets,
                    "frames": frames,
                }
            )
        )


def test_watchdog_process_without_model(tmp_path):
    import json

    from scripts.arm_a_execution import monitor

    book, _, ctx, intent, risk, _ = fixture(tmp_path / "pool")
    book.submit(intent, risk, MS)
    ack(book)
    (tmp_path / "frame.json").write_text(json.dumps(quote(ctx, MS + 100)))
    assert monitor(book, tmp_path, MS + 100)["halt"] == "disconnect"


def test_reconcile_required_for_next_check(tmp_path):
    path = tmp_path / "pool"
    book, _, ctx, intent, risk, grant = fixture(path)
    book.submit(intent, risk, MS)
    ack(book)
    book.tick(MS + 100, quote(ctx, MS + 100, size="2"), **OK)
    ack(book)
    binding = {
        k: grant[k]
        for k in ("episode", "deadline_ms", "parent", "target_signed_cents", "action")
    }
    binding["intent_id"] = str(uuid4())
    approval = (
        grant
        | binding
        | {
            "signature": mac(
                KEYS["authority"], book.mandate + grant["frame"] + digest(binding)
            )
        }
    )

    def check():
        return paper_risk_receipt(
            path,
            intent=decision_intent(approval, ctx),
            context=ctx,
            approval=approval,
            keys=KEYS,
            clock=lambda: MS + 150,
        )

    with pytest.raises(ValueError, match="unreconciled_book"):
        check()
    state = book.reconcile()
    with pytest.raises(ValueError, match="unreconciled_book"):
        check()
    ctx["account"].update(version=state["sequence"] + 1, as_of=MS + 101)
    with pytest.raises(ValueError, match="account_mismatch"):
        check()


def test_changed_instrument_rules_freeze_pending_entry(tmp_path):
    book, _, ctx, intent, risk, _ = fixture(tmp_path / "pool")
    book.submit(intent, risk, MS)
    ack(book)
    frame = quote(ctx, MS + 100)
    rows = frame["receipt"]["result"]["rows"]
    next(row for row in rows if row["listing_id"] == KEY)["revision"] = "9" * 64
    frame["receipt"]["dataset_digest"] = digest(rows)
    event = book.tick(MS + 100, resign(frame, KEYS["feed"]), **OK)
    assert event["kind"] == "halt" and not Decimal(event["quantity"])


def test_qualification_transport_only_allows_public_risk_rules(tmp_path, monkeypatch):
    from bt.institutional.arm_a_transport import PublicFeed

    feed = PublicFeed(tmp_path)

    def no_socket(host):
        assert host == "api.bybit.com"
        raise ConnectionError("offline")

    monkeypatch.setattr(feed, "_socket", no_socket)
    with pytest.raises(ConnectionError, match="offline"):
        feed.get("/v5/market/risk-limit", {"category": "linear", "symbol": "BTCUSDT"})
    with pytest.raises(ValueError, match="Public market"):
        feed.get("/v5/order/create", {})


@pytest.mark.parametrize("cohort", ["generalist", "self_managed", "architect"])
def test_experimental_path(tmp_path, cohort):
    path = tmp_path / "pool"
    book, reopen, ctx, intent, envelope, grant = fixture(
        path, cohort=cohort, veto=cohort == "architect"
    )
    result = envelope["receipt"]["result"]
    assert result["experiment"] == book.mandate and result["order_rights"] is False
    assert "dependencies" not in ctx and "portfolio" not in ctx
    if cohort == "architect":
        assert {"gross_limit", "architect_loss_limit"} <= set(result["reasons"])
    else:
        book.submit(intent, envelope, MS)
        ack(book)
        assert (
            book.tick(MS + 100, quote(ctx, MS + 100, size="2"), **OK)["kind"]
            == "filled"
        )
        crash = quote(ctx, MS + 200, bid="50", ask="51")
        event = book.tick(MS + 200, crash, **OK)
        assert event["halt"] == (None if cohort == "self_managed" else "loss")
        if cohort == "self_managed":
            assert book.tick(MS + 300, None, **OK)["halt"] == "stale"
    grant["admission"] = "0" * 64
    with pytest.raises(ValueError, match="invalid_experiment"):
        reopen()
    with pytest.raises(ValueError, match="invalid_experiment"):
        paper_risk_receipt(
            path,
            intent=intent,
            context=ctx,
            approval=grant,
            keys=book.keys,
            clock=lambda: MS,
        )


def test_experimental_kill_and_isolation(tmp_path):
    path = tmp_path / "pool"
    book, _, ctx, intent, envelope, grant = fixture(
        path, cohort="generalist", veto=True
    )
    assert "kill_active" in envelope["receipt"]["result"]["reasons"]
    with pytest.raises(ValueError, match="mixed_admission"):
        paper_risk_receipt(
            path,
            intent=intent,
            context=ctx | {"dependencies": {}},
            approval=grant,
            keys=book.keys,
            clock=lambda: MS,
        )


def test_control_liquidation_latches_with_deficit(tmp_path):
    book, reopen, ctx, intent, risk, _ = fixture(
        tmp_path / "book", cohort="self_managed", target=-10000
    )
    book.submit(intent, risk, MS)
    ack(book)
    entry = book.tick(MS + 100, quote(ctx, MS + 100, size="2"), **OK)
    assert Decimal(entry["quantity"]) == -1
    ack(book)

    def gap(offset):
        frame = quote(ctx, MS + offset, bid="499", ask="500", size="2")
        row = next(
            row
            for row in frame["receipt"]["result"]["rows"]
            if row["listing_id"] == KEY
        )
        row["quote"]["view"].update(markPrice="500", indexPrice="500", lastPrice="500")
        frame["receipt"]["dataset_digest"] = digest(frame["receipt"]["result"]["rows"])
        return resign(frame, KEYS["feed"])

    halted = book.tick(MS + 200, gap(200), **OK)
    assert halted["halt"] == "liquidation" and halted["protecting"]
    closed = reopen().tick(MS + 300, gap(300), **OK)
    assert closed["kind"] == "closed" and Decimal(closed["net"]) < -300
    ack(book)
    assert book.reconcile()["halt"] == "liquidation"
    import json
    import sqlite3
    from contextlib import closing

    from bt.institutional.arm_a_comparison import account

    with closing(sqlite3.connect(book.path)) as db:
        events = [
            json.loads(r[0])
            for r in db.execute("SELECT payload FROM paper_events ORDER BY seq")
        ]
    data = {
        "events": events,
        "corrections": [],
        "as_of": MS + 400,
        "plan": {"age_ms": 1000, "equity_cents": 30000},
    }
    summary = account(data)["risk"]
    assert summary["insolvent"] and summary["liquidations"] == 1
    assert (
        summary["near_liquidation_ms"] == 100 and summary["observed_position_ms"] == 200
    )
    assert (
        Decimal(summary["return_pct"]) < -100
        and Decimal(summary["tail_5pct_usdt"]) < -300
    )
    with pytest.raises(ValueError, match="unreconciled book"):
        book.preflight(gap(400), ctx["exam"], MS + 400)


def test_exam_must_match_before_decision(tmp_path):
    proof = {}
    book, _, ctx, _, _, _ = fixture(
        tmp_path / "book", cohort="generalist", preflight=proof
    )
    assert proof["equity_cents"] == 30000
    with pytest.raises(ValueError, match="qualification_mismatch"):
        book.preflight(ctx["frame"], ctx["exam"] | {"agent_id": str(uuid4())}, MS)
    with pytest.raises(ValueError, match="pending risk"):
        book.preflight(ctx["frame"], ctx["exam"], MS)


ETH = "bybit:linear:ETHUSDT"


@pytest.mark.parametrize("cohort", ["generalist", "self_managed"])
def test_basket_shared_book_and_binding(tmp_path, cohort):
    path = tmp_path / "basket"
    proof = {}
    book, reopen, ctx, intent, risk, grant = fixture(
        path, cohort=cohort, basket=True, preflight=proof
    )
    assert set(proof["rules"]) == {KEY, ETH}
    assert proof["rules"][ETH]["maintenance_ppm"] > 0
    assert risk["receipt"]["result"]["listing_id"] == ETH
    with pytest.raises(ValueError, match="qualification_mismatch"):
        book.preflight(ctx["frame"], {"BTCUSDT": ctx["exam"]["BTCUSDT"]}, NOW)
    with pytest.raises(ValueError, match="decision_mismatch"):
        paper_risk_receipt(
            path,
            intent=intent,
            context=ctx,
            approval=grant | {"listing": KEY},
            keys=book.keys,
            clock=lambda: MS,
        )
    assert book.submit(intent, risk, MS)["listing"] == ETH
    ack(book)
    book = reopen()
    frame = quote(ctx, MS + 100, ask="115")
    other = next(
        row for row in frame["receipt"]["result"]["rows"] if row["listing_id"] == ETH
    )
    other["quote"].update(
        exchange_time=MS + 100, receive_time=MS + 100, source_time=MS + 100
    )
    other["quote"]["view"].update(ask="100.8", ask_size="3")
    resign(frame, KEYS["feed"])
    result = book.tick(MS + 100, frame, **OK)
    assert result["kind"] == "filled" and result["listing"] == ETH
    ack(book)
    book.reconcile()
    assert set(book.preflight(frame, ctx["exam"], MS + 110)["positions"]) == {ETH}
    other["quote"].update(exchange_time=MS + 200, receive_time=MS + 200)
    frame["receipt"]["result"]["as_of"] = MS + 200
    resign(frame, KEYS["feed"])
    assert book.tick(MS + 200, frame, manual_stop=True, **OK)["listing"] == ETH


def test_signed_control_still_requires_isolation(tmp_path):
    from bt.institutional.arm_a_risk import experimental_admission

    _, _, ctx, _, _, grant = fixture(tmp_path / "control", cohort="self_managed")
    keys = KEYSET | {"experiment": b"experiment" * 5}
    for section, field, value in [
        ("registration", "slot", 4),
        ("terms", "max_hold_seconds", 3600),
        ("paper_risk", "leverage", 2),
        ("paper_risk", "loss_cents", 500),
        ("experiment", "challenge", {"sample_bps": 50}),
    ]:
        contract = deepcopy(grant["proposal"])
        scope = contract[section] if section in contract else contract["terms"][section]
        scope[field] = value
        token = mac(keys["experiment"], "arm-a-experiment/v1:" + digest(contract))
        with pytest.raises(ValueError, match="invalid_experiment"):
            experimental_admission(contract, token, keys, ctx["commit"])


@pytest.mark.parametrize("first", ["self_managed", "generalist"])
def test_control_cannot_share_a_book(tmp_path, first):
    path = tmp_path / "shared"
    _, reopen, *_ = fixture(path, cohort=first)
    book, _, _, _, _, grant = fixture(
        tmp_path / "other",
        cohort="generalist" if first == "self_managed" else "self_managed",
    )
    contract = deepcopy(grant["proposal"])
    contract["terms"]["paper_risk"]["portfolio"] = str(uuid4())
    token = mac(book.keys["experiment"], "arm-a-experiment/v1:" + digest(contract))
    with pytest.raises(ValueError, match="private book"):
        PaperBook(
            path, contract, book.policy, None, book.env, book.keys, admission=token
        )
    reopen()


def test_large_paper_attests_only_healthy_rows(tmp_path):
    book, _, ctx, _, _, grant = fixture(
        tmp_path / "expanded",
        basket=True,
        expanded=True,
        continuous=True,
        cohort="generalist",
    )
    book = PaperBook(
        tmp_path / "flat",
        grant["proposal"],
        book.policy,
        None,
        book.env,
        book.keys,
        admission=grant["admission"],
    )
    frame = deepcopy(ctx["frame"])
    rows = frame["receipt"]["result"]["rows"]
    rows[-1]["state"] = "stale"
    rows[-2]["quote"]["view"]["ask_size"] = "0.00001"
    rows[-3]["quote"]["view"]["indexPrice"] = "1"
    rows[-4]["revision"] = "0" * 64
    resign(frame, KEYS["feed"])
    proof = book.preflight(frame, ctx["exam"], NOW)
    assert len(proof["eligible_listings"]) == 10
    assert all(r["listing_id"] not in proof["eligible_listings"] for r in rows[-4:])
    assert (
        len(book.preflight(ctx["frame"], ctx["exam"], NOW)["eligible_listings"]) == 14
    )
    rows[-5]["state"] = "stale"
    resign(frame, KEYS["feed"])
    with pytest.raises(ValueError, match="insufficient fresh coverage"):
        book.preflight(frame, ctx["exam"], NOW)


@pytest.mark.parametrize("cohort", ["generalist", "self_managed"])
def test_partial_fill_restart_keeps_original_tolerance(tmp_path, cohort):
    book, reopen, ctx, intent, risk, _ = fixture(
        tmp_path / "paper", timed=True, cohort=cohort
    )
    with pytest.raises(ValueError, match="missing observation"):
        book.submit(intent, risk, MS)
    first = book.submit(intent, risk, MS, observation=ctx["frame"])
    assert book.submit(intent, risk, MS, observation=ctx["frame"]) == first
    ack(book)
    partial = book.tick(MS + 100, quote(ctx, MS + 100, ask="100.9", bid="100"), **OK)
    assert partial["kind"] == "partial"
    ack(book)
    book = reopen()
    denied = book.tick(MS + 200, quote(ctx, MS + 200, ask="100.8", bid="100"), **OK)
    assert denied["kind"] == "veto" and denied["gate"] == "drift"
    assert denied["quantity"] == partial["quantity"] and denied["remaining"] == "0"
    ack(book)
    stopped = book.tick(MS + 300, quote(ctx, MS + 300), manual_stop=True, **OK)
    assert stopped["protecting"] and "gate" not in stopped
    ack(book)
    exited = book.tick(MS + 400, quote(ctx, MS + 400), **OK)
    assert exited["kind"] == "closed"
    ack(book)
    assert not Decimal(book.reconcile(shutdown=True)["quantity"])


@pytest.mark.parametrize("veto", [True, False])
def test_one_step_independent_gate(tmp_path, veto):
    book, reopen, ctx, intent, envelope, grant = fixture(
        tmp_path / "book",
        cohort="hyro_one_step",
        veto=veto,
        timed=True,
        continuous=True,
        basket=True,
    )
    if veto:
        assert "one_step_unverified_cap" in envelope["receipt"]["result"]["reasons"]
    event = book.submit(intent, envelope, MS, observation=ctx["frame"])
    assert event["one_step"]["absolute"] == "276.00"
    assert event["one_step"]["breaches"] == []
    assert list(reopen().pending())[0]["event"] == event

    if not veto:
        ack(book)

        def tick(offset, stop=False):
            stamp = MS + offset
            frame = quote(ctx, stamp)
            row = next(
                row
                for row in frame["receipt"]["result"]["rows"]
                if row["listing_id"] == ETH
            )
            row["quote"].update(
                exchange_time=stamp,
                source_time=stamp,
                receive_time=stamp,
                sequence=stamp,
            )
            row["quote"]["view"].update(
                ask="100.9", bid="100", ask_size="3", bid_size="3"
            )
            resign(frame, KEYS["feed"])
            result = book.tick(
                stamp, frame, manual_stop=stop, qualification=ctx["exam"], **OK
            )
            ack(book)
            return result

        first = tick(100)
        assert first["kind"] == "filled", (first.get("gate"), first.get("halt"))
        assert tick(200, True)["protecting"]
        closed = tick(300)
        assert closed["kind"] == "closed"
        assert closed["one_step"]["last_net"] == closed["net"]


def portfolio_frame(ctx, at, short=False):
    f = quote(ctx, at, ask="100.9", bid="100", size="10")
    for row in f["receipt"]["result"]["rows"]:
        if row["listing_id"] in (KEY, ETH):
            q = row["quote"]
            q.update(exchange_time=at, source_time=at, receive_time=at, sequence=at)
            q["view"].update(
                ask="100.9",
                bid="100.1" if short else "100",
                ask_size="10",
                bid_size="10",
            )
    return resign(f, KEYS["feed"])


def test_portfolio_hedge_and_protection(tmp_path):
    book, reopen, ctx, intent, risk, grant = fixture(
        tmp_path / "book",
        cohort="self_managed",
        continuous=True,
        basket=True,
        timed=True,
        leverage=3,
    )
    assert risk["receipt"]["result"]["leverage"] == 3
    book.submit(intent, risk, MS, observation=ctx["frame"])
    ack(book)

    def frame(at, short=False):
        return portfolio_frame(ctx, at, short)

    def tick(offset, stop=False, short=False):
        at = MS + offset
        e = book.tick(
            at, frame(at, short), manual_stop=stop, qualification=ctx["exam"], **OK
        )
        ack(book)
        return e

    first = tick(100)
    assert first["kind"] == "filled", first
    book = reopen()

    def enter(name, offset):
        at = MS + offset
        state = book.reconcile()
        obs = frame(at)
        proof = book.preflight(obs, ctx["exam"], at)
        account = ctx["account"] | dict(
            symbol=name.split(":")[-1],
            equity=str(Decimal(proof["equity_cents"]) / 100),
            as_of=at,
            version=state["sequence"] + 1,
            quantity="0",
        )
        binding = dict(
            listing=name,
            side="short",
            episode=str(uuid4()),
            parent=str(uuid4()),
            intent_id=str(uuid4()),
            target_signed_cents=-12000,
            action="enter",
            deadline_ms=at + 750,
        )
        context = (
            ctx
            | dict(
                frame=obs,
                account=account,
                expected_version=account["version"],
                received_ms=at,
            )
            | {k: binding[k] for k in ("episode", "parent", "deadline_ms")}
        )
        ref = obs["receipt"]["receipt_digest"]
        approval = (
            grant
            | binding
            | dict(
                frame=ref,
                signature=mac(KEYS["authority"], book.mandate + ref + digest(binding)),
            )
        )
        order = decision_intent(approval, context)
        envelope = paper_risk_receipt(
            book.path,
            intent=order,
            context=context,
            approval=approval,
            keys=book.keys,
            clock=lambda: at,
        )
        assert envelope["receipt"]["result"]["status"] == "reserved", envelope[
            "receipt"
        ]["result"]
        book.submit(order, envelope, at, observation=obs)
        ack(book)
        e = tick(offset + 100, short=True)
        assert e["kind"] == "filled", e.get("gate")
        return e

    enter(KEY, 200)
    third = enter(ETH, 400)
    assert len(third["book"]["legs"]) == 3
    assert Decimal(third["book"]["gross"]) > 300
    assert Decimal(third["book"]["initial"]) < 150
    assert Decimal(third["book"]["net_exposure"]) < 0
    assert tick(600, True)["protecting"]
    for offset in (700, 800):
        obs = frame(MS + offset)
        for row in obs["receipt"]["result"]["rows"]:
            if row["listing_id"] == ETH:
                row["state"] = "stale"
        result = book.tick(
            MS + offset,
            resign(obs, KEYS["feed"]),
            manual_stop=True,
            qualification=ctx["exam"],
            **OK,
        )
        ack(book)
        assert result["listing"] == KEY
        assert result["kind"] == ("halt" if offset == 700 else "closed")
    for offset in (900, 1100):
        assert tick(offset, True)["protecting"]
        closed = tick(offset + 100, True)
        assert closed["kind"] == "closed"
    assert not reopen().reconcile(shutdown=True)["book"]["legs"]

    import json, sqlite3, os
    from bt.institutional.arm_a_reflection import ledger

    with sqlite3.connect(book.path) as db:
        events = [
            json.loads(row[0])
            for row in db.execute("SELECT payload FROM paper_events ORDER BY seq")
        ]
    job = dict(events=events, corrections=[])
    path = ledger(job)
    assert len(path) == len(events)
    paths = [ledger(job | dict(portfolio_leg=k)) for k in third["book"]["legs"]]
    assert all(series[-1]["kind"] == "closed" for series in paths)
    for field in ("gross", "fees", "funding"):
        assert sum(Decimal(series[-1][field]) for series in paths) == Decimal(
            path[-1][field]
        )
    if output := os.environ.get("ARM_A_PORTFOLIO_REPLAY"):
        from pathlib import Path

        Path(output).write_text(
            json.dumps(dict(events=events, terms=book.terms, cash=str(book.endowment)))
        )


@pytest.mark.parametrize("cohort", ["generalist", "hyro_one_step"])
def test_portfolio_mandate_overlay(tmp_path, cohort):
    book, _, ctx, intent, risk, _ = fixture(
        tmp_path / "book",
        cohort=cohort,
        continuous=True,
        basket=True,
        timed=True,
        leverage=2,
    )
    result = risk["receipt"]["result"]
    assert result["status"] == "reserved", result
    book.submit(intent, risk, MS, observation=ctx["frame"])
    ack(book)
    event = book.tick(
        MS + 100, portfolio_frame(ctx, MS + 100), qualification=ctx["exam"], **OK
    )
    assert event["kind"] in ("filled", "partial"), event.get("gate")
    assert event["book"]["leverage"] == 2
    assert bool(event.get("one_step")) == (cohort == "hyro_one_step")


@pytest.mark.parametrize("halted", [False, True])
def test_renew_control_account(tmp_path, halted):
    from datetime import datetime, timedelta

    path = tmp_path / "account"
    book, reopen, ctx, intent, risk, grant = fixture(path, cohort="self_managed")
    book.submit(intent, risk, MS)
    ack(book)
    if halted:
        assert (
            book.tick(MS + 200, quote(ctx, MS + 200), manual_stop=True, **OK)["kind"]
            == "halt"
        )
    else:
        assert book.tick(NOW + 800, quote(ctx, NOW + 800), **OK)["kind"] == "expired"
    ack(book)
    new = deepcopy(grant["proposal"])
    new["previous"] = book.mandate
    terms = new["terms"]
    terms["start"] = terms["end"]
    terms["end"] = (
        datetime.fromisoformat(terms["start"]) + timedelta(days=1)
    ).isoformat()

    def renew():
        return PaperBook(
            path,
            new,
            book.policy,
            None,
            book.env,
            book.keys,
            admission=mac(
                book.keys["experiment"], "arm-a-experiment/v1:" + digest(new)
            ),
        )

    state = book.reconcile(shutdown=True)
    new["continuation"] = dict(
        parent=book.mandate,
        event=state["event_id"],
        sequence=state["sequence"],
        account=digest([book.agent, new["registration"], book.portfolio]),
    )
    new["registration"]["virtual_usdt_cents"] += 1
    with pytest.raises(ValueError):
        renew()
    new["registration"]["virtual_usdt_cents"] -= 1
    new["continuation"]["sequence"] += 1
    with pytest.raises(ValueError):
        renew()
    new["continuation"]["sequence"] -= 1
    if halted:
        with pytest.raises(ValueError, match="unsettled account"):
            renew()
        return
    assert renew().reconcile() == state
    assert renew().reconcile() == state
    with pytest.raises(ValueError, match="superseded"):
        book.reconcile()
    with pytest.raises(ValueError):
        reopen()
