"""Synthetic signed frames. No strategy history, exchange or model invocation."""

from copy import deepcopy
from uuid import uuid4
from decimal import Decimal

import pytest

from bt.institutional.arm_a_execution import PaperBook, candidate
from bt.institutional.arm_a_risk import decision_intent, paper_risk_receipt, mac
from bt.institutional.receipt import digest
from tests.test_arm_a_risk import sample, KEYS, NOW, MS, KEY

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


def fixture(path, *, protection="reduce_at_touch", veto=False):
    ctx, contract = sample()
    terms = contract["terms"]
    terms.update(model="codex", tools=["snapshot", "own_journal", "own_account"])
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
    if veto:
        ctx["account"]["kill"] = True
    binding = {k: ctx[k] for k in ("episode", "parent", "deadline_ms")}
    binding.update(intent_id=str(uuid4()), target_signed_cents=10100, action="enter")
    frame = ctx["frame"]["receipt"]["receipt_digest"]
    grant = binding | {
        "proposal": contract,
        "frame": frame,
        "signature": mac(KEYS["authority"], digest(contract) + frame + digest(binding)),
    }
    intent = decision_intent(binding, ctx)

    def reopen():
        return PaperBook(path, contract, policy, dossier, ctx["environment"], KEYSET)

    book = reopen()
    envelope = paper_risk_receipt(
        path, intent=intent, context=ctx, approval=grant, keys=KEYS, clock=lambda: MS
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
    import tempfile
    from pathlib import Path

    with tempfile.TemporaryDirectory() as directory:
        book, _, ctx, intent, risk, grant = fixture(Path(directory) / "book")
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
                    "packets": packets,
                    "frames": frames,
                }
            )
        )


def test_watchdog_process_without_model(tmp_path):
    from scripts.arm_a_execution import monitor
    import json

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
