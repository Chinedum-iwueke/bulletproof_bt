"""Renewable matching specifications are independent from model competency."""

from copy import deepcopy

import pytest

from bt.institutional import arm_a_competency as competency
from bt.institutional.arm_a_risk import paper_risk_receipt
from tests.arm_a_public_fixture import Public, renew
from tests.test_arm_a_execution import MS, NOW, OK, ack, fixture, quote


@pytest.mark.parametrize("basket", [True, False])
def test_same_model_after_static_expiration(tmp_path, basket):
    proof = {}
    book, reopen, ctx, _intent, risk, _ = fixture(
        tmp_path / "book",
        cohort="self_managed",
        basket=basket,
        continuous=True,
        preflight=proof,
    )
    assert proof["spec_validation"] and proof["qualified_until"] == NOW + 1001
    assert risk["receipt"]["result"]["status"] == "reserved"
    assert risk["receipt"]["result"]["spec_validation"] == proof["spec_validation"]
    packet = ctx["exam"]
    later = NOW + 2 * 86400000
    with pytest.raises(ValueError, match="expired"):
        book.validation_expiry(packet, later)
    packet["validation"] = renew(book.env, book.mandate, later, book.keys)
    assert reopen().validation_expiry(packet, later) == later + competency.VALID_MS


@pytest.mark.parametrize(
    "change",
    ["model", "agent", "revision", "signature", "answer", "mandate", "expired"],
)
def test_reject_changed_evidence(tmp_path, change):
    book, _, ctx, _, _, _ = fixture(
        tmp_path / "book", cohort="generalist", continuous=True
    )
    packet = deepcopy(ctx["exam"])
    at = NOW
    if change == "model":
        book.terms["model_version"] = "other"
    if change == "agent":
        book.agent = "foreign"
    if change == "revision":
        book.exp["competency_revision"] = "b" * 64
    if change == "signature":
        packet["validation"]["signature"] = "0" * 64
    if change == "mandate":
        book.mandate = "b" * 64
    if change == "expired":
        at += competency.VALID_MS
    if change == "answer":
        packet["competency"]["body"]["answers"]["stop"] = "no"
    with pytest.raises(ValueError):
        book.validation_expiry(packet, at)


def test_changed_tier_incomplete_or_stale_source(tmp_path):
    book, *_ = fixture(tmp_path / "book", cohort="generalist", continuous=True)
    for field, value in [("margin", "0.06"), ("cursor", "next"), ("at", NOW - 16000)]:
        public = Public(book.env, NOW)
        setattr(public, field, value)
        with pytest.raises(ValueError):
            competency.refresh(
                public,
                book.env,
                book.symbols,
                book.mandate,
                lambda: NOW,
                book.keys["feed"],
            )


def test_watchdog_blocks_pending_increase_after_validation_loss(tmp_path):
    book, _, ctx, intent, risk, _ = fixture(
        tmp_path / "book", cohort="self_managed", continuous=True
    )
    book.submit(intent, risk, MS)
    ack(book)
    partial = book.tick(MS + 100, quote(ctx, MS + 100), qualification=ctx["exam"], **OK)
    assert partial["kind"] == "partial"
    ack(book)
    halt = book.tick(MS + 200, quote(ctx, MS + 200), qualification=None, **OK)
    assert (
        halt["halt"] == "rules_expired"
        and halt["quantity"] == partial["quantity"]
        and halt["protecting"]
    )
    ack(book)
    close = book.tick(MS + 300, quote(ctx, MS + 300), qualification=None, **OK)
    assert close["kind"] == "closed"


def test_order_rechecks_even_after_valid_preflight(tmp_path, monkeypatch):
    import tests.test_arm_a_execution as runner

    proof = {}

    def intercept(path, **kw):
        kw["context"]["account"]["kill"] = False
        kw["context"]["exam"]["validation"]["signature"] = "0" * 64
        return paper_risk_receipt(path, **kw)

    monkeypatch.setattr(runner, "paper_risk_receipt", intercept)
    *_, risk, _ = fixture(
        tmp_path / "book",
        cohort="self_managed",
        preflight=proof,
        continuous=True,
        veto=True,
    )
    assert proof["spec_validation"]
    assert "qualification_mismatch" in str(risk["receipt"]["result"])


def test_shared_capture_cannot_be_retimestamped_or_reused_after_expiry(tmp_path):
    book, *_ = fixture(
        tmp_path / "book", cohort="generalist", continuous=True, basket=True
    )
    key = book.keys["feed"]
    packet = competency.capture(Public(book.env, NOW), book.symbols, lambda: NOW, key)

    def replay(at):
        return competency.validate_snapshot(
            packet, book.env, book.symbols, book.mandate, lambda: at, key
        )

    assert replay(NOW + 60000)["body"]["expires_ms"] == NOW + competency.VALID_MS
    with pytest.raises(ValueError, match="expired"):
        replay(NOW + competency.VALID_MS)
    packet["body"]["started"] += 1
    with pytest.raises(ValueError, match="mismatch"):
        replay(NOW + 60000)


def test_bulk_catalog_revokes_bad_symbol_without_expanding_scope(tmp_path):
    book, *_ = fixture(
        tmp_path / "catalog", cohort="generalist", continuous=True, basket=True
    )
    key = book.keys["feed"]
    names = ["T%dUSDT" % i for i in range(101)]
    members = {}
    for name in names:
        spec = deepcopy(next(iter(book.env["members"].values())))
        spec["listing"]["symbol"] = name
        members[name] = spec
    env = {"members": members}

    class Bulk(Public):
        broken = False

        def get(self, path, query):
            start = int(query.get("cursor", "0"))
            items = []
            for symbol in names[start : start + 12]:
                if symbol == names[20]:
                    continue
                result = super().get(path, {"symbol": symbol})
                items.extend(result["result"]["list"])
            result["result"].update(
                list=items,
                nextPageCursor="12"
                if self.broken
                else str(start + 12)
                if start + 12 < len(names)
                else "",
            )
            return result

    feed = Bulk(env, NOW)
    snap = competency.capture(feed, names, lambda: NOW, key)
    lease = competency.validate_snapshot(
        snap, env, names, book.mandate, lambda: NOW, key, partial=True
    )
    assert len(lease["body"]["evidence"]) == 100
    assert lease["body"]["exclusions"] == {names[20]: "missing"}
    feed.broken = True
    with pytest.raises(ValueError, match="incomplete_catalog"):
        competency.capture(feed, names, lambda: NOW, key)
