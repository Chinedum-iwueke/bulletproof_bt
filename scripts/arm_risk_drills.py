"""ARM-RISK-010 offline fault injection. Uses only disposable synthetic paper books."""

import json
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

from bt.institutional.receipt import digest
from tests.test_arm_a_execution import MS, OK, ack, fixture, quote


def require(condition):
    if not condition:
        raise RuntimeError("Interruption exercise failed")


def exercise(root):
    outputs = {}
    for name, fault in {
        "disconnect": {"connected": False},
        "journal": {"journal_ok": False},
        "quota": {"quota_ok": False},
        "manual_stop": {"manual_stop": True},
        "stale": {},
    }.items():
        book, reopen, ctx, intent, risk, _ = fixture(
            root / name, cohort="architect", continuous=True, allocation=2000
        )
        working = book.submit(intent, risk, MS)
        require(
            working["kind"] == "working"
            and reopen().submit(intent, risk, MS) == working
        )
        ack(book)

        def tick(n, flags, feed=True):
            return reopen().tick(
                MS + n,
                quote(ctx, MS + n, size="0.2") if feed else None,
                qualification=ctx["exam"],
                **(OK | flags),
            )

        partial = tick(100, {})
        require(partial["kind"] == "partial")
        # Simulate process loss before the partial fill reaches VM2.
        require(next(reopen().pending())["event"] == partial)
        try:
            reopen().reconcile()
        except ValueError as exc:
            require("unconfirmed" in str(exc))
        else:
            raise RuntimeError("Unacknowledged exposure lost")
        halted = tick(200, fault, name != "stale")
        require(halted["halt"] == name and halted["protecting"])
        require(tick(210, {}, False) is None)
        close = tick(300, {})
        require(
            close["kind"] == "closed"
            and not Decimal(close["quantity"])
            and not Decimal(close["remaining"])
        )
        ack(reopen())
        require(reopen().reconcile() == close and not list(book.pending()))
        outputs[name] = {
            "path": [e["kind"] for e in (working, partial, halted, close)],
            "head": close["event_id"],
            "journal": digest([working, partial, halted, close]),
        }
    return outputs


if __name__ == "__main__":
    with TemporaryDirectory() as root:
        print(json.dumps(exercise(Path(root)), sort_keys=True))
