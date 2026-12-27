"""VM1 paper utility. A separately supervised watch process never waits on Codex or VM2."""

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

from bt.institutional.arm_a import millis
from bt.institutional.arm_a_execution import PaperBook
from bt.institutional.arm_a_risk import decision_intent, paper_risk_receipt


def qualification(book, directory):
    revision = (book.exp or {}).get("competency_revision")
    if not revision:
        return json.loads((directory / "exam.json").read_bytes())
    cert = json.loads((directory / "competency" / (revision + ".json")).read_bytes())
    return {
        "competency": cert["competency"],
        "validation": json.loads((directory / "spec-validation.json").read_bytes()),
    }


def monitor(book, directory, now):
    """Consume an atomic, local health snapshot. Missing inputs fail closed."""
    try:
        health = json.loads((directory / "health.json").read_text())
        if (
            not isinstance(health, dict)
            or type(health.get("as_of_ms")) is not int
            or not 0
            <= now - health["as_of_ms"]
            <= min(1000, book.terms["max_quote_age_ms"])
        ):
            health = {}
    except (OSError, ValueError):
        health = {}
    try:
        frame = json.loads((directory / "frame.json").read_text())
    except (OSError, ValueError):
        frame = None
    packet = None
    if book.exp and book.exp.get("competency_revision"):
        try:
            packet = qualification(book, directory)
        except (OSError, ValueError, KeyError, TypeError):
            pass
    return book.tick(
        now,
        frame,
        qualification=packet,
        connected=health.get("connected"),
        quota_ok=health.get("quota_ok"),
        journal_ok=health.get("journal_ok"),
        manual_stop=(directory / "STOP").exists(),
    )


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action",
        choices=(
            "preflight",
            "register",
            "submit",
            "watch",
            "pending",
            "ack",
            "reconcile",
        ),
    )
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    commit = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=root, text=True
    ).strip()
    if commit != os.environ["ARM_A_BULLETPROOF_COMMIT"] or subprocess.check_output(
        ["git", "status", "--porcelain", "--", "src/bt", "scripts/arm_a_execution.py"],
        cwd=root,
    ):
        raise RuntimeError("Unpinned VM1 execution source")
    path = Path(os.environ["ARM_A_RESERVATION_DB"])
    if not path.is_absolute() or path.parent.stat().st_mode & 0o077:
        raise RuntimeError("Expected private persistent VM1 directory")
    config = json.loads((path.parent / "experiment.json").read_text())
    if config["policy"]["source_commit"] != commit:
        raise RuntimeError("Policy version mismatch")
    keys = {
        name: Path(os.environ[f"ARM_A_{setting}_KEY_FILE"]).read_bytes().strip()
        for name, setting in (
            ("execution", "EXECUTION"),
            ("risk", "RISK"),
            ("feed", "SIGNING"),
        )
    }
    if config["contract"]["terms"].get("experiment"):
        keys["experiment"] = (
            Path(os.environ["ARM_A_EXPERIMENT_KEY_FILE"]).read_bytes().strip()
        )
    book = PaperBook(path, keys=keys, **config)
    if args.action == "preflight":
        if (path.parent / "STOP").exists():
            raise ValueError("Pilot stopped")
        frame = json.loads((path.parent / "frame.json").read_text())
        exam = qualification(book, path.parent)
        print(json.dumps(book.preflight(frame, exam, millis())))
    elif args.action == "watch":
        while True:
            monitor(book, path.parent, millis())
            time.sleep(0.1)
    elif args.action == "submit":
        keys["authority"] = (
            Path(os.environ["ARM_A_AUTHORITY_KEY_FILE"]).read_bytes().strip()
        )
        if len(set(keys.values())) != len(keys):
            raise ValueError("Distinct keys required")
        bundle = json.loads(Path(os.environ["ARM_A_TRUSTED_INPUT"]).read_text())
        approval = bundle["approval"]
        context = bundle["context"]
        context["commit"] = commit
        if approval["proposal"] != config["contract"]:
            raise ValueError("Mandate mismatch")
        intent = decision_intent(approval, context)
        envelope = paper_risk_receipt(
            path,
            intent=intent,
            context=context,
            approval=approval,
            keys=keys,
            clock=millis,
        )
        book.submit(intent, envelope, millis())
        print(json.dumps(envelope, separators=(",", ":")))
    elif args.action == "pending":
        for packet in book.pending():
            print(json.dumps(packet, separators=(",", ":")))
    elif args.action == "ack":
        for line in sys.stdin:
            ack = json.loads(line)
            book.acknowledge(ack["event_id"], ack["proof"])
    elif args.action == "reconcile":
        print(json.dumps(book.reconcile()))
    else:
        print(json.dumps({"registered": book.mandate, "order_rights": False}))


if __name__ == "__main__":
    main()
