"""Single VM1 paper check from trusted local snapshots. Never send an order."""

import json
import os
import subprocess
import sys
from pathlib import Path

from bt.institutional.arm_a import millis
from bt.institutional.arm_a_risk import Intent, paper_risk_receipt


def main():
    os.umask(0o077)
    root = Path(__file__).resolve().parents[1]
    commit = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=root, text=True
    ).strip()
    if commit != os.environ["ARM_A_BULLETPROOF_COMMIT"] or subprocess.check_output(
        ["git", "status", "--porcelain", "--", "src/bt", "scripts/arm_a_paper_risk.py"],
        cwd=root,
    ):
        raise RuntimeError("Unpinned VM1 producer")
    # Only a typed proposal crosses the untrusted decision boundary. Paths, mandate,
    # portfolio and reconciled evidence are supplied by the trusted worker.
    intent = Intent(**json.loads(sys.stdin.read(4097)))
    bundle = json.loads(Path(os.environ["ARM_A_TRUSTED_INPUT"]).read_text())
    context = bundle["context"]
    context["commit"] = commit
    keys = {
        name: Path(os.environ["ARM_A_" + setting + "_KEY_FILE"]).read_bytes().strip()
        for name, setting in (
            ("authority", "AUTHORITY"),
            ("risk", "RISK"),
            ("feed", "SIGNING"),
        )
    }
    if bundle["approval"]["proposal"]["terms"].get("experiment"):
        keys["experiment"] = (
            Path(os.environ["ARM_A_EXPERIMENT_KEY_FILE"]).read_bytes().strip()
        )
    if len(set(keys.values())) != len(keys):
        raise ValueError("Distinct signing keys required")
    book = Path(os.environ["ARM_A_RESERVATION_DB"])
    if (
        not book.is_absolute()
        or not book.parent.is_dir()
        or book.parent.stat().st_mode & 0o077
    ):
        raise ValueError("Expected a private persistent VM1 directory")
    envelope = paper_risk_receipt(
        book,
        intent=intent,
        context=context,
        approval=bundle["approval"],
        keys=keys,
        clock=millis,
    )
    print(json.dumps(envelope, separators=(",", ":")))


if __name__ == "__main__":
    main()
