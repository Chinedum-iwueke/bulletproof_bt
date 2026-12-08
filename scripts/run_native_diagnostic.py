"""Read one bounded JSON request from stdin; emit a diagnostic, never approval."""
import json
from pathlib import Path
import subprocess
import sys

from bt.governance.diagnostic_tools import run_diagnostic
from bt.governance.scientific_packet import WIRE_BYTES, FORMAT, unpack, pack, canonical


def main():
    root = Path(__file__).resolve().parents[1]
    source = subprocess.check_output(["git", "-C", str(root), "rev-parse", "HEAD"], text=True).strip()
    dirty = subprocess.check_output(["git", "-C", str(root), "status", "--porcelain", "--untracked-files=all",
        "--", "src", "scripts/run_native_diagnostic.py"], text=True)
    if dirty:
        raise ValueError("native diagnostic requires a clean pinned source tree")
    raw = sys.stdin.buffer.read(WIRE_BYTES+1)
    if len(raw) > WIRE_BYTES:
        raise ValueError("diagnostic input exceeds bound")
    def unique_pairs(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate JSON key")
            result[key] = value
        return result
    try:
        envelope = json.loads(raw, object_pairs_hook=unique_pairs)
    except json.JSONDecodeError as exc:
        if len(raw) > 262144:
            raise ValueError('Unsegmented diagnostic input exceeds bound') from exc
        raise
    if not isinstance(envelope, dict):
        raise ValueError('invalid diagnostic envelope')
    if envelope.get('schema_version') == FORMAT:
        envelope = unpack(envelope, purpose='native-diagnostic-input')
    elif len(raw) > 262144:
        raise ValueError('Large diagnostic inputs require segmented transport')
    if set(envelope) != {"request", "evidence_catalog"}:
        raise ValueError("invalid diagnostic envelope")
    receipt = run_diagnostic(envelope["request"], runtime_source_commit=source,
                             evidence_catalog=envelope["evidence_catalog"])
    if len(canonical(receipt)) > 262144:
        receipt = pack(receipt, purpose='native-diagnostic-output')
    print(json.dumps(receipt, sort_keys=True, allow_nan=False))


if __name__ == "__main__":
    main()
