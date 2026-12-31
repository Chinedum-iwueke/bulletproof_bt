#!/usr/bin/env python3
"""Admit only a preregistered set of manifest-visible canonical panels."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import tempfile

from bt.institutional.alpha import real_data_admission_receipt


def build_batch(assignment: dict) -> dict:
    data_root = Path(assignment["data_root"])
    source_commit = assignment["source_commit"]
    backup_root = Path(assignment["backup_root"])
    assets = assignment["assets"]
    if not 1 <= len(assets) <= 128:
        raise ValueError("selected-panel admission requires 1-128 assets")
    identities = [
        (item["venue"], item["instrument"], item.get("timeframe", "1m"))
        for item in assets
    ]
    if len(identities) != len(set(identities)):
        raise ValueError("selected-panel admission assets must be unique")
    receipts = []
    for asset, (venue, instrument, timeframe) in zip(assets, identities, strict=True):
        panel = (
            data_root
            / "canonical"
            / "perp"
            / venue
            / instrument
            / f"timeframe={timeframe}"
            / "research_panel.parquet"
        )
        receipt = real_data_admission_receipt(
            data_root=data_root,
            panel_path=panel,
            venue=venue,
            instrument=instrument,
            timeframe=timeframe,
            source_commit=source_commit,
            backup_root=backup_root,
        ).as_dict()
        required_fields = set(asset.get("required_fields", []))
        output_columns = set(receipt["result"]["output_columns"])
        missing = sorted(required_fields - output_columns)
        if missing:
            raise ValueError(
                f"selected panel {venue}:{instrument}:{timeframe} is missing "
                f"required fields: {', '.join(missing)}"
            )
        receipts.append(receipt)
    document = {
        "schema_version": "alpha007-selected-panel-admission-batch-v1.0.0",
        "candidate_id": assignment["candidate_id"],
        "candidate_digest": assignment["candidate_digest"],
        "catalog_receipt_digest": assignment["catalog_receipt_digest"],
        "receipts": receipts,
        "capital_or_order_authority": False,
    }
    if assignment.get("representation_plan") is not None:
        from bt.governance.coverage_producer import produce_bounded_coverage

        document["predictor_coverage_evidence"] = produce_bounded_coverage(
            plan=assignment["representation_plan"],
            window=assignment["coverage_window"],
            receipts=receipts,
            required_fields={item["instrument"]: item["required_fields"] for item in assets},
        )
    return document


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--assignment", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    assignment = json.loads(args.assignment.read_text(encoding="utf-8"))
    try:
        document = build_batch(assignment)
    except ValueError as exc:
        # EX_DATAERR: retry only after inputs or the verifier change.
        import sys
        print(f"Admission validation rejected: {exc}", file=sys.stderr)
        return 65
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        "w", encoding="utf-8", dir=args.output.parent, delete=False
    ) as stream:
        json.dump(document, stream, indent=2, sort_keys=True)
        stream.write("\n")
        temporary = Path(stream.name)
    temporary.chmod(0o600)
    temporary.replace(args.output)
    print(json.dumps(document, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
