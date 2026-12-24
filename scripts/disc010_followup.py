"""Bounded DISC-010 research-only follow-up, one registered family per invocation."""

import argparse
import fcntl
import itertools
import json
import re
from pathlib import Path

import numpy as np
import pandas as pd

from bt.institutional import ohlcv_surveillance as native
from scripts import exploratory_lake_scan as lake
from scripts.replenish_disc010_signal_screens import admission_drain_state, atomic_json


def deletion(tail, minimum):
    """Worst signed mean after deleting any trailing 72-hour decision window."""
    # A negative observation leaving can be more influential than a new entry.
    changes = tail.index.union(tail.index + pd.Timedelta(hours=72))
    window = tail.reindex(changes).rolling("72h", min_periods=0)
    count = len(tail) - window.count()
    if count.min() < minimum:
        return {"status": "insufficient_remaining_support"}
    effects = (tail.sum() - window.sum()) / count
    return {
        "status": "measured",
        "minimum_effect": float(effects.min()),
        "window_end": effects.idxmin().isoformat(),
        "minimum_remaining": int(count.min()),
    }


def investigate(frame, row, start, stop, step):
    trial = row["trial_contract"]
    horizon = trial["target_horizon_bars"]
    target = frame[trial["target_instrument"] + "__close"]
    factor = native._predictor(frame, trial)
    future = np.log(target.shift(-horizon) / target)
    outcome = native._signed_outcome(factor, future, trial["relation"])
    data = pd.DataFrame({"factor": factor, "future": future, "outcome": outcome})
    data = data.loc[
        (data.index >= start) & (data.index + step * horizon < stop)
    ].dropna()
    cutoff = float(data.factor.abs().quantile(trial["tail_quantile"]))
    tail = data.loc[data.factor.abs() >= cutoff, "outcome"]
    report = {
        "trial_digest": row["trial_digest"],
        "contract": trial,
        "support": len(tail),
        "effect": float(tail.mean()) if len(tail) else None,
    }
    if (
        not len(tail)
        or len(data) != row["exploration_observations"]
        or len(tail) != row["exploration_support"]
        or not np.allclose(
            [cutoff, tail.mean()],
            [row["exploration_fitted_cutoff"], row["exploration_effect"]],
            rtol=1e-9,
            atol=1e-14,
        )
    ):
        return dict(report, status="reproduction_mismatch")
    check = deletion(tail, trial["minimum_support"])
    report["deletion"] = check
    if check["status"] != "measured":
        return dict(report, status="await_support")
    # A sensitivity flag, not a change to any registered discovery threshold.
    report["episode_replication_requested"] = check["minimum_effect"] < max(
        trial["minimum_effect"], report["effect"] / 2
    )
    if (
        check["minimum_effect"] < trial["minimum_effect"]
        or check["minimum_effect"] <= 0
    ):
        return dict(report, status="needs_independent_episode_replication")
    # Never use the full-parent tail threshold for earlier walk-forward predictions.
    own = lake.signals(
        frame.loc[
            :, frame.columns.str.startswith(trial["target_instrument"] + "__")
        ].rename(columns=lambda k: k.split("__", 1)[1])
    )
    data = data.join(own).dropna()
    folds = []
    report["folds"] = folds
    cuts = pd.date_range(start + (stop - start) / 2, stop, periods=5)
    for left, right in itertools.pairwise(cuts):
        train = data.loc[data.index + horizon * step < left]
        test = data.loc[(data.index >= left) & (data.index + horizon * step < right)]
        threshold = float(train.factor.abs().quantile(trial["tail_quantile"]))
        test = test.loc[test.factor.abs() >= threshold]
        if len(train) < lake.MIN_ROWS or len(test) < trial["minimum_support"]:
            return dict(report, status="await_support")
        edges = np.unique(
            np.quantile(train.factor, np.arange(1, lake.BINS) / lake.BINS)
        )

        def designs(df, edges=edges):
            x = df[list(own)].to_numpy()
            linear = np.column_stack((x, df.factor))
            bins = np.eye(len(edges) + 1)[
                np.searchsorted(edges, df.factor, side="right")
            ]
            return x, linear, np.column_stack((linear, bins))

        losses = {}
        for key, x, z in zip(
            ("own", "linear", "nonlinear"), designs(train), designs(test), strict=True
        ):
            prediction = lake.ridge(x, z, train.future.to_numpy())
            losses[key] = float(np.sum((prediction - test.future.to_numpy()) ** 2))
        folds.append(
            {
                "sse": losses,
                "support": len(test),
                "cutoff": threshold,
                "last_train_label": (train.index[-1] + step * horizon).isoformat(),
                "first_test_decision": test.index[0].isoformat(),
            }
        )
    report["consistent_models"] = [
        key
        for key in ("linear", "nonlinear")
        if all(f["sse"][key] < f["sse"]["own"] for f in folds)
    ]
    if not report["consistent_models"]:
        return dict(report, status="inconsistent_incremental_forecast")
    return dict(
        report,
        status="needs_independent_review",
        falsifier="No incremental error reduction on disjoint episodes at the frozen horizon.",
    )


def analyze(run, root, parent_id, *, diagnostic=None):
    spec, bindings, parent, start, stop = lake.bound_inputs(run)
    result = parent["result"]
    rows = result["trials"]
    selected = [r for r in rows if r["question_candidate"]]
    if (
        parent["receipt_digest"] != parent_id
        or spec["family_id"] != run.name
        or parent["producer"]
        != "bt.institutional.ohlcv_surveillance.ohlcv_signal_surveillance_receipt"
        or [r["trial_contract"] for r in rows] != spec["trials"]
        or not selected
        or any(lake.digest(r["trial_contract"]) != r["trial_digest"] for r in rows)
        or sorted(r["trial_digest"] for r in selected)
        != result["question_candidate_digests"]
    ):
        raise ValueError("Invalid follow-up lineage")
    if len(selected) > 8 or any(
        r["trial_contract"]["predictor"] != "log_return" for r in selected
    ):
        return {"status": "outside_pilot_scope"}
    frame = spec["research_timeframe"]
    step = pd.Timedelta(minutes=lake.timeframe_minutes(frame))
    if (stop - start) / step > 100000:
        return {"status": "outside_pilot_scope"}
    warmup = max(14, max(r["trial_contract"]["lookback_bars"] for r in selected) + 1)
    bars = pd.concat(
        [
            lake.panel(
                b, root, start.floor(step) - warmup * step, stop, frame
            ).add_prefix(b["instrument"] + "__")
            for b in bindings
        ],
        axis=1,
    )
    if (
        bars.isna().any().any()
        or not bars.index.to_series().diff().dropna().eq(step).all()
    ):
        return {"status": "await_complete_grid"}
    if diagnostic is not None:
        from scripts.disc010_diagnostic import measure

        row = next(
            (r for r in selected if r["trial_digest"] == diagnostic["trial"]), None
        )
        if row is None:
            raise ValueError("Unregistered trial")
        baseline = investigate(bars, row, start, stop, step)
        if baseline["status"] in {"reproduction_mismatch", "await_support"}:
            raise ValueError("Cannot investigate unverified baseline")
        return measure(bars, baseline, start, stop, step, diagnostic["method"])
    return {
        "status": "assessed",
        "dataset_digest": parent["dataset_digest"],
        "frame": frame,
        "trials": [investigate(bars, r, start, stop, step) for r in selected],
    }


def tick(queue, runs, root, pause, drain, *, queue_reasoning=False):
    if pause.exists() or admission_drain_state(drain)[0]:
        return "paused"
    queue.mkdir(parents=True, exist_ok=True, mode=0o700)
    with (queue / "worker.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return "busy"
        path = next((queue / "pending").glob("*.json"), None)
        if path is None:
            return "idle"
        try:
            ticket = json.loads(path.read_text())
            name = ticket["run"]
            if (
                ticket["schema"] != "disc010-followup-v1"
                or ticket["parent"] != path.stem
                or not re.fullmatch("[a-f0-9]{64}", path.stem)
                or not ticket["registration"]
                or not re.fullmatch(r"disc010-cycle-[0-9]+-[a-f0-9]{16}", name)
                or (runs / name).is_symlink()
            ):
                raise ValueError("Invalid ticket")
            output = queue / "assessments" / path.name
            if output.exists():
                if json.loads(output.read_text())["ticket"] != ticket:
                    raise ValueError("Conflicting replay")
                status = "already_assessed"
            else:
                result = analyze(runs / name, root, ticket["parent"])
                atomic_json(
                    output,
                    {
                        "ticket": ticket,
                        "schema": "disc010-assessment-v1",
                        "source": lake.file_hash(Path(__file__)),
                        "scanner": lake.file_hash(Path(lake.__file__)),
                        "native": lake.file_hash(Path(native.__file__)),
                        "execution_authority": False,
                        "promotion_authority": False,
                        **result,
                    },
                )
                status = result["status"]
            if queue_reasoning:
                assessment = json.loads(output.read_text())
                if (
                    assessment["status"] == "assessed"
                    and not (queue / "sessions" / path.name).exists()
                ):
                    atomic_json(
                        queue / "reasoning" / path.name,
                        {
                            "parent": path.stem,
                            "assessment_hash": lake.file_hash(output),
                            "diagnostic_hash": lake.file_hash(
                                Path(__file__).with_name("disc010_diagnostic.py")
                            ),
                        },
                    )
        except (ValueError, KeyError, TypeError, FileNotFoundError) as exc:
            folder = queue / "blocked"
            folder.mkdir(exist_ok=True, mode=0o700)
            path.replace(folder / path.name)
            return "blocked:" + type(exc).__name__
        path.unlink()
        return status


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--queue-reasoning", action="store_true")
    for arg in ("queue", "runs", "root", "pause", "drain"):
        parser.add_argument(arg, type=Path)
    print(tick(**vars(parser.parse_args())))
