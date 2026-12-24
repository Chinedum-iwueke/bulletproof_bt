"""Offline development experiment. Not a DISC-010 receipt or a promotion gate."""

import argparse
import hashlib
import itertools
import json
import os
from pathlib import Path

import numpy as np
import pandas as pd

from bt.experiments.adaptive_representation import complete_bars, timeframe_minutes
from bt.institutional.ohlcv_surveillance import _validate_specification
from bt.institutional.receipt import digest, verify_receipt

FOLDS = 4
PENALTY = 0.01
MIN_ROWS = 200
BOOST = {
    "max_iter": 60,
    "max_leaf_nodes": 7,
    "min_samples_leaf": 50,
    "learning_rate": 0.05,
    "l2_regularization": 1.0,
    "early_stopping": False,
    "random_state": 0,
}


def file_hash(path):
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def bound_inputs(run):
    spec = json.loads((run / "specification.json").read_text())
    bindings = json.loads((run / "bindings.json").read_text())["panels"]
    parent = json.loads((run / "receipt.json").read_text())
    start, stop, _, _ = _validate_specification(spec)
    result = parent["result"]
    inputs = {
        "specification": spec,
        "pre_oos_admitted_rows": result["pre_oos_admitted_rows"],
        "complete_rows": result["complete_rows"],
    }
    if not (
        verify_receipt(parent)
        and parent["milestone"] == "DISC-010"
        and result["final_oos_opened"] is False
        and parent["input_digest"] == digest(inputs)
        and parent["dataset_digest"]
        == digest(sorted(bindings, key=lambda x: x["instrument"]))
        and sorted(b["instrument"] for b in bindings) == sorted(spec["instruments"])
        and 2 <= len(bindings) <= 4
        and stop - start <= pd.Timedelta(days=365)
    ):
        raise ValueError("Invalid or oversized parent binding")
    return spec, bindings, parent, start, stop


def panel(binding, root, start, stop, frame):
    path = Path(binding["path"])
    symbol = binding["instrument"]
    if (
        path.is_symlink()
        or not path.resolve(strict=True).is_relative_to(root.resolve(strict=True))
        or path.suffix != ".parquet"
        or symbol not in path.parts
        or file_hash(path) != binding["sha256"]
    ):
        raise ValueError("Unexpected native panel or digest")
    raw = pd.read_parquet(
        path,
        columns=["ts", "open", "high", "low", "close", "volume"],
        filters=[("ts", ">=", start), ("ts", "<", stop)],
    )
    if raw.empty or not raw["ts"].between(start, stop, inclusive="left").all():
        raise ValueError("Outside exploration")
    if not np.isfinite(
        raw[["open", "high", "low", "close", "volume"]].to_numpy(dtype=float)
    ).all():
        raise ValueError("Missing or nonfinite OHLCV")
    if (
        (raw.volume < 0)
        | (raw.low <= 0)
        | (raw.high < raw.low)
        | ~raw.open.between(raw.low, raw.high)
        | ~raw.close.between(raw.low, raw.high)
    ).any():
        raise ValueError("Invalid OHLCV")
    bars = complete_bars(raw, frame, symbol).set_index("decision_at")
    # Preserve missing intervals; neither returns nor labels can jump gaps.
    bars = bars.loc[bars.index < stop].asfreq(f"{timeframe_minutes(frame)}min")
    return bars


def signals(bars):
    r = np.log(bars.close).diff()
    v = np.log1p(bars.volume)
    activity = v - v.shift().rolling(12).mean()
    return pd.DataFrame(
        {
            "ret": r,
            "lag": r.shift(),
            "trend": r.rolling(6).sum(),
            "vol": r.rolling(12).std(),
            "range": np.log(bars.high / bars.low),
            "activity": activity,
            "return_activity": r * activity,
            "magnitude": r.abs(),
        }
    )


def ridge(train, test, y):
    # Standardize on the training block only; intercept is not penalized.
    center = train.mean(axis=0)
    scale = train.std(axis=0)
    scale[scale < 1e-12] = 1
    x = (train - center) / scale
    weights = np.linalg.solve(
        x.T @ x + len(y) * PENALTY * np.eye(x.shape[1]), x.T @ (y - y.mean())
    )
    return y.mean() + (test - center) / scale @ weights


def boosted(train, test, y):
    from sklearn.ensemble import HistGradientBoostingRegressor
    from threadpoolctl import threadpool_limits

    with threadpool_limits(limits=1):
        return HistGradientBoostingRegressor(**BOOST).fit(train, y).predict(test)


def walk(source, target, start, stop, step, absolute, *, model="ridge"):
    predict = {"ridge": ridge, "boost": boosted}[model]
    future = target.ret.shift(-1)
    label = future.abs() if absolute else future
    data = pd.concat(
        [target, source.add_prefix("peer_"), label.rename("label")], axis=1
    ).dropna()
    if not np.isfinite(data.to_numpy()).all():
        raise ValueError("Non-finite observation")
    data = data.loc[(data.index >= start) & (data.index + step < stop)]
    cuts = pd.date_range(start + (stop - start) / 2, stop, periods=FOLDS + 1)
    folds = []
    for left, right in zip(cuts[:-1], cuts[1:], strict=True):
        train = data.loc[data.index + step < left]
        test = data.loc[(data.index >= left) & (data.index + step < right)]
        if min(len(train), len(test)) < MIN_ROWS:
            folds.append(
                {
                    "status": "insufficient_support",
                    "train": len(train),
                    "test": len(test),
                }
            )
            continue
        y = train.label.to_numpy()
        actual = test.label.to_numpy()
        loss = {}
        predictions = {}
        for name, cols in (("own", target.columns), ("cross", data.columns[:-1])):
            pred = predict(train[cols].to_numpy(), test[cols].to_numpy(), y)
            if absolute:
                pred = np.maximum(0, pred)
            loss[name] = float(np.mean((actual - pred) ** 2))
            predictions[name] = digest(pred.tolist())
        # Descriptive Spearman association with the future target, not a p-value.
        assoc = (
            test[["peer_magnitude" if absolute else "peer_ret", "label"]]
            .rank()
            .corr()
            .iloc[0, 1]
        )
        folds.append(
            {
                "status": "measured",
                "train": len(train),
                "test": len(test),
                "last_train_label": (train.index[-1] + step).isoformat(),
                "first_test_decision": test.index[0].isoformat(),
                "last_test_label": (test.index[-1] + step).isoformat(),
                "mse": loss,
                "rank_correlation": float(assoc) if np.isfinite(assoc) else None,
                "prediction_digests": predictions,
            }
        )
    measured = [f for f in folds if f["status"] == "measured"]
    base = sum(f["test"] * f["mse"]["own"] for f in measured)
    cross = sum(f["test"] * f["mse"]["cross"] for f in measured)
    return {
        "folds": folds,
        "folds_improved": sum(f["mse"]["cross"] < f["mse"]["own"] for f in measured),
        "relative_mse_reduction": 1 - cross / base
        if len(measured) == FOLDS and base > 0
        else None,
    }


def scan(run, root, *, model="ridge"):
    if model == "boost":
        import sklearn

        metadata = {
            "version": "exploratory-boost-v1",
            "sklearn": sklearn.__version__,
            "parameters": BOOST,
        }
    elif model == "ridge":
        metadata = {"version": "exploratory-ridge-v1", "penalty": PENALTY}
    else:
        raise ValueError("Unknown model family")
    spec, bindings, parent, start, stop = bound_inputs(run)
    frame = spec["research_timeframe"]
    step = pd.Timedelta(minutes=timeframe_minutes(frame))
    features = {
        b["instrument"]: signals(panel(b, root, start, stop, frame)) for b in bindings
    }
    rows = []
    for source, target in itertools.permutations(sorted(features), 2):
        for absolute in (False, True):
            metrics = walk(
                features[source],
                features[target],
                start,
                stop,
                step,
                absolute,
                model=model,
            )
            rows.append(
                {
                    "source": source,
                    "target": target,
                    "outcome": "absolute_return" if absolute else "return",
                    **metrics,
                }
            )
    return {
        **metadata,
        "dataset_digest": parent["dataset_digest"],
        "bar_builder_hash": file_hash(
            Path(__file__).resolve().parents[1]
            / "src/bt/experiments/adaptive_representation.py"
        ),
        "parent_commit": parent["source_commit"],
        "fold_count": FOLDS,
        "minimum_rows": MIN_ROWS,
        "parent_receipt": parent["receipt_digest"],
        "family": spec["family_id"],
        "script_hash": file_hash(Path(__file__)),
        "numpy": np.__version__,
        "pandas": pd.__version__,
        "frame": frame,
        "horizon_bars": 1,
        "start": start.isoformat(),
        "stop_exclusive": stop.isoformat(),
        "features": list(next(iter(features.values())).columns),
        "trials": rows,
        "scope": "Exploration only; dependent comparisons, no significance or novelty claims.",
        "execution_authority": False,
        "promotion_authority": False,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    parser.add_argument("data_root", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--model", choices=("ridge", "boost"), default="ridge")
    args = parser.parse_args()
    os.umask(0o077)
    report = scan(args.run, args.data_root, model=args.model)
    with args.output.open("x") as out:
        json.dump(report, out, indent=2, allow_nan=False)
    print(len(report["trials"]), "development comparisons", digest(report))
