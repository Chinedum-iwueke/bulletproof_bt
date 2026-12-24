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
BINS = 6
RESAMPLES = 1999
SHIFT_SEED = 20261224
LEADS = (1, 2, 3, 6, 12)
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


def mutual_bits(x, y):
    """Empirical mutual information in bits for two discrete variables."""
    counts = np.bincount(x * BINS + y, minlength=BINS**2).reshape(BINS, BINS)
    joint = counts / len(x)
    independent = np.outer(joint.sum(axis=1), joint.sum(axis=0))
    mask = joint > 0
    return float(np.sum(joint[mask] * np.log2(joint[mask] / independent[mask])))


def regime_signals(bars):
    close = np.log(bars.close)
    turnover = np.log1p(bars.volume * bars.close)
    impact = np.log(np.log(bars.high / bars.low).clip(lower=1e-10)) - turnover

    def surprise(x):
        return x - x.shift(1).rolling(288).median()

    return pd.DataFrame(
        {
            "high_volatility": close.diff().rolling(12).std(),
            "market_stress": -close.diff(12),
            "liquidity_contraction_proxy": surprise(impact),
            "unusual_activity": surprise(turnover),
        }
    )


def market_proxy(runs, root, start, stop, frame, excluded, *, regimes=False):
    series, receipts = {}, []
    if not 1 <= len(runs) <= 4:
        raise ValueError("Provide 1-4 independent market receipts")
    for run in runs:
        spec, bindings, parent, a, b = bound_inputs(run)
        lo, hi = max(start, a), min(stop, b)
        if spec["research_timeframe"] != frame or hi - lo < (stop - start) * 0.99:
            raise ValueError("Market controls require matching bars and 99% overlap")
        for binding in bindings:
            symbol = binding["instrument"]
            if symbol in excluded or symbol in series:
                raise ValueError(
                    "Market basket must exclude tested and duplicate assets"
                )
            bars = panel(binding, root, lo, hi, frame)
            series[symbol] = regime_signals(bars) if regimes else signals(bars).vol
        receipts.append(parent["receipt_digest"])
    if len(series) < 3:
        raise ValueError("Need at least three independent market controls")
    # Fixed constituents: a missing instrument cannot change the basket silently.
    if regimes:
        proxy = pd.DataFrame(
            {
                name: pd.concat([df[name] for df in series.values()], axis=1).median(
                    axis=1, skipna=False
                )
                for name in next(iter(series.values())).columns
            }
        )
    else:
        proxy = pd.DataFrame(series).median(axis=1, skipna=False).rename("market_vol")
    return proxy, {"assets": sorted(series), "receipts": receipts}


def conditional_bits(x, y, groups):
    """I(X;Y|Z) in bits, weighted by the observed frequency of each stratum."""
    return sum(len(i) * mutual_bits(x[i], y[i]) for i in groups) / len(x)


def dependence_fold(
    train, test, target_columns, predictor, left, right, step, absolute
):
    day = pd.Timedelta(days=1)
    if day % step or (right - left) % day or not 7 <= (right - left) // day <= 60:
        raise ValueError(
            "Day-shift controls require 7-60 whole days and an intraday grid"
        )
    edges = {}
    conditional = "market_vol" in train
    bins = {predictor: BINS, "label": BINS}
    if conditional:
        bins.update(market_vol=3, vol=2)
    for name, count in bins.items():
        values = train[name].to_numpy()
        # Never split ties randomly, even for zero-heavy return series.
        cuts = np.unique(np.quantile(values, np.arange(1, count) / count))
        edges[name] = cuts[(cuts > values.min()) & (cuts <= values.max())]
        if not len(edges[name]) or test[name].nunique() < 2:
            return {"status": "degenerate_support"}
    x = np.searchsorted(edges[predictor], test[predictor], side="right")
    y = np.searchsorted(edges["label"], test.label, side="right")
    if min(len(np.unique(x)), len(np.unique(y))) < 2:
        return {"status": "degenerate_support"}
    # Offset by calendar time, not row number across missing observations.
    grid = pd.date_range(left.ceil(step), right, freq=step, inclusive="left")
    locations = grid.get_indexer(test.index)
    if (locations < 0).any():
        raise ValueError("Off-grid decision")
    shifts = []
    extra = {}
    if conditional:
        # Rotate only within joint volatility regimes. Global shifts would
        # destroy the very source/regime association we want to control for.
        def strata(df):
            return 2 * np.searchsorted(
                edges["market_vol"], df.market_vol, side="right"
            ) + np.searchsorted(edges["vol"], df.vol, side="right")

        state = strata(test)
        groups = [np.flatnonzero(state == k) for k in range(6)]
        train_state = strata(train)
        extra = {
            "regime_counts": list(map(len, groups)),
            "train_regime_counts": np.bincount(train_state, minlength=6).tolist(),
        }
        if min(extra["regime_counts"] + extra["train_regime_counts"]) < MIN_ROWS:
            return {"status": "insufficient_regime_support", **extra}
        rotations = (right - left) // day
        for n in range(rotations):
            rotated = np.empty_like(x)
            for i in groups:
                rotated[i] = np.roll(x[i], n * len(i) // rotations)
            shifts.append(conditional_bits(rotated, y, groups))
        extra["unconditional_bits"] = mutual_bits(x, y)
    else:
        full = np.full(len(grid), -1, dtype=int)
        full[locations] = x
        for offset in range(0, len(grid), day // step):
            rotated = np.roll(full, offset)[locations]
            valid = rotated >= 0
            if valid.sum() < max(MIN_ROWS, 0.95 * len(test)):
                return {"status": "insufficient_shift_overlap"}
            shifts.append(mutual_bits(rotated[valid], y[valid]))

    # The nested forecast asks whether bin effects add to a linear peer term.
    # The smaller baseline includes only the target's own history.
    loss = {}
    columns = list(target_columns)
    if conditional:
        columns.append("market_vol")
    for name in ("own", "linear_peer", "binned_peer"):
        if name == "linear_peer":
            columns.append(predictor)
        a, b = train[columns].to_numpy(), test[columns].to_numpy()
        if conditional:
            a = np.column_stack((a, np.eye(6)[train_state]))
            b = np.column_stack((b, np.eye(6)[state]))
        if name == "binned_peer":
            z = np.searchsorted(edges[predictor], train[predictor], side="right")
            basis = np.eye(len(edges[predictor]) + 1)
            a, b = np.column_stack((a, basis[z])), np.column_stack((b, basis[x]))
        pred = ridge(a, b, train.label.to_numpy())
        if absolute:
            pred = np.maximum(pred, 0)
        loss[name] = float(np.mean((pred - test.label.to_numpy()) ** 2))
    return {
        "status": "measured",
        **extra,
        "cmi_bits" if conditional else "mi_bits": shifts[0],
        "regime_shift_bits" if conditional else "day_shift_bits": shifts,
        "shift_mean_bits": float(np.mean(shifts[1:])),
        "pearson": float(test[predictor].corr(test.label)),
        "spearman": float(test[[predictor, "label"]].rank().corr().iloc[0, 1]),
        "edges": {k: v.tolist() for k, v in edges.items()},
        "mse": loss,
    }


def summarize_dependence(folds, conditional=False):
    result = {"folds": folds, "shift_p": None, "holm_p": None}
    if any(f["status"] != "measured" for f in folds):
        return result
    # Independently rotate each test block; include the identity in the null.
    rng = np.random.default_rng(SHIFT_SEED)
    null = np.zeros(1 if conditional else RESAMPLES)
    metric = "cmi_bits" if conditional else "mi_bits"
    for f in folds:
        if conditional:
            # Enumerate the bounded grid, including the unshifted observation.
            null = np.add.outer(null, f["regime_shift_bits"]).ravel()
        else:
            null += rng.choice(f["day_shift_bits"], RESAMPLES)
    observed = sum(f[metric] for f in folds)
    result[metric] = observed / len(folds)
    result.update(
        excess_bits=float(np.mean([f[metric] - f["shift_mean_bits"] for f in folds])),
        shift_p=float(np.mean(null >= observed))
        if conditional
        else float((1 + np.sum(null >= observed)) / (RESAMPLES + 1)),
        folds_above_shift_mean=sum(f[metric] > f["shift_mean_bits"] for f in folds),
        folds_beating_both=sum(
            f["mse"]["binned_peer"] < min(f["mse"]["linear_peer"], f["mse"]["own"])
            for f in folds
        ),
    )
    totals = {k: sum(f["test"] * f["mse"][k] for f in folds) for k in folds[0]["mse"]}
    for key in ("own", "linear_peer"):
        baseline = "controlled" if conditional and key == "own" else key
        result["gain_vs_" + baseline] = (
            1 - totals["binned_peer"] / totals[key] if totals[key] else None
        )
    return result


def adjust_family(rows, key="shift_p"):
    # Unmeasurable trials remain in the family denominator.
    running = 0.0
    measured = (r for r in rows if r[key] is not None)
    for i, row in enumerate(sorted(measured, key=lambda r: r[key])):
        running = max(running, (len(rows) - i) * row[key])
        row["holm_p"] = min(1.0, running)


def walk(
    source,
    target,
    start,
    stop,
    step,
    absolute,
    *,
    model="ridge",
    predictor="peer_ret",
    market=None,
    lead=1,
):
    conditional = model == "conditional"
    predict = {
        "ridge": ridge,
        "boost": boosted,
        "dependence": None,
        "conditional": None,
    }[model]
    future = target.ret.shift(-1, freq=step)
    label = future.abs() if absolute else future
    parts = [target, label.rename("label")]
    if conditional:
        if market is None or lead not in LEADS:
            raise ValueError("Missing market proxy or unsupported lead")
        # At decision t, predict t+1 from t+1-lead. Match rows across all leads.
        parts.append(market.rename("market_vol"))
        for lag in LEADS:
            name = predictor if lead == lag else f"support_{lag}"
            parts.append(
                source[predictor.removeprefix("peer_")]
                .shift(lag - 1, freq=step)
                .rename(name)
            )
    else:
        parts.insert(1, source.add_prefix("peer_"))
    data = pd.concat(parts, axis=1).dropna()
    if not np.isfinite(data.to_numpy()).all():
        raise ValueError("Non-finite observation")
    data = data.loc[(data.index >= start) & (data.index + step < stop)]
    cuts = pd.date_range(start + (stop - start) / 2, stop, periods=FOLDS + 1)
    folds = []
    for left, right in itertools.pairwise(cuts):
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
        if model in ("dependence", "conditional"):
            fold = dependence_fold(
                train, test, target.columns, predictor, left, right, step, absolute
            )
            folds.append(
                {
                    **fold,
                    "train": len(train),
                    "test": len(test),
                    "last_train_label": (train.index[-1] + step).isoformat(),
                    "first_test_decision": test.index[0].isoformat(),
                    "last_test_label": (test.index[-1] + step).isoformat(),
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
    if model in ("dependence", "conditional"):
        return summarize_dependence(folds, conditional)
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


REGIME_DRAWS = 19999
BLOCKS = 10


def regime_gains(loss):
    base, peer, pooled, other, other_peer = np.asarray(loss).T
    inside = 1 - peer / base
    outside = 1 - other_peer / other
    return np.stack([inside, outside, inside - outside, 1 - peer / pooled], axis=-1)


def summarize_regime(folds, weights):
    result = {"folds": folds, "joint_p": None, "holm_p": None}
    if any(f["status"] != "measured" for f in folds):
        return result
    blocks = np.vstack([f["block_sse"] for f in folds])
    gains = regime_gains(blocks.sum(axis=0))
    samples = weights @ blocks
    if np.any(samples[:, [0, 2, 3]] <= 0):
        result["status"] = "insufficient_resample_support"
        return result
    # Center paired block draws at the observed effect for a one-sided null.
    # All three advantages must hold, so use the largest component p.
    draws = regime_gains(samples)
    p = (1 + np.sum(draws - gains >= gains, axis=0)) / (len(samples) + 1)
    result.update(
        gain_inside=float(gains[0]),
        gain_outside=float(gains[1]),
        gain_difference=float(gains[2]),
        gain_vs_pooled_inside=float(gains[3]),
        joint_p=float(max(p[0], p[2], p[3])),
        folds_won=sum(
            bool((regime_gains(np.sum(f["block_sse"], axis=0))[[0, 2, 3]] > 0).all())
            for f in folds
        ),
    )
    return result


def regime_fold(
    a,
    b,
    y,
    actual,
    u,
    v,
    fit,
    check,
    block,
    absolute,
    *,
    min_test=MIN_ROWS,
    min_blocks=5,
):
    support = [int(m.sum()) for m in (fit, ~fit, check, ~check)]
    f = {
        "train_inside": support[0],
        "train_outside": support[1],
        "test_inside": support[2],
        "test_outside": support[3],
    }
    if (
        min(support[:2]) < MIN_ROWS
        or min(support[2:]) < min_test
        or min(len(np.unique(block[m])) for m in (check, ~check)) < min_blocks
    ):
        return {**f, "status": "insufficient_regime_support"}
    if any(
        np.ptp(df[m, -1]) == 0
        for df, m in ((u, fit), (u, ~fit), (v, check), (v, ~check))
    ):
        return {**f, "status": "degenerate_support"}

    totals = []
    # Match test observations for all three forecasts. Only the pooled
    # comparator is allowed to learn from both sides of the threshold.
    for x, z, mask, ev in (
        (a, b, fit, check),
        (u, v, fit, check),
        (u, v, slice(None), check),
        (a, b, ~fit, ~check),
        (u, v, ~fit, ~check),
    ):
        pred = ridge(x[mask], z[ev], y[mask])
        if absolute:
            pred = np.maximum(pred, 0)
        totals.append(
            np.bincount(block[ev], weights=(pred - actual[ev]) ** 2, minlength=BLOCKS)
        )
    if min(totals[j].sum() for j in (0, 2, 3)) <= 0:
        return {**f, "status": "degenerate_loss"}
    return {**f, "status": "measured", "block_sse": np.array(totals).T.tolist()}


def regime_walk(
    source, target, market, start, stop, step, predictor, absolute, weights
):
    cuts = pd.date_range(start + (stop - start) / 2, stop, periods=FOLDS + 1)
    if cuts[1] - cuts[0] < pd.Timedelta(days=BLOCKS):
        raise ValueError("Need at least one day per evaluation block")
    label = target.ret.shift(-1, freq=step)
    lags = pd.DataFrame(
        {lag: source[predictor].shift(lag - 1, freq=step) for lag in LEADS}
    )
    data = pd.concat(
        [target, market, lags, (label.abs() if absolute else label).rename("label")],
        axis=1,
    ).dropna()
    data = data.loc[(data.index >= start) & (data.index + step < stop)]
    if not np.isfinite(data.to_numpy()).all():
        raise ValueError("Non-finite observation")
    records = {(name, lag): [] for name in market for lag in LEADS}
    controls = [*target.columns, *market.columns]
    for left, right in itertools.pairwise(cuts):
        train = data.loc[data.index + step < left]
        test = data.loc[(data.index >= left) & (data.index + step < right)]
        if min(len(train), len(test)) < MIN_ROWS:
            for folds in records.values():
                folds.append(
                    {
                        "status": "insufficient_support",
                        "train": len(train),
                        "test": len(test),
                    }
                )
            continue
        block = ((test.index - left) * BLOCKS // (right - left)).to_numpy()
        thresholds = train[list(market)].quantile(0.8)
        flags = [(df[list(market)] > thresholds).to_numpy() for df in (train, test)]
        a, b = [
            np.column_stack((df[controls], flag))
            for df, flag in zip((train, test), flags, strict=True)
        ]
        y, actual = train.label.to_numpy(), test.label.to_numpy()
        for lag in LEADS:
            edges = np.unique(np.quantile(train[lag], np.arange(1, BINS) / BINS))
            basis = np.eye(len(edges) + 1)
            u, v = [
                np.column_stack(
                    (x, basis[np.searchsorted(edges, df[lag], side="right")], df[lag])
                )
                for x, df in ((a, train), (b, test))
            ]
            for i, name in enumerate(market):
                f = regime_fold(
                    a,
                    b,
                    y,
                    actual,
                    u,
                    v,
                    flags[0][:, i],
                    flags[1][:, i],
                    block,
                    absolute,
                )
                f.update(
                    threshold=float(thresholds[name]),
                    thresholds=thresholds.to_dict(),
                    last_train_label=(train.index[-1] + step).isoformat(),
                    first_test_decision=test.index[0].isoformat(),
                    last_test_label=(test.index[-1] + step).isoformat(),
                    peer_edges=edges.tolist(),
                )
                records[name, lag].append(f)
    return [
        {"regime": name, "lead_bars": lag, **summarize_regime(folds, weights)}
        for (name, lag), folds in records.items()
    ]


def scan(run, root, *, model="ridge", market_runs=()):
    if market_runs and model not in ("conditional", "regime"):
        raise ValueError("Market receipts require conditional or regime mode")
    if model == "boost":
        import sklearn

        metadata = {
            "version": "exploratory-boost-v1",
            "sklearn": sklearn.__version__,
            "parameters": BOOST,
        }
    elif model == "regime":
        metadata = {
            "version": "exploratory-regime-v1",
            "penalty": PENALTY,
            "bins": BINS,
            "leads_bars": LEADS,
            "threshold": "above training 80th percentile; overlapping",
            "market": "fixed cross-sectional medians: 12-bar return SD, negative 12-bar log return, log range per turnover surprise, log turnover surprise vs prior 288-bar medians",
            "block_sse_columns": [
                "inside_control",
                "inside_peer",
                "inside_pooled_peer",
                "outside_control",
                "outside_peer",
            ],
            "bootstrap": "paired nonoverlapping equal-time blocks within folds; centered one-sided; maximum p over inside gain, difference vs outside and inside vs pooled; Holm across entire grid",
            "blocks_per_fold": BLOCKS,
            "draws": REGIME_DRAWS,
            "seed": SHIFT_SEED,
        }
    elif model == "ridge":
        metadata = {"version": "exploratory-ridge-v1", "penalty": PENALTY}
    elif model in ("dependence", "conditional"):
        metadata = {
            "version": "exploratory-dependence-v1",
            "penalty": PENALTY,
            "bins": BINS,
            "resamples": RESAMPLES,
            "shift_seed": SHIFT_SEED,
            "null": "Within-fold whole-day circular shifts; exploratory, assumes shift exchangeability",
            "adjustment": "Holm across all ordered pair and outcome contrasts",
        }
    else:
        raise ValueError("Unknown model family")
    spec, bindings, parent, start, stop = bound_inputs(run)
    frame = spec["research_timeframe"]
    step = pd.Timedelta(minutes=timeframe_minutes(frame))
    features = {
        b["instrument"]: signals(panel(b, root, start, stop, frame)) for b in bindings
    }
    market = None
    if model == "conditional":
        metadata.pop("resamples")
        metadata.pop("shift_seed")
        market, basket = market_proxy(market_runs, root, start, stop, frame, features)
        metadata.update(
            version="exploratory-conditional-v1",
            basket=basket,
            leads_bars=LEADS,
            conditioning="Training tertiles of median 12-bar trailing return SD across independent assets x target 12-bar SD halves at decision",
            null="Enumerate all combinations of one rotation per fold (one grid position per day, within joint regimes in chronological order); exploratory exchangeability assumption",
            adjustment="Holm across all ordered pairs, contrasts and leads",
            baseline="own MSE includes market volatility and joint regime indicators",
        )
    rows = []
    if model == "regime":
        market, metadata["basket"] = market_proxy(
            market_runs, root, start, stop, frame, features, regimes=True
        )
        rng = np.random.default_rng(SHIFT_SEED)
        weights = (
            rng.multinomial(
                BLOCKS, np.full(BLOCKS, 1 / BLOCKS), size=(REGIME_DRAWS, FOLDS)
            )
            .reshape(REGIME_DRAWS, -1)
            .astype(float)
        )
    for source, target in itertools.permutations(sorted(features), 2):
        if model == "regime":
            for predictor, absolute in (
                ("ret", False),
                ("ret", True),
                ("magnitude", True),
            ):
                for row in regime_walk(
                    features[source],
                    features[target],
                    market,
                    start,
                    stop,
                    step,
                    predictor,
                    absolute,
                    weights,
                ):
                    rows.append(
                        {
                            "source": source,
                            "target": target,
                            "predictor": predictor,
                            "outcome": "absolute_return" if absolute else "return",
                            **row,
                        }
                    )
            continue
        contrasts = [("peer_ret", False), ("peer_magnitude", True)]
        if model in ("dependence", "conditional"):
            contrasts.append(("peer_ret", True))
        for (predictor, absolute), lead in itertools.product(
            contrasts, LEADS if model == "conditional" else (1,)
        ):
            metrics = walk(
                features[source],
                features[target],
                start,
                stop,
                step,
                absolute,
                model=model,
                predictor=predictor,
                market=market,
                lead=lead,
            )
            rows.append(
                {
                    "source": source,
                    "target": target,
                    **(
                        {"predictor": predictor}
                        if model in ("dependence", "conditional")
                        else {}
                    ),
                    **({"lead_bars": lead} if model == "conditional" else {}),
                    "outcome": "absolute_return" if absolute else "return",
                    **metrics,
                }
            )
    if model in ("dependence", "conditional"):
        adjust_family(rows)
    if model == "regime":
        adjust_family(rows, key="joint_p")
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
    parser.add_argument(
        "--model",
        choices=("ridge", "boost", "dependence", "conditional", "regime"),
        default="ridge",
    )
    parser.add_argument("--market-run", action="append", type=Path, default=[])
    args = parser.parse_args()
    os.umask(0o077)
    report = scan(
        args.run, args.data_root, model=args.model, market_runs=args.market_run
    )
    with args.output.open("x") as out:
        json.dump(report, out, indent=2, allow_nan=False)
    print(len(report["trials"]), "development comparisons", digest(report))
