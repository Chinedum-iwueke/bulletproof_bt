"""Retrospective replication of regime leads on independently triggered selloffs."""

import argparse
import hashlib
import json
from pathlib import Path

import numpy as np
import pandas as pd

from scripts import exploratory_lake_scan as lake

STEP = pd.Timedelta(minutes=5)
DAY = pd.Timedelta(days=1)
WITNESSES = ("BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT")


def triggers(close):
    """First crossing after 72 hours without a shock; never select the trough."""
    prices = close.asfreq(STEP)
    changes = prices / prices.shift(12) - 1
    median = changes.median(axis=1, skipna=False)
    stress = (median <= -0.02) & ((changes <= -0.01).sum(axis=1) >= 3)
    quiet = stress.shift(1).rolling(864).sum().eq(0)
    complete = prices.notna().all(axis=1).rolling(877).min().eq(1)
    return median, median.index[stress & quiet & complete]


def score(features, market, trial, at, *, preceding=False):
    target = features[trial["target"]].loc[at - 32 * DAY : at + DAY]
    source = features[trial["source"]][trial["predictor"]].loc[at - 32 * DAY : at + DAY]
    absolute = trial["outcome"] == "absolute_return"
    label = target.ret.shift(-1, freq=STEP)
    peer = source.shift(trial["lead_bars"] - 1, freq=STEP)
    frame = pd.concat(
        [
            target,
            market,
            peer.rename("peer"),
            (label.abs() if absolute else label).rename("y"),
        ],
        axis=1,
    ).dropna()
    train = frame.loc[(frame.index >= at - 31 * DAY) & (frame.index + STEP < at - DAY)]
    left = at - DAY if preceding else at
    test = frame.loc[(frame.index >= left) & (frame.index + STEP <= left + DAY)]
    if len(test) != 288 or len(train) < 8500:
        return {"status": "incomplete_window"}
    cuts = train[list(market)].quantile(0.8)
    edges = np.unique(np.quantile(train.peer, np.arange(1, lake.BINS) / lake.BINS))

    def inputs(df):
        flags = df[list(market)] > cuts
        own = np.column_stack((df[[*target, *market]], flags))
        bins = np.eye(len(edges) + 1)[np.searchsorted(edges, df.peer, side="right")]
        return (
            own,
            np.column_stack((own, bins, df.peer)),
            flags[trial["regime"]].to_numpy(),
        )

    a, u, fit = inputs(train)
    b, v, check = inputs(test)
    f = lake.regime_fold(
        a,
        b,
        train.y.to_numpy(),
        test.y.to_numpy(),
        u,
        v,
        fit,
        check,
        np.arange(288) // 36,
        absolute,
        min_test=24,
        min_blocks=2,
    )
    if f["status"] == "measured":
        loss = np.sum(f.pop("block_sse"), axis=0)
        gains = lake.regime_gains(loss)
        f.update(
            sse=loss.tolist(),
            inside=float(gains[0]),
            outside=float(gains[1]),
            vs_pooled=float(gains[3]),
            win=bool((gains[[0, 2, 3]] > 0).all()),
        )
    return f


def run(root, runs, bindings, prior):
    assets = set(prior["basket"]["assets"])
    pairs = {r[k] for r in prior["trials"] for k in ("source", "target")}
    if (
        assets & pairs
        or set(WITNESSES) & (assets | pairs)
        or set(bindings) != assets | pairs | set(WITNESSES)
        or prior["version"] != "exploratory-regime-v1"
        or prior["frame"] != "5m"
        or len(bindings) > 24
    ):
        raise ValueError("Require distinct witness, regime and tested panels")
    panels, receipts = {}, {}
    for symbol, name in bindings.items():
        if Path(name).name != name:
            raise ValueError("Expected a receipt directory name")
        spec, items, parent, start, stop = lake.bound_inputs(runs / name)
        if spec["research_timeframe"] != "5m":
            raise ValueError("Five-minute bars required")
        item = next(b for b in items if b["instrument"] == symbol)
        panels[symbol] = lake.panel(item, root, start, stop, "5m")
        receipts[symbol] = parent["receipt_digest"]
    prices = pd.concat({k: panels[k].close for k in WITNESSES}, axis=1)
    drops, events = triggers(prices)
    controls = {k: lake.regime_signals(panels[k]) for k in sorted(assets)}
    market = pd.DataFrame(
        {
            k: pd.concat([v[k] for v in controls.values()], axis=1).median(
                axis=1, skipna=False
            )
            for k in next(iter(controls.values()))
        }
    )
    features = {k: lake.signals(panels[k]) for k in pairs}
    start = max(df.index.min() for df in panels.values())
    end = min(df.index.max() for df in panels.values())
    selected = {
        i: r
        for i, r in enumerate(prior["trials"])
        if all(
            (r.get(k) or 0) > 0
            for k in ("gain_inside", "gain_difference", "gain_vs_pooled_inside")
        )
    }
    episodes = []
    for at in events:
        if at < start + 32 * DAY or at + DAY > end:
            continue
        window = drops.loc[at : at + DAY]
        trough = window.idxmin()
        context = market.loc[at - 32 * DAY : at + DAY]
        results = {i: score(features, context, r, at) for i, r in selected.items()}
        before = {
            i: score(features, context, r, at, preceding=True)
            for i, r in selected.items()
        }
        episodes.append(
            {
                "at": at.isoformat(),
                "trigger_return": float(drops.at[at]),
                "worst_hour": float(window.min()),
                "hour_end": trough.isoformat(),
                "witness_hour": (
                    prices.loc[trough] / prices.loc[trough - 12 * STEP] - 1
                ).to_dict(),
                "prior_window_disjoint": bool(at + DAY < pd.Timestamp(prior["start"])),
                "results": results,
                "preceding": before,
            }
        )
    return {
        "version": "selloff-replication-v2",
        "trigger": "1h median <= -2%, >=3 down >=1%, 72h since last qualifying bar",
        "witnesses": WITNESSES,
        "design": "30d training before paired prior and subsequent 24h; 24 bars per side in >=2 three-hour blocks",
        "receipts": receipts,
        "script_hash": lake.file_hash(Path(__file__)),
        "scanner_hash": lake.file_hash(Path(lake.__file__)),
        "scope": "Exploration only, retrospective, not a promotion or execution receipt",
        "start": start.isoformat(),
        "end": end.isoformat(),
        "episodes": episodes,
        "trials": {
            i: {
                k: r[k]
                for k in (
                    "source",
                    "target",
                    "predictor",
                    "outcome",
                    "lead_bars",
                    "regime",
                )
            }
            for i, r in selected.items()
        },
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("root", "runs", "bindings", "prior", "output"):
        parser.add_argument(arg, type=Path)
    args = parser.parse_args()
    prior_bytes = args.prior.read_bytes()
    report = run(
        args.root,
        args.runs,
        json.loads(args.bindings.read_text()),
        json.loads(prior_bytes),
    )
    report["prior_hash"] = hashlib.sha256(prior_bytes).hexdigest()
    with args.output.open("x") as out:
        json.dump(report, out, allow_nan=False, indent=2)
    print(len(report["episodes"]), "episodes", len(report["trials"]), "prior leads")
