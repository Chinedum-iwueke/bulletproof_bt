"""One read-only, trial-bound native measurement. No model credentials required."""

import argparse
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

from scripts import disc010_followup as base


def measure(frame, baseline, start, stop, step, method):
    trial = baseline["contract"]
    horizon = trial["target_horizon_bars"]
    src = trial["predictor_instrument"]
    dst = trial["target_instrument"]
    if method == "reverse_pair":
        src, dst = dst, src
    factor = base.native._predictor(frame, trial | {"predictor_instrument": src})
    close = frame[dst + "__close"]
    future = np.log(close.shift(-horizon) / close)
    signed = base.native._signed_outcome(factor, future, trial["relation"])
    data = pd.DataFrame({"x": factor, "effect": signed})
    data = data.loc[
        (data.index >= start) & (data.index + horizon * step < stop)
    ].dropna()
    cutoff = data.x.abs().quantile(trial["tail_quantile"])
    tail = data.effect[data.x.abs() >= cutoff]

    def summarize(values):
        supported = len(values) >= trial["minimum_support"]
        return {
            "support": len(values),
            "mean_signed_return": float(values.mean()) if supported else None,
        }

    if method == "reverse_pair":
        result = {"reverse": summarize(tail), "cutoff": float(cutoff)}
    elif method == "overlap_phases":
        if not 2 <= horizon <= 12:
            raise ValueError("Unsupported phase count")
        phase = (tail.index - data.index[0]) // step % horizon
        result = {str(i): summarize(tail[phase == i]) for i in range(horizon)}
    elif method == "volatility_split":
        # Lagged target state does not use the future outcome, even for h>1.
        vol = np.log(close).diff().rolling(12).std()
        cutoff = vol.loc[data.index].quantile(0.8)
        high = vol.loc[tail.index] > cutoff
        result = {
            "threshold": float(cutoff),
            "high": summarize(tail[high]),
            "other": summarize(tail[~high]),
        }
    elif method == "event_sensitivity":
        end = pd.Timestamp(baseline["deletion"]["window_end"])
        result = {"end": end.isoformat()}
        for days in (1, 3, 7):
            outside = tail[
                (tail.index <= end - pd.Timedelta(days=days)) | (tail.index > end)
            ]
            result[str(days)] = summarize(outside)
    else:
        raise ValueError("Unknown diagnostic")
    return {
        "method": method,
        "trial": baseline["trial_digest"],
        "measurement": result,
        "scope": "descriptive_exploration_only",
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    request = json.loads(sys.stdin.buffer.read(1024))
    result = base.analyze(args.run, args.root, request["parent"], diagnostic=request)
    print(json.dumps(result, allow_nan=False))
