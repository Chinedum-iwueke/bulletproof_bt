"""Isolated numeric study over supplied bars or levels only. No worker imports."""

import json, sys
from decimal import Decimal as D
from statistics import stdev


def study(data):
    kind = data["method"]
    if kind == "depth":
        result = {}
        for side in ("bid", "ask"):
            levels = [tuple(map(D, row)) for row in data[side]]
            if not 1 <= len(levels) <= 50 or any(
                not (v.is_finite() and 0 < v < D("1e30")) for row in levels for v in row
            ):
                raise ValueError("bad level")
            if any(
                (x[0] - y[0]) * (1 if side == "bid" else -1) <= 0
                for x, y in zip(levels, levels[1:])
            ):
                raise ValueError("unsorted")
            best = levels[0][0]
            result[side + "_levels"] = len(levels)
            result[side + "_within_10bp_usdt"] = str(
                sum(p * q for p, q in levels if abs(p - best) * 10000 <= 10 * best)
            )
            result[side + "_vwap"] = str(
                sum(p * q for p, q in levels) / sum(q for _, q in levels)
            )
        if D(data["ask"][0][0]) <= D(data["bid"][0][0]):
            raise ValueError("crossed")
        return result
    bars = data["bars"]
    if len(bars) != 5:
        raise ValueError("five complete minutes required")
    closes = [D(bar[4]) for bar in bars]
    if kind == "candles":
        return {"sampled_ohlc": json.dumps(bars, separators=(",", ":"))}
    if kind == "trend":
        slope = sum((i - 2) * v for i, v in enumerate(closes)) / 10
        return dict(
            slope_bp_per_min=str(10000 * slope / closes[0]),
            up_intervals=sum(a < b for a, b in zip(closes, closes[1:])),
        )
    if kind == "reversal":
        sigma = stdev(closes)
        if not sigma:
            raise ValueError("constant sample")
        return dict(
            last_close_z=str((closes[-1] - sum(closes) / 5) / sigma),
            prior_move_bp=str((closes[-2] / closes[0] - 1) * 10000),
            last_move_bp=str((closes[-1] / closes[-2] - 1) * 10000),
        )
    raise ValueError("unsupported method")


if __name__ == "__main__":
    print(json.dumps(study(json.load(sys.stdin))))
