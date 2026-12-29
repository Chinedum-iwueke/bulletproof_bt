"""Public point-in-time screen. Rank signals never confer execution rights."""

import re
from decimal import Decimal as D
from decimal import InvalidOperation

GROUPS = ("gainers", "losers", "volatility", "anomalies", "liquidity")


def rank(rows, tickers, stamp):
    metrics = {}
    for symbol, t in tickers.items():
        key = "bybit:linear:" + symbol
        r = rows.get(key)
        if not (
            r
            and r["product"] == "linear_usdt_perpetual"
            and r["status"] == "Trading"
            and re.fullmatch("[A-Z0-9]{2,20}USDT", symbol)
        ):
            continue
        try:
            bid, ask, bq, aq, volume, hi, lo, move, oi = [
                D(t[k])
                for k in (
                    "bid1Price",
                    "ask1Price",
                    "bid1Size",
                    "ask1Size",
                    "turnover24h",
                    "highPrice24h",
                    "lowPrice24h",
                    "price24hPcnt",
                    "openInterestValue",
                )
            ]
            if not (
                0 < bid < ask
                and min(lo, bq, aq, volume) > 0
                and hi >= lo
                and oi >= 0
                and all(
                    x.is_finite() for x in (bid, ask, bq, aq, volume, hi, lo, move, oi)
                )
            ):
                continue
            depth = min(bid * bq, ask * aq)
            spread = (ask - bid) * 20000 / (ask + bid)
            # High turnover relative to outstanding interest and thin displayed liquidity.
            anomaly = (volume / max(oi, 1)) * (1 + spread) / (1 + depth.sqrt())
            liquid = volume.sqrt() * depth.sqrt() / (1 + spread)
            metrics[key] = (move, -move, (hi - lo) / lo, anomaly, liquid)
        except (KeyError, TypeError, InvalidOperation, ValueError):
            continue
    groups = {}
    order = []
    for i, name in enumerate(GROUPS):
        pool = [k for k, v in metrics.items() if i >= 2 or v[i] > 0]
        pool.sort(key=lambda k: (-metrics[k][i], k))
        groups[name] = pool[:20]
        order.append(pool)
    # Preserve each actual leaderboard. Backfill overlapping names by round robin.
    ranked = {}
    for level in range(len(metrics)):
        for pool in order:
            if level < len(pool):
                ranked.setdefault(pool[level], None)
    return dict(
        stamp=stamp, groups=groups, eligible=list(ranked), monitored=list(ranked)[:100]
    )
