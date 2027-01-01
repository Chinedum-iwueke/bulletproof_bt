"""Read-only analytical specialists over signed public observations. No allocation or order methods."""

from decimal import Decimal as D, localcontext
from .receipt import digest

VERSION = "arm-a-study/1"
METHODS = (
    "structure",
    "relative",
    "positioning",
    "liquidity",
    "volatility",
    "execution",
)
BP = D(10000)


def display(n):
    return str(round(n, 6))


def change(row, horizon):
    window = row["research"]["windows"][str(horizon)]
    if (
        window["state"] != "ok"
        or not 0 < window["from_ms"] <= row["research"]["at"] - horizon * 1000
    ):
        raise ValueError("missing_window")
    return window["change_bp"]


def valid(row, now):
    return (
        row
        and row["stream"] == "subscribed"
        and row["state"] == "fresh"
        and row["status"] == "Trading"
        and row["quote"]
        and 0 <= now - row["quote"]["exchange_time"] <= 15000
    )


def calculation(method, row, horizon, reference=None):
    q = row["quote"]["view"]
    b, a, bq, aq = [D(q[k]) for k in ("bid", "ask", "bid_size", "ask_size")]
    if min(b, bq, aq) <= 0 or a <= b:
        raise ValueError("invalid_book")
    mid = (a + b) / 2
    if method == "liquidity":
        return dict(
            bid_usdt=display(b * bq),
            ask_usdt=display(a * aq),
            spread_bp=display((a - b) * BP / mid),
            imbalance=display((b * bq - a * aq) / (b * bq + a * aq)),
            scope="top_of_book_only",
        )
    if method == "execution":
        return dict(
            cross_buy_bp=display((a - mid) * BP / mid),
            cross_sell_bp=display((mid - b) * BP / mid),
            visible_round_trip_bp=display((a - b) * BP / mid),
            excludes="fees funding latency impact and depth beyond touch",
        )
    move, volume, oi, depth = change(row, horizon)
    if method == "relative":
        if not reference or reference["listing_id"] == row["listing_id"]:
            raise ValueError("benchmark_unavailable")
        peer = change(reference, horizon)
        if (
            abs(
                row["research"]["windows"][str(horizon)]["from_ms"]
                - reference["research"]["windows"][str(horizon)]["from_ms"]
            )
            > 1000
        ):
            raise ValueError("misaligned_baselines")
        return dict(
            benchmark=reference["listing_id"],
            relative_bp=display(D(move) - D(peer[0])),
            asset_bp=move,
            benchmark_bp=peer[0],
        )
    if method == "positioning":
        return dict(
            mid_change_bp=move,
            open_interest_change_bp=oi,
            rolling_volume24h_change_bp=volume,
            depth_change_bp=depth,
            funding_bp=display(BP * D(q["fundingRate"])),
            basis_bp=display(BP * (D(q["markPrice"]) / D(q["indexPrice"]) - 1)),
            observed_long_liquidations=(row.get("liquidations") or {}).get(
                "long_bankruptcy_usdt"
            ),
            observed_short_liquidations=(row.get("liquidations") or {}).get(
                "short_bankruptcy_usdt"
            ),
            liquidation_from_ms=(row.get("liquidations") or {}).get("from_ms"),
            limitation="Reported bankruptcy notionals only within observed interval. Open interest alone cannot identify direction.",
        )
    if method not in ("structure", "volatility") or horizon not in (300,):
        raise ValueError("requires_5m_sample")
    minute = row["research"]["at"] // 60000
    bars = [bar for bar in row["bars"] if minute - 5 <= bar[0] < minute]
    if [bar[0] for bar in bars] != list(range(minute - 5, minute)):
        raise ValueError("incomplete_bars")
    if method == "structure":
        high = max(D(bar[2]) for bar in bars)
        low = min(D(bar[3]) for bar in bars)
        return dict(
            high=str(high),
            low=str(low),
            distance_high_bp=display(BP * (mid / high - 1)),
            distance_low_bp=display(BP * (mid / low - 1)),
            source="five closed sampled midpoint bars",
        )
    closes = [D(bar[4]) for bar in bars]
    returns = [y / x - 1 for x, y in zip(closes, closes[1:])]
    mean = sum(returns) / len(returns)
    variance = sum((r - mean) ** 2 for r in returns) / (len(returns) - 1)
    return dict(
        sample_std_bp=display(BP * variance.sqrt()),
        returns=len(returns),
        annualized=False,
        source="closed sampled midpoint bars",
    )


def investigate(frame, receipt, requests, allowed, *, limit=4):
    if len(requests) > limit:
        raise ValueError("investigation budget")
    rows = {r["listing_id"]: r for r in frame["rows"]}
    now = frame["as_of"]
    eligible = set((frame.get("discovery") or {}).get("eligible", []))
    reports = []
    for request in requests:
        name = request["listing"]
        method = request["method"]
        if name not in eligible or method not in METHODS:
            result = {"unavailable": "outside_screen"}
        else:
            row = rows.get(name)
            ref = rows.get("bybit:linear:BTCUSDT") if method == "relative" else None
            if not valid(row, now) or method == "relative" and not valid(ref, now):
                result = {"unavailable": "stale_or_missing"}
            else:
                try:
                    with localcontext() as ctx:
                        ctx.prec = 50
                        result = calculation(method, row, request["seconds"], ref)
                except (KeyError, ValueError, ArithmeticError, TypeError):
                    result = {"unavailable": "insufficient_or_invalid_input"}
        record = dict(
            version=VERSION,
            request=request,
            receipt=receipt,
            at=now,
            within_mandate=name in allowed,
            order_rights=False,
            result=result,
        )
        reports.append(record | {"id": digest(record)})
    return reports
