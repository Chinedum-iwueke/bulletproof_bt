"""Read-only analytical specialists over signed public observations. No allocation or order methods."""

from decimal import Decimal as D, localcontext
from .receipt import digest
import time, json, sys, subprocess, tempfile
from pathlib import Path


VERSION = "arm-a-study/1"
METHODS = (
    "trend",
    "reversal",
    "candles",
    "depth",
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


def specialist(request, row, depth, now, seconds):
    method = request["method"]
    evidence = {}
    if method == "depth":
        if (
            not depth
            or depth["revision"] != row["revision"]
            or not 0 <= now - depth["received"] <= 5000
        ):
            raise ValueError("missing depth")
        raw = depth["raw"]
        levels = raw["result"]
        if (
            raw["retCode"] != 0
            or levels["s"] != row["symbol"]
            or not 0 <= depth["received"] - levels["ts"] <= 5000
        ):
            raise ValueError("depth mismatch")
        data = dict(method=method, bid=levels["b"], ask=levels["a"])
        evidence = dict(
            depth_id=digest(depth),
            exchange_ms=levels["ts"],
            received_ms=depth["received"],
            scope="Up to 50 displayed levels. No queue or execution guarantee.",
        )
    else:
        minute = now // 60000
        bars = [v for v in row["bars"] if minute - 5 <= v[0] < minute]
        if request["seconds"] != 300 or [v[0] for v in bars] != list(
            range(minute - 5, minute)
        ):
            raise ValueError("incomplete")
        data = dict(method=method, bars=bars)
        evidence = dict(scope="Five closed sampled midpoint candles. Descriptive only.")
    with tempfile.TemporaryDirectory() as folder:
        result = subprocess.run(
            [
                sys.executable,
                "-IS",
                str(Path(__file__).with_name("arm_a_specialist.py").resolve()),
            ],
            capture_output=True,
            input=json.dumps(data),
            text=True,
            timeout=seconds,
            env={},
            cwd=folder,
            close_fds=True,
            check=True,
        )
    return json.loads(result.stdout) | evidence


def investigate(
    frame,
    receipt,
    requests,
    allowed,
    *,
    limit=4,
    deadline=None,
    cancelled=lambda: False,
    depths=None,
):
    if len(requests) > limit:
        raise ValueError("investigation budget")
    rows = {r["listing_id"]: r for r in frame["rows"]}
    now = frame["as_of"]
    eligible = set((frame.get("discovery") or {}).get("eligible", []))
    reports = []
    for request in requests:
        start = time.monotonic()
        remaining = (deadline - start) if deadline is not None else 1
        name = request["listing"]
        method = request["method"]
        isolated = method in ("trend", "reversal", "candles", "depth")
        if cancelled():
            result = {"unavailable": "cancelled"}
        elif remaining < (0.05 if isolated else 0.001):
            result = {"unavailable": "time_budget"}
        elif name not in eligible or method not in METHODS:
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
                        if isolated:
                            result = specialist(
                                request,
                                row,
                                (depths or {}).get(name),
                                now,
                                min(remaining, 0.3),
                            )
                        else:
                            result = calculation(method, row, request["seconds"], ref)
                except subprocess.TimeoutExpired:
                    result = {"unavailable": "timeout"}
                except (OSError, subprocess.CalledProcessError):
                    result = {"unavailable": "specialist_failed"}
                except (KeyError, ValueError, ArithmeticError, TypeError):
                    result = {"unavailable": "insufficient_or_invalid_input"}
        if deadline is not None:
            if cancelled():
                result = {"unavailable": "cancelled"}
            elif time.monotonic() > deadline:
                result = {"unavailable": "time_budget"}
            result.update(
                elapsed_ms=int(1000 * (time.monotonic() - start)),
                route="isolated" if isolated else "direct",
                model_calls=0,
            )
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
