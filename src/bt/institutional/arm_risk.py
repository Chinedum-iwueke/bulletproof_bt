"""Managed paper risk calculations. All monetary limits and outputs in USDT cents.
Leverage studies cannot create execution intents or venue permissions.
"""

from decimal import ROUND_CEILING, localcontext
from decimal import Decimal as D

from .arm_a_qualification import number, positive

BP = D(10000)
# gap multiple, slippage multiple, funding multiple, collateral haircut in bp,
# simultaneous adverse move on the other book, fraction filled
SHOCKS = {
    "gap_through_stop": (2, 1, 1, 0, 0, 1),
    "correlation_spike": (1, 1, 1, 0, 2, 1),
    "depth_loss": (1, 4, 1, 0, 0, 1),
    "partial_fill": (1, 4, 1, 0, 2, D("0.5")),
    "outage": (2, 2, 3, 50, 2, 1),
}


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def up(x):
    return int(x.to_integral_value(rounding=ROUND_CEILING))


def stats(rows, cutoff):
    """Paired net outcome and benchmark returns in bps. No overlapping timestamps."""
    if rows == []:
        return {"observations": 0}
    require(0 < len(rows) <= 10000, "sample_size")
    last = 0
    x, y = [], []
    for stamp, a, b in rows:
        require(
            all(type(v) is int for v in (stamp, a, b))
            and last < stamp <= cutoff
            and max(abs(a), abs(b)) <= 100000,
            "unbound_history",
        )
        last = stamp
        x.append(D(a))
        y.append(D(b))
    n = len(x)

    def centered(values):
        mean = sum(values) / n
        return [v - mean for v in values]

    u, v = centered(x), centered(y)
    xx, yy = sum(z * z for z in u), sum(z * z for z in v)
    wins = [a for a in x if a > 0]
    losses = [-a for a in x if a < 0]
    tail = (n + 19) // 20
    return {
        "observations": n,
        "as_of": last,
        "win_bps": len(wins) * 10000 // n,
        "win_interval_bps": interval(len(wins), n),
        "mean_win_bps": int(sum(wins) / len(wins)) if wins else None,
        "mean_loss_bps": up(sum(losses) / len(losses)) if losses else None,
        "volatility_bps": up((xx / (n - 1)).sqrt()) if n > 1 else None,
        "correlation_bps": int(
            BP * sum(a * b for a, b in zip(u, v, strict=True)) / (xx * yy).sqrt()
        )
        if xx and yy
        else None,
        "expected_shortfall_bps": max(0, up(-sum(sorted(x)[:tail]) / tail)),
    }


def interval(k, n):
    # Wilson score interval, descriptive only for dependent observations.
    z = D("1.96")
    mid = D(k) + z * z / 2
    half = z * (D(k) * (n - k) / n + z * z / 4).sqrt()
    return [
        max(0, int(BP * (mid - half) / (n + z * z))),
        min(10000, up(BP * (mid + half) / (n + z * z))),
    ]


def alternatives(authority, history):
    if (
        history["observations"] < 30
        or not history["volatility_bps"]
        or not history["mean_loss_bps"]
        or not history["mean_win_bps"]
        or history["correlation_bps"] is None
    ):
        return {}
    fixed = min(
        authority["ceiling_bps"],
        authority["gross_cents"] * 10000 // authority["budget_cents"],
        authority["loss_cents"]
        * 100000000
        // (
            authority["budget_cents"]
            * max(
                authority["gap_bps"] + authority["slippage_bps"],
                history["expected_shortfall_bps"],
            )
        ),
    )
    return {
        "fixed_fractional_bps": fixed,
        "volatility_target_bps": min(
            fixed, authority["vol_target_bps"] * 10000 // history["volatility_bps"]
        ),
    }


def stress(a, env, account, notional):
    """Monotone upper bounds. No hedge credit, tier deduction or assumed stop."""
    balance = positive(account["equity_cents"])
    free = number(account["free_cents"])
    held = number(account["held_cents"])
    other = number(account["pending_cents"]) + number(account["reserved_cents"])
    require(
        0 <= free <= balance
        and held >= 0
        and min(number(account[k]) for k in ("pending_cents", "reserved_cents")) >= 0,
        "invalid_account",
    )
    isolated = a["margin"] == "isolated"
    collateral = positive(account["isolated_cents"]) if isolated else balance
    require(collateral <= balance, "invalid_collateral")
    gross = held + other + notional
    lev = positive(a["venue_leverage"])
    initial = up(gross / lev)
    periods = (
        up(
            positive(a["hold_seconds"])
            / (3600 * positive(env["funding_interval_hours"]))
        )
        + 1
    )
    fee = 2 * positive(env["fee_rate"])
    funding = positive(env["funding_cap"]) * periods
    gap = positive(a["gap_bps"]) / BP
    slip = positive(a["slippage_bps"]) / BP
    buffer = positive(a["buffer_cents"])
    tiers = env["tiers"]
    mm = max(positive(t["maintenance_margin_rate"]) for t in tiers)
    reasons = []
    if gross > number(a["gross_cents"]):
        reasons.append("exposure")
    if gross * BP > balance * positive(a["ceiling_bps"]):
        reasons.append("effective_leverage")
    if (
        initial + up(gross * (fee + funding)) > collateral
        or up(notional / lev + notional * (fee + funding)) > free
    ):
        reasons.append("collateral")
    matrix = {}
    scenarios = dict(SHOCKS)
    if a.get("controls"):
        # Common ceiling for either direction. Reserve stressed exit costs on
        # the entire book even if the trigger or hedge cannot execute.
        scenarios.update(
            long_wipeout=(1, 4, 3, 50, 1, 1), short_squeeze=(1, 4, 3, 50, 1, 1)
        )
    for name, (g, s, f, haircut, corr, fill) in scenarios.items():
        # Charge fees and reserve remaining margin even for the unfilled leg.
        shock = gap * g + slip * s
        costs = fee + funding * f
        if name in ("long_wipeout", "short_squeeze"):
            shock = (D(1) if name == "long_wipeout" else D("1.30")) + slip * s
            costs = (1 + shock) * costs
        stressed = gross * (1 + shock)
        tier = next(
            (t for t in tiers if stressed < 100 * positive(t["notional_cap"])), None
        )
        if not tier or lev > min(
            positive(t["maximum_leverage"])
            for t in tiers
            if 100 * number(t["notional_floor"]) <= stressed
        ):
            reasons.append("tier")
        loss = up(
            (held + notional * fill) * shock
            + other * max(shock, gap * max(corr, g) + slip * s)
            + gross * costs
            + collateral * haircut / BP
        )
        maintenance = up(stressed * mm)
        equity = int(collateral) - loss
        headroom = equity - maintenance
        if loss > number(a["loss_cents"]):
            reasons.append("loss")
        if headroom <= buffer:
            reasons.append("margin_buffer")
        matrix[name] = {
            "loss_cents": loss,
            "maintenance_cents": maintenance,
            "stressed_equity_cents": equity,
            "headroom_cents": headroom,
            "liquidated": headroom <= 0,
            "tier": tier["tier"] if tier else None,
        }
    return {
        "gross_cents": up(gross),
        "initial_margin_cents": initial,
        "effective_bps": up(gross * BP / balance),
        "funding_cents": up(gross * funding),
        "fees_cents": up(gross * fee),
        "maintenance_cents": up(gross * mm),
        "distance_bps": max(
            0,
            int((collateral - gross * (mm + fee + funding)) * BP / (gross * (1 + mm))),
        )
        if gross
        else None,
        "worst_headroom_cents": min(r["headroom_cents"] for r in matrix.values()),
        "worst_loss_cents": max(r["loss_cents"] for r in matrix.values()),
        "matrix": matrix,
        "vetoes": sorted(set(reasons)),
    }


def size(a, env, account, view, requested, side):
    """Find the largest safe incremental lot, bounded by executable depth."""
    with localcontext() as precision:
        precision.prec = 60
        require(
            side in ("buy", "sell") and a["margin"] in ("cross", "isolated"),
            "invalid_mode",
        )
        lot = env["listing"]["lotSizeFilter"]
        touch = "ask" if side == "buy" else "bid"
        price = positive(view[touch])
        mark = positive(view["markPrice"])
        step = positive(lot["qtyStep"])
        require(
            positive(view["bid"]) < positive(view["ask"])
            and price % positive(env["listing"]["priceFilter"]["tickSize"]) == 0,
            "invalid_depth",
        )
        caps = {
            "request": requested if isinstance(requested, D) else number(requested),
            "depth": positive(view[touch + "_size"]),
            "maximum_lot": positive(lot["maxOrderQty"]),
        }
        if a.get("controls"):
            # An increase must leave room to unwind the entire leg at the
            # current opposite touch. Future liquidity is never guaranteed.
            exit_side = "bid" if side == "buy" else "ask"
            caps["exit_depth"] = max(
                D(0),
                positive(view[exit_side + "_size"])
                - abs(number(account.get("quantity", "0"))),
            )
        require(caps["request"] >= 0, "negative_request")
        unit = max(mark, price) * 100 * step
        high = int(min(caps.values()) // step)
        low = 0
        binding = min(caps, key=caps.get)
        while low < high:
            mid = (low + high + 1) // 2
            trial = stress(a, env, account, unit * mid)
            if trial["vetoes"]:
                binding = trial["vetoes"][0]
                high = mid - 1
            else:
                low = mid
        qty = low * step
        if qty < positive(lot["minOrderQty"]) or price * qty < positive(
            lot["minNotionalValue"]
        ):
            if low:
                binding = "minimum_lot"
            qty = D(0)
        return stress(a, env, account, qty * max(mark, price) * 100) | {
            "requested": str(requested),
            "permitted": str(qty),
            "binding": binding,
            "mark": str(mark),
            "touch": str(price),
            "step": str(step),
            "side": side,
        }


def drawdowns(rows, allocation_bps):
    """Replay chronological, disjoint ten-observation blocks at fixed exposure."""
    paths = []
    ruin = 0
    for i in range(0, len(rows) - 9, 10):
        equity = peak = BP
        worst = D(0)
        for _, r, _ in rows[i : i + 10]:
            equity = max(D(0), equity * (1 + D(r) * allocation_bps / (BP * BP)))
            peak = max(peak, equity)
            worst = max(worst, (peak - equity) * BP / peak)
        ruin += int(equity == 0)
        paths.append(up(worst))
    require(paths, "short_history")
    tail = (len(paths) + 19) // 20
    return {
        "paths": len(paths),
        "drawdown_bps": max(paths),
        "tail_drawdown_bps": up(D(sum(sorted(paths, reverse=True)[:tail])) / tail),
        "ruined": ruin,
        "ruin_interval_bps": interval(ruin, len(paths)),
    }


def managed(terms):
    return ((terms.get("experiment") or {}).get("policy") or {}).get("registry")


def dispatch_limits(terms, equity, daily, rolling):
    risk = terms["paper_risk"]
    policy = terms["experiment"]["policy"]
    return {
        "venue_leverage": 1,
        "margin": "cross",
        "controls": policy.get("tail_floor"),
        "ceiling_bps": policy["allocation_bps"],
        "gross_cents": min(
            risk[k] for k in ("gross_cents", "net_cents", "cluster_cents")
        ),
        "loss_cents": min(
            risk["loss_cents"],
            int(equity * policy["stressed_loss_bps"] / BP),
            terms["daily_drawdown_usdt_cents"] - up(daily) - 1,
            terms["total_drawdown_usdt_cents"] - up(rolling) - 1,
        ),
        "gap_bps": risk["gap_bps"],
        "slippage_bps": risk["slippage_bps"],
        "buffer_cents": risk["buffer_cents"],
        "hold_seconds": terms["max_hold_seconds"],
    }


def evaluate_increment(terms, env, account, view, quantity, side, agent=None):
    equity = number(account["equity"]) * 100
    held = abs(number(account["quantity"])) * positive(view["markPrice"]) * 100
    book = {
        "equity_cents": equity,
        "held_cents": held,
        "quantity": account["quantity"],
        "free_cents": max(D(0), equity - held),
        "pending_cents": number(account["pending_gross"]) * 100,
        "reserved_cents": number(account["other_gross"]) * 100,
    }
    limits = dispatch_limits(
        terms,
        equity,
        number(account["daily_loss"]) * 100,
        number(account["rolling_drawdown"]) * 100,
    )
    pool = terms["experiment"]["policy"].get("pool")
    if pool:
        for k in ("gross_cents", "loss_cents"):
            limits[k] = min(limits[k], pool["sleeves"][agent][k])
    return size(limits, env, book, view, quantity, side)


def breached(terms, env, equity, drawdown, gross, agent=None, factor=None):
    if equity <= 0:
        return True
    balance = equity * 100
    limits = dispatch_limits(terms, balance, drawdown * 100, drawdown * 100)
    pool = terms["experiment"]["policy"].get("pool")
    if pool:
        if not factor:
            return True
        for k in ("gross_cents", "loss_cents"):
            limits[k] = min(limits[k], pool["sleeves"][agent][k] * factor // 10000)
    return bool(
        stress(
            limits,
            env,
            {
                "equity_cents": balance,
                "held_cents": 0,
                "pending_cents": 0,
                "reserved_cents": 0,
                "free_cents": balance,
            },
            gross * 100,
        )["vetoes"]
    )
