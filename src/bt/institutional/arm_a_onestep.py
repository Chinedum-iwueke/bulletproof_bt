"""One-Step Bybit evaluation, 2026-12-31. Pure transition shared with VM1."""

from datetime import datetime
from decimal import Decimal as D

DAY = 86400000
COHORT = "hyro_one_step"
OBJECTIVE = "Seek positive net profit each UTC day on the initial virtual balance within HyroTrader One-Step evaluation rules. Abstain when appropriate."
RULES = [
    "One-Step evaluation only. Seek daily profit after costs. No deadline, trade quota, mandatory stop or per-trade loss limit.",
    "Equity includes floating P&L, funding and fees. Daily floor is midnight UTC equity less 4% of initial capital. Absolute floor is 92% of initial capital.",
    "Target 10% of initial capital. Credit up to 4% of initial capital per UTC close day. Count losses fully. Excess profit stays in the book.",
    "Three distinct UTC days with a closed trade sized at least 5% of initial capital and absolute pre-fee result at least 1% of trade value.",
    "Close a trade within every 30 days. No top-ups, balance or API changes.",
    "Bybit USDT perpetuals only. No spot, options, EUR/USD, USDC or mixed margin products.",
    "All low-cap exposure including leverage combined at most 5% of starting capital. Treat unverified classifications as low-cap.",
    "Own strategy only. No martingale, copying, signals, cross-account hedging, latency, arbitrage, manipulated prices or demo exploits.",
    "No news-only profit strategies, stale data, feed or queue artefacts, fictitious liquidity, wash trades, manipulation, coordinated trading or attempts to game thresholds.",
    "No increasing stakes to recover losses. Size increases after a loss require review. No offsetting correlated baskets with related or third-party accounts.",
    "Operator review covers identity, jurisdiction, affiliations, account sharing, free trials, related accounts, external hedges, balance and key integrity, and any future strategy continuity.",
    "External review required for strategy ownership, related accounts, simulated fills and aggregate limits of $400k evaluation and $200k funded.",
]


def start_ms(terms):
    return int(datetime.fromisoformat(terms["start"]).timestamp() * 1000)


def initial(terms):
    return D(terms["total_drawdown_usdt_cents"]) / 8


def classification(terms, symbol, now):
    # Founder-pinned evidence in the signed mandate. Unknown or stale is never exempt.
    row = (terms["experiment"].get("classifications") or {}).get(symbol)
    if not row or not 0 <= now - row["observed_ms"] < DAY:
        return "unverified"
    if (
        row["market_cap_usd"] < 100000000
        or row["turnover_usd"] <= 5000000
        or row["innovation_zone"]
    ):
        return "low"
    return "standard"


def advance(terms, before, e):
    """Only fills change participation. Never reset breaches on a new UTC day."""
    capital = initial(terms)
    prior = before or {}
    x = dict(prior.get("one_step") or {})
    now = e["observed_ms"]
    day = now // DAY
    qty, delta = D(e["quantity"]), D(e["fill_quantity"])
    old = qty - delta
    mark = (e.get("valuation") or {}).get("mark")
    equity = capital + D(e["net"])
    if qty and mark:
        equity += qty * (D(mark) - D(e["entry"]))
    flags = list(x.get("breaches", []))
    if day != x.get("day"):
        if old and (
            day != x.get("day", -1) + 1
            or not mark
            or e["last_quote_ms"] // DAY != day
            or e["last_quote_ms"] % DAY > terms["max_quote_age_ms"]
        ):
            x["missing_midnight"] = True
        # First fresh boundary observation before any new fill.
        anchor = capital + D(prior.get("net", "0"))
        if old and mark:
            anchor += old * (D(mark) - D(prior["entry"])) - (
                D(e["funding"]) - D(prior["funding"])
            )
        x.update(day=day, anchor=str(anchor), daily="0", qualified=False)
    x["floor"] = str(D(x["anchor"]) - capital / 25)
    x["absolute"] = str(capital * D(".92"))
    x["equity"] = str(equity) if mark or not qty else None
    if now >= x.get("last_close", start_ms(terms)) + 30 * DAY:
        flags.append("inactivity")
    if x["equity"] is not None:
        if not x.get("missing_midnight") and equity < D(x["floor"]):
            flags.append("daily_loss")
        if equity < D(x["absolute"]):
            flags.append("maximum_loss")
        if qty and abs(qty) * D(mark) > capital / 20:
            category = classification(terms, e["listing"].split(":")[-1], now)
            if category == "low":
                flags.append("low_cap_exposure")
            if category == "unverified":
                x["classification_review"] = True
    if delta and old * delta >= 0:
        if not old:
            x.update(
                basis="0",
                opening_net=prior.get("net", "0"),
                opening_realized=prior.get("realized", "0"),
                opening=e["decision_id"],
            )
        x["basis"] = str(D(x["basis"]) + abs(delta) * D(e["fill_price"]))
    if delta and not qty:
        net = D(e["net"]) - D(x["opening_net"])
        gross = D(e["realized"]) - D(x["opening_realized"])
        size = D(x["basis"])
        qualifies = size >= capital / 20 and abs(gross) * 100 >= size
        cap = capital / 25
        daily = D(x["daily"])
        credit = D(x.get("credit", "0")) - min(cap, daily) + min(cap, daily + net)
        x.update(
            last_close=now,
            last_net=str(net),
            last_size=str(size),
            last_gross=str(gross),
            daily=str(daily + net),
            credit=str(credit),
            days=x.get("days", 0) + int(qualifies and not x["qualified"]),
            qualified=x["qualified"] or qualifies,
            last_qualifies=qualifies,
        )
    x["breaches"] = sorted(set(flags))
    return x


def block(terms, before, now, gross, equity, symbol):
    x = (before or {}).get("one_step", {})
    capital = initial(terms)
    if x.get("breaches") or x.get("missing_midnight") or x.get("classification_review"):
        return "one_step_review"
    if now >= x.get("last_close", start_ms(terms)) + 30 * DAY:
        return "one_step_inactive"
    if x.get("days", 0) >= 3 and D(x.get("credit", "0")) >= capital / 10:
        return "one_step_target_review"
    floor = D(x["floor"]) if x.get("day") == now // DAY else equity - capital / 25
    if equity < max(floor, capital * D(".92")):
        return "one_step_loss"
    category = classification(terms, symbol, now)
    if gross > capital / 20 and category != "standard":
        return "one_step_low_cap" if category == "low" else "one_step_unverified_cap"
    if D(x.get("last_net", "0")) < 0 and gross > D(x["last_size"]):
        return "one_step_martingale_review"
