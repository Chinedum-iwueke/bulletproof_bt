"""Versioned cross-margin paper ledger. Pure functions shared by VM1 and VM2."""

from decimal import Decimal as D, localcontext
from .arm_a_onestep import DAY, classification as classification, start_ms

BINDING = (
    "episode",
    "intent_id",
    "decision_id",
    "risk",
    "order_digest",
    "limit",
    "expires_ms",
    "eligible_ms",
)
ZERO = D(0)


def key(listing, side):
    return listing + "/" + side


def legs(s):
    return (s or {}).get("book", {}).get("legs", {})


def select_leg(state, listing, side):
    leg = legs(state).get(key(listing, side), {})
    return dict(
        state,
        last_quote_ms=(
            state.get("last_quote_ms", 0)
            if state.get("listing") == listing
            else state.get("book", {}).get("marks", {}).get(listing, {}).get("stamp", 0)
        ),
        listing=listing,
        side=side,
        quantity=leg.get("quantity", "0"),
        entry=leg.get("entry", "0"),
        opened_ms=leg.get("opened_ms", 0),
    )


def value(positions, marks, leverage):
    gross = net = pnl = initial = maintenance = low = unknown = ZERO
    per = {}
    for leg in positions.values():
        name = leg["listing"]
        q = D(leg["quantity"])
        m = marks[name]
        price = D(m["mark"])
        amount = q * price
        gross += abs(amount)
        net += amount
        pnl += q * (price - D(leg["entry"]))
        per[name] = per.get(name, ZERO) + abs(amount)
        if m["category"] == "low":
            low += abs(amount)
        if m["category"] == "unverified":
            unknown += abs(amount)
    tier_ok = True
    for name, n in per.items():
        m = marks[name]
        tier = next((t for t in m["tiers"] if n <= D(t["notional_cap"])), None)
        if not tier or leverage > D(tier["maximum_leverage"]):
            tier_ok = False
        tier = tier or m["tiers"][-1]
        fee = n * D(m["fee"])
        initial += n / leverage + fee
        maintenance += (
            max(
                ZERO,
                n * D(tier["maintenance_margin_rate"]) - D(tier["maintenance_amount"]),
            )
            + fee
        )
    return dict(
        gross=str(gross),
        net_exposure=str(net),
        floating=str(pnl),
        initial=str(initial),
        maintenance=str(maintenance),
        low=str(low),
        unknown=str(unknown),
        tier_ok=tier_ok,
    )


def transition(terms, capital, before, e, marks):
    """Rebuild all amounts from prior legs and one fill. Never net away opposing risk."""
    with localcontext() as ctx:
        ctx.prec = 60
        return _transition(terms, D(capital), before or {}, e, marks)


def _transition(t, cash, prior, e, marks):
    risk = t["paper_risk"]
    lev = risk["leverage"]
    now = e["observed_ms"]
    old = prior.get("book", {})
    positions = {k: dict(v) for k, v in legs(prior).items()}
    costs = D(prior.get("funding", "0"))
    missing = False
    for k, v in positions.items():
        m = marks[v["listing"]]
        interval = m["period"]
        count = now // interval - v["funded_ms"] // interval
        if count and m["stamp"] // interval == now // interval:
            # First observed public rate at settlement is a paper proxy.
            amount = D(v["quantity"]) * D(m["mark"]) * D(m["rate"])
            if count > 1:
                missing = True
                amount += (
                    abs(D(v["quantity"])) * D(m["mark"]) * D(m["cap"]) * (count - 1)
                )
            costs += amount
            v.update(funding=str(D(v["funding"]) + amount), funded_ms=now)
    account = value(positions, marks, lev)
    opening_equity = (
        cash
        + D(prior.get("realized", "0"))
        - D(prior.get("fees", "0"))
        - costs
        + D(account["floating"])
    )
    day = now // DAY
    reset = day != old.get("day")
    anchor = opening_equity if reset else D(old["anchor"])
    uncertain = old.get("uncertain", False) or missing
    if (
        reset
        and positions
        and (
            day != old["day"] + 1
            or any(
                not 0
                <= marks[v["listing"]]["stamp"] - day * DAY
                <= t["max_quote_age_ms"]
                for v in positions.values()
            )
        )
    ):
        uncertain = True
    name = e["listing"]
    side = e["side"]
    ident = key(name, side)
    delta = D(e["fill_quantity"])
    prior_leg = positions.get(ident, {})
    q = D(prior_leg.get("quantity", "0"))
    qty = q + delta
    entry = D(prior_leg.get("entry", "0"))
    price = D(e["fill_price"])
    realized = ZERO
    closed = None
    if qty != D(e["quantity"]) or (qty and (qty > 0) != (side == "long")):
        raise ValueError("leg mismatch")
    if delta:
        if delta * q < 0:
            realized = -delta * (price - entry)
        else:
            entry = (q * entry + delta * price) / qty
        leg = prior_leg or dict(
            listing=name,
            side=side,
            opening=e["decision_id"],
            opened_ms=now,
            funded_ms=now,
            basis="0",
            funding="0",
            fees="0",
            realized="0",
        )
        leg.update(
            quantity=str(qty),
            entry=str(entry),
            fees=str(D(leg["fees"]) + D(e["fee"])),
            realized=str(D(leg["realized"]) + realized),
            binding={k: e[k] for k in BINDING},
        )
        if delta * q >= 0:
            leg["basis"] = str(D(leg["basis"]) + abs(delta) * price)
        if qty:
            positions[ident] = leg
        else:
            closed = positions.pop(ident)
            closed["net"] = str(
                D(closed["realized"]) - D(closed["fees"]) - D(closed["funding"])
            )
    if (
        D(e["entry"]) != (entry if qty else ZERO)
        or D(e["realized"]) != D(prior.get("realized", "0")) + realized
    ):
        raise ValueError("leg accounting")
    totals = value(positions, marks, lev)
    equity = cash + D(e["realized"]) - D(e["fees"]) - costs + D(totals["floating"])
    return dict(
        legs=positions,
        closed=closed,
        marks=marks,
        leverage=lev,
        day=day,
        anchor=str(anchor),
        uncertain=uncertain,
        funding=str(costs),
        equity=str(equity),
        available=str(equity - D(totals["initial"])),
        **totals,
    )


def gate(t, cash, book, previous, now, *, increase):
    policy = t["experiment"]["positions"]
    risk = t["paper_risk"]
    equity = D(book["equity"])
    if equity <= D(book["maintenance"]):
        return "liquidation"
    if book["uncertain"]:
        return "settlement_gap"
    if not book["tier_ok"]:
        return "venue_tier"
    if t["experiment"]["cohort"] == "hyro_one_step":
        x = previous.get("one_step", {})
        if x.get("breaches") or equity < max(
            cash * D(".92"), D(book["anchor"]) - cash / 25
        ):
            return "one_step_loss"
        if now >= x.get("last_close", start_ms(t)) + 30 * DAY:
            return "one_step_inactive"
        if D(book["low"]) > cash / 20:
            return "one_step_low_cap"
        if D(book["low"]) + D(book["unknown"]) > cash / 20:
            return "one_step_unverified_cap"
        if increase and x.get("days", 0) >= 3 and D(x.get("credit", 0)) >= cash / 10:
            return "one_step_target_review"
        if (
            increase
            and D(x.get("last_net", 0)) < 0
            and any(
                D(v["basis"]) > D(x["last_size"])
                for k, v in book["legs"].items()
                if D(v["basis"]) > D(legs(previous).get(k, {}).get("basis", 0))
            )
        ):
            return "one_step_martingale_review"
    elif t["experiment"]["cohort"] != "self_managed":
        if (D(book["anchor"]) - equity) * 100 >= t["daily_drawdown_usdt_cents"] or (
            cash + max(D(previous.get("peak", 0)), equity - cash) - equity
        ) * 100 >= t["total_drawdown_usdt_cents"]:
            return "loss"
    if not increase:
        return None
    if len(book["legs"]) > policy["max_legs"]:
        return "position_limit"
    if policy["mode"] == "one_way" and len(
        {v["listing"] for v in book["legs"].values()}
    ) < len(book["legs"]):
        return "opposite_position"
    if D(book["available"]) < 0:
        return "initial_margin"
    if D(book["gross"]) * 100 > min(
        t["max_exposure_usdt_cents"], risk["gross_cents"], risk["cluster_cents"]
    ):
        return "gross_limit"
    if abs(D(book["net_exposure"])) * 100 > risk["net_cents"]:
        return "net_limit"
    return None


def evaluation(t, cash, prior, e):
    book = e["book"]
    day = book["day"]
    x = dict((prior or {}).get("one_step", {}))
    if x.get("day") != day:
        x.update(day=day, daily="0", qualified=False)
    flags = set(x.get("breaches", []))
    x.update(
        anchor=book["anchor"],
        floor=str(D(book["anchor"]) - cash / 25),
        absolute=str(cash * D(".92")),
        equity=book["equity"],
    )
    if book["uncertain"]:
        x["missing_midnight"] = True
    if not book["uncertain"] and D(x["equity"]) < D(x["floor"]):
        flags.add("daily_loss")
    if D(x["equity"]) < D(x["absolute"]):
        flags.add("maximum_loss")
    if D(book["low"]) > cash / 20:
        flags.add("low_cap_exposure")
    elif D(book["low"]) + D(book["unknown"]) > cash / 20:
        x["classification_review"] = True
    if e["observed_ms"] >= x.get("last_close", start_ms(t)) + 30 * DAY:
        flags.add("inactivity")
    x["breaches"] = sorted(flags)
    leg = book["closed"] or book["legs"].get(key(e["listing"], e["side"]))
    if leg:
        x["opening"] = leg["opening"]
    if book["closed"]:
        size = D(leg["basis"])
        qualifies = size >= cash / 20 and abs(D(leg["realized"])) * 100 >= size
        daily = D(x["daily"])
        net = D(leg["net"])
        credit = (
            D(x.get("credit", 0)) - min(daily, cash / 25) + min(daily + net, cash / 25)
        )
        x.update(
            credit=str(credit),
            daily=str(daily + net),
            last_size=str(size),
            last_net=str(net),
            last_gross=leg["realized"],
            last_close=e["observed_ms"],
            last_qualifies=qualifies,
            days=x.get("days", 0) + int(qualifies and not x["qualified"]),
            qualified=x["qualified"] or qualifies,
        )
    return x
