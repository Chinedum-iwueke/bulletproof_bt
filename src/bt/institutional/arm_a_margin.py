"""Build cross-margin snapshots exclusively from verified public frames."""

from decimal import Decimal as D
from .arm_a_qualification import member, positive, number
from .arm_a_portfolio import ZERO, classification, legs, select_leg, transition, gate
from .receipt import digest


def prices(t, env, state, frame, now, extra=()):
    names = set(extra) | {v["listing"] for v in legs(state).values()}
    marks = {}
    for name in names:
        sym = name.split(":")[-1]
        spec = member(env, sym)
        (row,) = [r for r in frame["rows"] if r["listing_id"] == name]
        q = row["quote"]
        v = q["view"]
        time = q["exchange_time"]
        prior = (state or {}).get("book", {}).get("marks", {}).get(name, {})
        if not (
            row["state"] == "fresh"
            and row["stream"] == "subscribed"
            and row["status"] == "Trading"
            and row["revision"] == digest(spec["listing"])
            and set(frame["inventory"].values()) == {"ok"}
            and prior.get("stamp", 0)
            <= time
            <= q["receive_time"]
            <= frame["as_of"]
            <= now
            and now - time <= t["max_quote_age_ms"]
            and abs(number(v["fundingRate"])) <= positive(spec["funding_cap"])
            and positive(v["markPrice"])
            and positive(v["bid"]) < positive(v["ask"])
        ):
            raise ValueError("stale_position")
        marks[name] = dict(
            mark=v["markPrice"],
            stamp=time,
            rate=v["fundingRate"],
            cap=spec["funding_cap"],
            period=int(positive(spec["funding_interval_hours"]) * 3600000),
            tiers=spec["tiers"],
            fee=spec["fee_rate"],
            category=classification(t, sym, now),
        )
    return marks


def simulate(terms, cash, state, marks, listing, side, now, delta=D(0), price=D(0)):
    from .arm_a_execution import fill

    base = state or dict(realized="0", fees="0")
    event = select_leg(base, listing, side)
    fee = abs(delta) * price * D(marks[listing]["fee"]) if delta else D(0)
    if delta:
        from .arm_a_portfolio import BINDING

        for k in BINDING + ("decision_id",):
            event.setdefault(k, None)
        fill(event, delta, price, fee)
    event.update(
        observed_ms=now, fill_quantity=str(delta), fill_price=str(price), fee=str(fee)
    )
    return transition(terms, cash, base, event, marks)


def assess(terms, cash, state, marks, name, side, now, delta, price):
    prior = state or {}
    current = simulate(terms, cash, state, marks, name, side, now)
    projected = simulate(terms, cash, state, marks, name, side, now, delta, price)
    reason = gate(terms, cash, current, prior, now, increase=False) or gate(
        terms, cash, projected, prior, now, increase=True
    )
    if terms["experiment"]["cohort"] not in ("self_managed", "hyro_one_step"):
        r = terms["paper_risk"]
        stress = D(projected["gross"]) * (r["gap_bps"] + r["slippage_bps"]) / 10000
        for v in projected["legs"].values():
            mark = marks[v["listing"]]
            stress += (
                abs(D(v["quantity"]))
                * D(mark["mark"])
                * (D(mark["fee"]) + D(mark["cap"]))
            )
        equity = D(projected["equity"])
        daily = max(ZERO, D(projected["anchor"]) - equity)
        rolling = max(ZERO, cash + D(prior.get("peak", 0)) - equity)
        if (
            (daily + stress) * 100 >= terms["daily_drawdown_usdt_cents"]
            or (rolling + stress) * 100 >= terms["total_drawdown_usdt_cents"]
            or stress * 100 > r["loss_cents"]
            or D(projected["equity"]) - D(projected["maintenance"]) - stress
            < D(r["buffer_cents"]) / 100
        ):
            reason = reason or "loss_budget"
    return reason, projected


def policy_breach(t, environment, book, previous, cash, agent, factor):
    from . import arm_risk

    if not arm_risk.managed(t):
        return False
    equity = D(book["equity"])
    draw = max(ZERO, cash + D(previous["peak"]) - equity, D(book["anchor"]) - equity)
    # Test the entire aggregate against every represented stress regime.
    return any(
        arm_risk.breached(
            t,
            member(environment, v["listing"].split(":")[-1]),
            equity,
            draw,
            D(book["gross"]),
            agent,
            factor,
        )
        for v in book["legs"].values()
    )
