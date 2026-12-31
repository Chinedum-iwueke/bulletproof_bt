"""Deterministic paper attribution. No decision, policy or order interface."""

import re
from decimal import Decimal as D
from decimal import localcontext

from .arm_a_execution import fill, require
from .receipt import digest

PREDICATE = re.compile(r"(mid|bid|ask|markPrice)\s*(>=|<=|>|<)\s*(\d+(?:\.\d+)?)")
PROBABILITY = re.compile(r"P\(mid up\)=(0(?:\.\d+)?|1(?:\.0+)?)")


def price(view):
    return (D(view["bid"]) + D(view["ask"])) / 2


def test_claim(text, point):
    match = PREDICATE.fullmatch(text.partition(" | ")[0].strip())
    if not match or not point:
        return None
    key, op, bound = match.groups()
    if key != "mid" and key not in point["view"]:
        return None
    value = price(point["view"]) if key == "mid" else D(point["view"][key])
    limit = D(bound)
    return {
        ">": value > limit,
        "<": value < limit,
        ">=": value >= limit,
        "<=": value <= limit,
    }[op]


def verdict(value):
    return "unknown" if value is None else "supported" if value else "contradicted"


def ledger(job):
    # Replay original fills first, then apply evidence-backed attribution overlays.
    state = {"quantity": "0", "entry": "0", "realized": "0", "fees": "0"}
    adjusted = state.copy()
    path = []
    prior = job.get("baseline") or {}
    fixes = {x["fill"]: x for x in job["corrections"]}
    portfolio = bool(job["events"] and job["events"][0].get("book"))
    original, corrected = {}, {}
    for e in job["events"]:
        ref = e["event_id"]
        require(
            digest({k: v for k, v in e.items() if k != "event_id"}) == ref
            and e["mode"] == "paper"
            and not e["order_rights"],
            "invalid execution",
        )
        require(e["previous"] == prior.get("event_id", "0" * 64), "missing execution")
        if portfolio:
            leg = e["listing"] + "/" + e["side"]
            if job.get("portfolio_leg") and job["portfolio_leg"] != leg:
                prior = e
                continue
            if not job.get("portfolio_leg"):
                for ledger, totals in ((original, state), (corrected, adjusted)):
                    totals.update(ledger.get(leg, dict(quantity="0", entry="0")))
        qty = D(e["fill_quantity"])
        revised = e | fixes.get(ref, {})
        if qty:
            for book, item in ((state, e), (adjusted, revised)):
                fill(book, qty, D(item["fill_price"]), D(item["fee"]))
        if portfolio and not job.get("portfolio_leg"):
            for ledger, totals in ((original, state), (corrected, adjusted)):
                ledger[leg] = {k: totals[k] for k in ("quantity", "entry")}
        for k in ("quantity", "entry", "realized", "fees"):
            if job.get("portfolio_leg") and k in ("fees", "realized"):
                continue
            require(
                D(state[k])
                + (
                    D((job.get("baseline") or {}).get(k, 0))
                    if k in ("fees", "realized")
                    else 0
                )
                == D(e[k]),
                "ledger mismatch",
            )
        require(
            D(e["net"]) == D(e["realized"]) - D(e["fees"]) - D(e["funding"]),
            "cost mismatch",
        )
        path.append(
            {
                "ms": e["observed_ms"],
                "event": ref,
                "quantity": e["quantity"],
                "entry": adjusted["entry"],
                "decision": e["decision_id"],
                "kind": e["kind"],
                "fill": revised["fill_price"] if qty else None,
                "fee": revised["fee"],
                "halt": e["halt"],
                "gross": adjusted["realized"],
                "fees": adjusted["fees"],
                "funding": (
                    (e["book"]["closed"] or e["book"]["legs"].get(leg, {})).get(
                        "funding", "0"
                    )
                    if job.get("portfolio_leg")
                    else e["funding"]
                ),
            }
        )
        prior = e
    return path


def assess(job, observations):
    with localcontext() as ctx:
        ctx.prec = 60
        return _assess(job, observations)


def _assess(j, observations):
    phase = j["phase"]
    path = ledger(j)
    unresolved = []
    net = None
    costs = None
    if phase in ("daily", "close") or (path and path[-1]["kind"] == "closed"):
        if phase != "daily":
            require(
                path
                and path[-1]["kind"] == "closed"
                and not D(path[-1]["quantity"])
                and any(p["fill"] for p in path),
                "unreconciled",
            )
        before = [p for p in path if p["ms"] < j["start"]]
        base = before[-1] if before else j.get("baseline") or {}
        if j.get("portfolio_leg"):
            base = {}
        last = path[-1] if path else base
        costs = {
            k: str(D(last.get(k, 0)) - D(base.get(k, 0)))
            for k in ("gross", "fees", "funding")
        }
        net = D(costs["gross"]) - D(costs["fees"]) - D(costs["funding"])
        path = [p for p in path if p["ms"] >= j["start"]]
    result = {
        "phase": phase,
        "position_path": path,
        "net_usdt": str(net) if net is not None else None,
        "costs": costs,
        "unresolved": unresolved,
        "fill_count": sum(p["fill"] is not None for p in path),
    }
    if phase == "daily":
        if D(last.get("quantity", 0)) or (
            j["events"] and j["events"][-1].get("book", {}).get("legs")
        ):
            unresolved.append("open exposure excluded from realized net")
        return result | {
            "decisions": j["counts"],
            "assessment": "realized portfolio only",
            "missed": "Intraday marks are separate from realized returns.",
            "alternative": "A flat day can reflect unavailable evidence or deliberate abstention.",
            "follow_up": "Compare decision coverage and net costs on the next reporting day.",
            "change_condition": "Recalculate on delayed fills or corrections.",
            "anomalies": [],
        }
    a = j["answer"]
    origin = price(j["snapshot"]["view"])
    start = j["start"]
    end = j["due"]
    points = sorted(
        [
            p
            for p in observations
            if p["listing"] == a["listing"]
            and p["revision"] == j["snapshot"]["revision"]
            and start < p["ms"] <= end
            and p["ms"] <= p["as_of"] <= end
            and p["as_of"] - p["ms"] <= j["age"]
        ],
        key=lambda p: (p["ms"], p["as_of"], p["frame"]),
    )
    terminal = points[-1] if points and end - points[-1]["ms"] <= j["age"] else None
    if not terminal:
        unresolved.append("missing terminal quote")
    if any(
        y - x > j["age"]
        for x, y in zip(
            [start] + [p["ms"] for p in points], [p["ms"] for p in points] + [end]
        )
    ):
        unresolved.append("sampled path has gaps")
    horizon = terminal if phase == "horizon" else None
    forecast = test_claim(a["forecast"], horizon)
    score = None
    prob = PROBABILITY.fullmatch(a["forecast"].partition(" | ")[0])
    if prob and horizon:
        score = str((D(prob[1]) - int(price(horizon["view"]) > origin)) ** 2)
    if phase == "horizon" and forecast is None and score is None:
        unresolved.append("forecast not scored")
    claims = []
    for text in a["assumptions"].split(";"):
        if not text.strip():
            continue
        outcome = test_claim(text, horizon)
        if outcome is None and phase == "horizon":
            unresolved.append(text.strip())
        claims.append(
            {
                "claim": text.strip(),
                "status": verdict(outcome),
                "frame": horizon["frame"] if horizon and outcome is not None else None,
            }
        )
    breach = next((p for p in points if test_claim(a["invalidation"], p)), None)
    if not breach and (
        not points or any(test_claim(a["invalidation"], p) is None for p in points)
    ):
        unresolved.append("invalidation unknown")
    side = 1 if a["opportunity"] == "long" else -1
    entry = next((p for p in path if p["fill"]), None)
    if entry:
        side = 1 if D(entry["quantity"]) > 0 else -1
    # A forecast keeps running after exit. Excursions stop when inventory is flat.
    moves = []
    index = 0
    for point in points:
        while index < len(path) and path[index]["ms"] <= point["ms"]:
            index += 1
        if entry:
            if not index or not D(path[index - 1]["quantity"]):
                continue
            basis = D(path[index - 1]["entry"])
        else:
            basis = origin
        moves.append(side * (price(point["view"]) - basis))
    if entry and not moves:
        unresolved.append("no in-position quote")
    errors = []
    if any(c["status"] == "contradicted" for c in claims):
        errors.append("false_premise")
    if forecast is False:
        errors.append("forecast_miss")
    if j["corrections"]:
        errors.append("corrected_execution")
    if (
        costs
        and D(costs["fees"]) + D(costs["funding"])
        > D(a["expected_cost_usdt_cents"]) / 100
    ):
        errors.append("cost_overrun")
    assessment = "inconclusive"
    if "false_premise" in errors or forecast is False:
        assessment = (
            "contradicted despite gain"
            if net is not None and net > 0
            else "contradicted"
        )
    elif forecast and claims and all(c["status"] == "supported" for c in claims):
        assessment = (
            "supported despite loss" if net is not None and net < 0 else "supported"
        )
    move = side * (price(horizon["view"]) - origin) if horizon else None
    missed = "No falsified premise established from this sample."
    if (
        move is not None
        and not entry
        and a.get("action") in ("hold", "abstain", "enter")
    ):
        missed = f"Unexecuted {a['opportunity']} move per unit was {move} before costs. Execution feasibility remains unknown."
    if errors:
        missed = (
            "Observed exceptions include "
            + ", ".join(errors)
            + ". Original objection: "
            + a["strongest_objection"]
        )
    return result | {
        "action": a.get("action"),
        "disposition": j.get("disposition", []),
        "assessment": assessment,
        "forecast": a["forecast"],
        "forecast_status": verdict(forecast),
        "brier": score,
        "claims": claims,
        "terminal_frame": terminal["frame"] if terminal else None,
        "price_path": [
            {"ms": p["ms"], "mid": str(price(p["view"])), "frame": p["frame"]}
            for p in points
        ],
        "favorable": str(max([D(0), *moves])) if moves else None,
        "adverse": str(min([D(0), *moves])) if moves else None,
        "first_observed_invalidation_ms": breach["ms"] - start if breach else None,
        "hypothetical_move_per_unit": str(move)
        if move is not None
        and not entry
        and not set(j.get("disposition", [])).intersection(
            {"partial", "filled", "closed"}
        )
        else None,
        "opportunity_status": "hypothetical only"
        if not entry
        and not set(j.get("disposition", [])).intersection(
            {"partial", "filled", "closed"}
        )
        else "execution linked",
        "anomalies": errors,
        "missed": missed,
        "alternative": a["alternative_explanation"],
        "luck": "possible favorable noise"
        if assessment == "contradicted despite gain"
        else "not established",
        "follow_up": f"Retest {a['forecast']} at {a['horizon_ms']} ms on the next independent sample with costs.",
        "change_condition": f"Reconsider on contrary evidence for {a['assumptions']} or a revised fill.",
    }
