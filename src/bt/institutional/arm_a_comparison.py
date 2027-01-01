"""ARM-A-008. Read-only comparison of prospective signals and reconciled paper evidence.

Markouts are hypothetical, fixed-notional, non-compounding observations.
Only the ARM-A-005 ledger contributes simulated fills.
"""

from collections import Counter
from decimal import Decimal as D
from decimal import localcontext
from itertools import combinations
from math import ceil

from .arm_a_execution import require
from .arm_a_reflection import PROBABILITY, ledger, price
from .receipt import digest

VERSION = "arm-a-008/v1"
HOUR = 3600000
DAY = 24 * HOUR
ROUTES = ("A", "cash", "rule", "B", "C")


def mean(values):
    return str(sum(values, D(0)) / len(values)) if values else None


def stats(rows):
    if not rows:
        return {"windows": 0, "net_usdt": None}
    pnl = [r["net"] for r in rows]
    peak = equity = draw = D(0)
    for value in pnl:
        equity += value
        peak = max(peak, equity)
        draw = max(draw, peak - equity)
    ordered = sorted(r["latency"] for r in rows)
    return {
        "p95_latency_ms": ordered[ceil(len(rows) * 0.95) - 1],
        "windows": len(rows),
        "net_usdt": str(equity),
        "drawdown_usdt": str(draw),
        "worst_usdt": str(min(pnl)),
        "worst_5pct_mean_usdt": mean(sorted(pnl)[: ceil(len(rows) / 20)]),
        "turnover_usdt": str(sum(r["turnover"] for r in rows)),
        "cost_usdt": str(sum(r["cost"] for r in rows)),
        "abstentions": sum(r["action"] == "abstain" for r in rows),
        "brier": mean([r["brier"] for r in rows if r["brier"] is not None]),
        "scored_forecasts": sum(r["brier"] is not None for r in rows),
        "mean_latency_ms": mean([r["latency"] for r in rows]),
    }


def pair(left, right):
    ids = sorted(left.keys() & right.keys())
    a, b = ([source[i] for i in ids] for source in (left, right))
    bets = [
        (x, y)
        for x, y in zip(a, b, strict=True)
        if x["side"] and y["side"] and x["listing"] == y["listing"]
    ]
    return {
        "overlap": len(ids),
        "left": stats(a),
        "right": stats(b),
        "delta_usdt": str(sum(x["net"] - y["net"] for x, y in zip(a, b, strict=True)))
        if ids
        else None,
        "same_listing_bets": len(bets),
        "same_direction": sum(x["side"] == y["side"] for x, y in bets),
        "opposite_direction": sum(x["side"] != y["side"] for x, y in bets),
        "windows_digest": digest(ids),
    }


def controls(market):
    # Strongest normalized top-of-book size imbalance. Lexicographic tie break.
    ranks = []
    for name, row in sorted(market.items()):
        bid, ask = (D(row["view"][k]) for k in ("bid_size", "ask_size"))
        require(min(bid, ask) > 0, "invalid depth")
        value = (bid - ask) / (bid + ask)
        ranks.append((name, value))
    listing, value = max(ranks, key=lambda pair: abs(pair[1]))
    side = 0 if abs(value) < D("0.2") else (1 if value > 0 else -1)

    def signal(direction):
        return {
            "action": "enter" if direction else "abstain",
            "listing": listing,
            "side": direction,
            "latency": 0,
            "probability_ppm": None,
        }

    return {"cash": signal(0), "rule": signal(side)}


def quote(samples, name, revision, target, age, after):
    eligible = [
        p
        for p in samples
        if p["listing"] == name
        and p["revision"] == revision
        and after < p["ms"] <= p["as_of"] <= target
        and target - p["ms"] <= age
    ]
    if not eligible:
        return None
    p = max(eligible, key=lambda p: (p["ms"], p["as_of"], p["frame"]))
    v = p["view"]
    require(
        D(v["ask"]) > D(v["bid"]) > 0 and min(D(v["ask_size"]), D(v["bid_size"])) > 0,
        "invalid quote",
    )
    return p


def first_after(samples, name, revision, target, age):
    eligible = [
        p
        for p in samples
        if p["listing"] == name
        and p["revision"] == revision
        and target <= p["ms"] <= p["as_of"] <= target + age
    ]
    if not eligible:
        return None
    p = min(eligible, key=lambda p: (p["as_of"], p["ms"], p["frame"]))
    return quote([p], name, revision, p["as_of"], age, target - 1)


def markout(plan, signal, quotes, origin):
    name = signal["listing"]
    side = signal["side"]
    require(
        name in quotes
        and side in (-1, 0, 1)
        and (signal["action"] == "enter") == bool(side),
        "unbound signal",
    )
    entry, exit_point = quotes[name]
    x, y = entry["view"], exit_point["view"]
    probability = signal.get("probability_ppm")
    score = None
    defined = PROBABILITY.fullmatch(signal.get("forecast", "").partition(" | ")[0])
    if defined:
        probability = D(defined[1]) * 1000000
    if probability is not None:
        require(0 <= probability <= 1000000, "probability")
        score = (
            D(probability) / 1000000 - int(price(y) > price(origin[name]["view"]))
        ) ** 2
    size = D(plan["notional_cents"]) / 100
    qty = size / price(x) if side else D(0)
    start, end = ("ask", "bid") if side > 0 else ("bid", "ask")
    gross = side * qty * (price(y) - price(x))
    touch = side * qty * (D(y[end]) - D(x[start]))
    turnover = qty * (D(x[start]) + D(y[end]))
    cost = (
        gross
        - touch
        + turnover * (D(plan["fee_ppm"]) / 1000000 + D(plan["impact_bps"]) / 10000)
    )
    return {
        "net": gross - cost,
        "cost": cost,
        "turnover": turnover,
        "side": side,
        "listing": name,
        "action": signal["action"],
        "latency": signal["latency"],
        "brier": score,
    }


def risk_path(plan, events, path):
    """Corrected equity on signed marks. Gaps never become safe time."""
    initial = D(plan["equity_cents"]) / 100
    peak = initial
    drawdown = D(0)
    last_close = D(0)
    losses = []
    leverage = []
    observed = near = unknown = liquidations = 0
    insolvent = False
    equity = initial
    for i, (event, row) in enumerate(zip(events, path, strict=True)):
        held = D(row["quantity"])
        pnl = D(row["gross"]) - D(row["fees"]) - D(row["funding"])
        liquidation = event["kind"] == "halt" and event["halt"] == "liquidation"
        liquidations += int(liquidation)
        book = event.get("book")
        if book and book["closed"]:
            losses.append(D(book["closed"]["net"]))
        if book and book["legs"]:
            due = events[i + 1]["observed_ms"] if i + 1 < len(events) else plan["as_of"]
            elapsed = max(0, due - row["ms"])
            stamp = min(
                book["marks"][v["listing"]]["stamp"] for v in book["legs"].values()
            )
            if book["uncertain"] or row["ms"] > stamp + plan["age_ms"]:
                unknown += elapsed
                equity = None
                continue
            duration = min(elapsed, max(0, stamp + plan["age_ms"] - row["ms"]))
            observed += duration
            unknown += elapsed - duration
            equity = initial + pnl + D(book["floating"])
            if equity > 0:
                leverage.append(D(book["gross"]) / equity)
            if equity <= D(book["maintenance"]) * D("1.2"):
                near += duration
        elif held:
            due = events[i + 1]["observed_ms"] if i + 1 < len(events) else plan["as_of"]
            elapsed = max(0, due - row["ms"])
            valuation = event.get("valuation")
            if not valuation:
                unknown += elapsed
                equity = None
                continue
            mark = D(valuation["mark"])
            rate = D(valuation["maintenance_rate"])
            require(mark > 0 and 0 < rate < 1, "invalid margin evidence")
            gross = abs(held) * mark
            equity = initial + pnl + held * (mark - D(row["entry"]))
            if equity > 0:
                leverage.append(gross / equity)
            duration = min(
                elapsed, max(0, event["last_quote_ms"] + plan["age_ms"] - row["ms"])
            )
            observed += duration
            unknown += elapsed - duration
            if equity <= gross * rate * D("1.2"):
                near += duration
        else:
            equity = initial + pnl
            if not book and row["kind"] == "closed":
                losses.append(pnl - last_close)
                last_close = pnl
        peak = max(peak, equity)
        drawdown = max(drawdown, peak - equity)
        insolvent |= equity <= 0
    return {
        "return_pct": str((equity - initial) * 100 / initial)
        if equity is not None and events
        else None,
        "marked_equity_usdt": str(equity) if equity is not None and events else None,
        "drawdown_usdt": str(drawdown) if events else None,
        "tail_5pct_usdt": mean(sorted(losses)[: ceil(len(losses) / 20)]),
        "peak_effective_leverage": str(max(leverage)) if leverage else None,
        "observed_position_ms": observed,
        "unknown_position_ms": unknown,
        "near_liquidation_ms": near if observed else None,
        "liquidations": liquidations,
        "insolvent": insolvent,
        "halt": events[-1]["halt"] if events else None,
    }


def match_window(plan, w, peers, signals, quotes, market):
    if "A" not in signals:
        return None
    trio = {"self_managed": signals["A"]}
    anchors = {"self_managed": w["anchor"]}
    for role, peer in peers.items():
        item = peer["signals"].get(str(w["slot"]))
        if not item or item["snapshot"] != w["snapshot"]:
            return None
        # Both execution marks must be usable on every participant's clock.
        earliest = item["deadline"] + plan["latency_ms"]
        latest = item["deadline"] + plan["execution_ms"]
        end = item["cutoff"] + plan["horizon_ms"]
        if any(
            not earliest <= x["ms"] <= x["as_of"] <= latest
            or not end - plan["age_ms"] <= y["ms"] <= y["as_of"] <= end
            for x, y in quotes.values()
        ):
            return None
        trio[role] = item["signal"]
        anchors[role] = item["anchor"]
    # Equal magnitude for a common price shock. Keep abstentions and vetoes
    # flat. Different risky instruments lack a common unit of risk here.
    if len({s["listing"] for s in trio.values() if s["side"]}) > 1:
        return None
    return {
        "slot": w["slot"],
        "anchors": anchors,
        "net": {
            k: str(markout(plan, s, quotes, market)["net"]) for k, s in trio.items()
        },
        "marks": {
            k: [x["ms"], x["as_of"], y["ms"], y["as_of"]]
            for k, (x, y) in quotes.items()
        },
    }


def control_result(plan, peers, matches):
    require(
        set(peers) == {"architect", "challenged"}
        and peers["architect"]["cohort"] == plan["parent"]
        and peers["challenged"]["cohort"] == plan["challenged_peer"],
        "unbound controls",
    )
    return {
        "simulated": True,
        "count": len(matches),
        "notional_cents": plan["notional_cents"],
        "net_usdt": {
            role: str(sum(D(m["net"][role]) for m in matches)) if matches else None
            for role in ("self_managed", "architect", "challenged")
        },
        "slots_digest": digest([m["slot"] for m in matches]),
    }


def account(data):
    events = data["events"]
    path = ledger({"events": events, "corrections": data["corrections"]})
    last = path[-1] if path else {}
    unresolved = bool(
        events
        and (
            events[-1].get("book", {}).get("legs")
            or D(events[-1]["quantity"])
            or D(events[-1]["remaining"])
            or events[-1]["protecting"]
        )
    )
    net = D(last.get("gross", 0)) - D(last.get("fees", 0)) - D(last.get("funding", 0))
    return {
        "risk": risk_path(data["plan"] | {"as_of": data["as_of"]}, events, path),
        "net_usdt": str(net) if path else None,
        "fees_usdt": last.get("fees"),
        "funding_usdt": last.get("funding"),
        "fills": sum(p["fill"] is not None for p in path),
        "closes": sum(p["kind"] == "closed" for p in path),
        "turnover_usdt": str(
            sum(
                abs(D(e["fill_quantity"])) * D(p["fill"])
                for e, p in zip(events, path, strict=True)
                if p["fill"]
            )
        ),
        "open_or_pending": unresolved,
        "corrected_fills": len(data["corrections"]),
    }


def challenge_summary(data, books, originals):
    """Intention-to-treat by immutable wake. Price failures as no exposure
    only for this operational contrast. Never add them to A's signal book.
    """
    if not data["plan"].get("challenge"):
        return None
    result = {"simulated": True}
    priced = books["cash"].keys()
    for group in ("self", "challenge"):
        cases = {
            w["slot"]: w["audit"]
            for w in data["windows"]
            if w["audit"]["group"] == group
        }
        ids = sorted(cases.keys() & priced)
        valid = [books["A"][i] for i in ids if i in books["A"]]
        net = sum((v["net"] for v in valid), D(0))
        result[group] = {
            "assigned": len(cases),
            "unpriced": len(cases) - len(ids),
            "assistance": dict(
                Counter("+".join(c.get("seats", [])) or group for c in cases.values())
            ),
            "known_calls": sum(c.get("actual_calls") or 0 for c in cases.values()),
            "unknown_usage": sum(c.get("actual_calls") is None for c in cases.values()),
            "findings_cited": sum(c.get("used_findings", 0) for c in cases.values()),
            "directional_agreement": dict(
                Counter(
                    str(v) for c in cases.values() for v in (c.get("agreement") or [])
                )
            ),
            "participated": sum(
                bool(v.get("net") or v.get("action") in ("enter", "resize", "exit"))
                for v in valid
            ),
            "slots_digest": digest(sorted(cases)),
            "priced": len(ids),
            "no_signal": len(ids) - len(valid),
            "net_usdt": str(net) if ids else None,
            "mean_usdt": str(net / len(ids)) if ids else None,
            "vetoes": sum(v["action"] == "veto" for v in valid),
            "outcomes": dict(Counter(c["outcome"] for c in cases.values())),
            "mean_latency_ms": mean(
                [c["latency"] for c in cases.values() if "latency" in c]
            ),
            "reserved_cents": sum(c["reserved_cents"] for c in cases.values()),
        }
    cases = [w["audit"] for w in data["windows"] if w["audit"]["group"] == "challenge"]
    selected = result["challenge"]
    selected.update(
        review_ms=mean([c["review_ms"] for c in cases if "review_ms" in c]),
        extra_reserved_cents=sum(
            c["reserved_cents"]
            * c.get("review_calls", 2)
            // (1 + c.get("review_calls", 2))
            for c in cases
        ),
        revisions=sum(c.get("disposition") == "revise" for c in cases),
        maintained=sum(c.get("disposition") == "maintain" for c in cases),
        none_supported=sum(c.get("finding") == "none_supported" for c in cases),
        unsupported_citations=sum(
            c.get("finding") == "objection" and c.get("citation_valid") is False
            for c in cases
        ),
    )
    a, b = selected["mean_usdt"], result["self"]["mean_usdt"]
    result["difference_per_window_usdt"] = (
        str(D(a) - D(b)) if a is not None and b is not None else None
    )
    # Same UTC-day contrasts account for within-day dependence. No inference
    # on a single day or without both assignments in each included day.
    blocks = {}
    for w in data["windows"]:
        i = w["slot"]
        if i not in priced or "cutoff" not in w:
            continue
        group = w["audit"]["group"]
        blocks.setdefault(w["cutoff"] // DAY, {}).setdefault(group, []).append(
            D(books["A"].get(i, {}).get("net", 0))
        )
    changes = [
        D(mean(v["challenge"])) - D(mean(v["self"]))
        for v in blocks.values()
        if v.get("challenge") and v.get("self")
    ]
    count = len(changes)
    se = None
    if count >= 2:
        avg = D(mean(changes))
        se = str((sum((v - avg) ** 2 for v in changes) / (count * (count - 1))).sqrt())
    result["paired_days"] = dict(
        n=count,
        mean_net_delta=mean(changes),
        standard_error=se,
        assumption="independent UTC days, equal weight, descriptive only",
    )
    costs = (data["operations"] or {}).get("challenge_evidence")
    result["after_inference_usdt"] = None
    if costs and a is not None and b is not None:
        for group in ("self", "challenge"):
            values = result[group]
            cost = D(costs[group + "_cost_micro_usdt"]) / 1000000
            values["inference_usdt"] = str(cost)
            values["mean_after_inference_usdt"] = str(
                (D(values["net_usdt"]) - cost) / values["priced"]
            )
        result["after_inference_usdt"] = str(
            D(selected["mean_after_inference_usdt"])
            - D(result["self"]["mean_after_inference_usdt"])
        )
    # Same-slot what-if, excluding independent vetoes and incomplete reviews.
    pairs = [
        (orig["net"], books["A"][i]["net"])
        for i, orig in sorted(originals.items())
        if i in books["A"] and books["A"][i]["action"] != "veto"
    ]

    def total(values):
        return str(sum(values, D(0))) if pairs else None

    result["alternatives"] = {
        "pairs": len(pairs),
        "avoided_loss_usdt": total(max(0, min(y, 0) - min(x, 0)) for x, y in pairs),
        "missed_gain_usdt": total(max(0, max(x, 0) - max(y, 0)) for x, y in pairs),
        "net_change_usdt": total(y - x for x, y in pairs),
    }
    return result


def evaluate(data, read_points):
    with localcontext() as ctx:
        ctx.prec = 60
        return _evaluate(data, read_points)


def _evaluate(data, read_points):
    p = data["plan"]
    require(
        p["version"] == VERSION
        and p["end"] - p["start"] == 30 * DAY
        and p["scoring"] == "hourly-touch-v1",
        "unrecognized protocol",
    )
    require(
        0 < p["notional_cents"] <= p["exposure_cents"] <= p["equity_cents"]
        and 0 < p["latency_ms"] < p["horizon_ms"] <= HOUR // 2,
        "envelope",
    )
    books = {name: {} for name in ROUTES}
    originals = {}
    skipped = Counter()
    evidence = []
    matches = []
    seen = set()
    require(
        data["cohort"] == digest(p) and p["start"] <= data["as_of"] <= p["end"],
        "invalid registration",
    )
    matured = min(720, max(0, (data["as_of"] - p["start"]) // HOUR))
    for w in sorted(data["windows"], key=lambda x: x["slot"]):
        i = w["slot"]
        start = p["start"] + i * HOUR
        t = w["cutoff"]
        require(
            0 <= i < matured and i not in seen and start <= t < start + 300000,
            "duplicate or out-of-window cutoff",
        )
        seen.add(i)
        entry = w["deadline"] + p["latency_ms"]
        end = t + p["horizon_ms"]
        require(
            t < w["deadline"] <= t + p["reasoning_ms"] and entry < end <= data["as_of"],
            "invalid timing",
        )
        market = {r["listing"]: r for r in w["market"]}
        if (
            len(market) != len(w["market"])
            or sorted(market) != p["universe"]
            or any(
                not {"bid", "ask", "bid_size", "ask_size"} <= r["view"].keys()
                or not 0 <= t - r["exchange_time"] <= p["age_ms"]
                for r in market.values()
            )
        ):
            skipped["incomplete_snapshot"] += 1
            continue
        # Avoid funding assumptions by excluding any UTC hour boundary.
        if entry // HOUR != end // HOUR:
            skipped["funding_boundary"] += 1
            continue
        quotes = {}
        for name, r in market.items():
            allowance = p["execution_ms"] - p["latency_ms"]
            points = list(read_points(name, entry, entry + allowance))
            points.extend(read_points(name, end - p["age_ms"], end))
            quotes[name] = (
                first_after(points, name, r["revision"], entry, allowance),
                quote(
                    points, name, r["revision"], end, p["age_ms"], entry + p["age_ms"]
                ),
            )
        if any(not x or not y for x, y in quotes.values()):
            skipped["missing_quote"] += 1
            continue
        if any(
            D(v["view"][side + "_size"]) * price(v["view"]) * 100 < p["notional_cents"]
            for q in quotes.values()
            for v in q
            for side in ("bid", "ask")
        ):
            skipped["thin_depth"] += 1
            continue
        if any(
            abs(price(q[0]["view"]) - price(market[name]["view"])) * 10000
            > p["max_drift_bps"] * price(market[name]["view"])
            for name, q in quotes.items()
        ):
            skipped["drift"] += 1
            continue
        signals = controls(market)
        for route, s in w["signals"].items():
            require(route in ("A", "B", "C"), "unknown arm")
            if route != "A":
                source = p["sources"].get(route)
                require(
                    source
                    and s["candidate"] == source["candidate"]
                    and source["start"] <= t
                    and end <= source["end"],
                    "outside prospective overlap",
                )
            if not 0 <= s["latency"] <= w["deadline"] - t:
                skipped[route + "_late"] += 1
                continue
            signals[route] = s
        for route, s in signals.items():
            books[route][i] = markout(p, s, quotes, market)
        if p.get("challenge"):
            audit = w["audit"]
            if (
                audit["group"] == "challenge"
                and audit.get("original")
                and audit.get("disposition")
            ):
                originals[i] = markout(p, audit["original"], quotes, market)
        match = None
        if p.get("challenged_peer"):
            match = match_window(p, w, data["peers"], signals, quotes, market)
            if match:
                matches.append(match)
        evidence.append(
            {
                **({"match": match} if match else {}),
                "slot": i,
                "anchor": w["anchor"],
                "frames": {k: [v["frame"] for v in q] for k, q in quotes.items()},
                "routes": sorted(signals),
            }
        )
    skipped["no_eligible_anchor"] = matured - len(seen)
    actual = account(data)
    blockers = []
    control = None
    if p.get("challenged_peer"):
        control = control_result(p, data["peers"], matches)
        if len(matches) * 100 < 720 * p["minimum_coverage_pct"]:
            blockers.append("insufficient_matched_risk")
        if any(peer["failed"] for peer in data["peers"].values()):
            blockers.append("failed_control_peer")
    if actual["risk"]["insolvent"]:
        blockers.append("insolvent")
    if actual["risk"]["liquidations"]:
        blockers.append("liquidation")
    if actual["risk"]["unknown_position_ms"]:
        blockers.append("margin_evidence_gap")
    challenge = challenge_summary(data, books, originals)
    if challenge and challenge["difference_per_window_usdt"] is None:
        blockers.append("missing_challenge_group")
    if challenge and not (data["operations"] or {}).get("challenge_evidence"):
        blockers.append("missing_challenge_evidence")
    if matured != 720:
        blockers.append("window_open")
    if actual["open_or_pending"]:
        blockers.append("unreconciled_position")
    if len(books["A"]) * 100 < 720 * p["minimum_coverage_pct"]:
        blockers.append("insufficient_coverage")
    if data["diagnostics"]["outcomes"].get("protocol_mismatch"):
        blockers.append("protocol_mismatch")
    for route in p["sources"]:
        if not books["A"].keys() & books[route].keys():
            blockers.append(route + "_no_overlap")
    if data["failures"]:
        blockers.append("failed_variant")
    if data["operations"] is None:
        blockers.append("operational_evidence_missing")
    else:
        ops = data["operations"]
        if any(
            v["operator_seconds"] is None or v["spend_cents"] is None
            for v in ops["effort"].values()
        ):
            blockers.append("missing_effort")
        if (
            not ops["reconciled"]
            or not ops["shutdown_tested"]
            or ops["unauthorized_orders"]
            or ops["violations"]
        ):
            blockers.append("operational_gate")
    return {
        "version": VERSION,
        "input_digest": digest(data),
        "cohort": data["cohort"],
        "as_of": data["as_of"],
        "expected": 720,
        "matured": matured,
        "skipped": dict(skipped),
        "paper_account": actual,
        "control": control,
        "challenge": challenge,
        "hypothetical": {
            name: stats(list(rows.values()))
            | {"coverage_pct": str(D(len(rows)) * 100 / matured) if matured else None}
            for name, rows in books.items()
        },
        "pairs": {
            a + "-" + b: pair(books[a], books[b]) for a, b in combinations(ROUTES, 2)
        },
        "windows": evidence,
        "operations": data["operations"],
        "diagnostics": data["diagnostics"],
        "failures": data["failures"],
        "blockers": blockers,
        "expansion_authorized": False,
        "order_rights": False,
    }
