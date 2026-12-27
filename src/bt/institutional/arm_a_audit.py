"""Read-only adversarial replay. No model, strategy update or execution client."""

from collections import defaultdict
from decimal import Decimal as D
from decimal import localcontext
from itertools import combinations

from .arm_a_execution import require
from .arm_a_reflection import PROBABILITY, assess, ledger, price, test_claim, verdict
from .receipt import digest

VERSION = "arm-a-008b/v1"
TESTS = {
    "forecast_miss": "Compare forecast error against a frozen no-change prediction on new observations.",
    "false_premise": "Repeat the premise test on independent quotes before relying on that signal.",
    "cost_overrun": "Compare predicted fees and funding with later reconciled charges by regime.",
    "outcome_bias_check": "Blind reviewers to P&L and compare their evidence ratings before revealing outcomes.",
    "reflection_conflict": "Reconcile future reflections against independently replayed evidence before reuse.",
    "invalidation_observed": "Test whether the recorded invalidation predicts later adverse movement after costs.",
}


def relation(rows):
    result = {
        "n": len(rows),
        "episodes": [r[0] for r in rows],
        "beta": None,
        "correlation": None,
    }
    if len(rows) < 3:
        return result
    xs, ys = zip(*[(x, y) for _, x, y in rows], strict=True)
    xbar, ybar = sum(xs) / len(xs), sum(ys) / len(ys)
    xx = sum((v - xbar) ** 2 for v in xs)
    yy = sum((v - ybar) ** 2 for v in ys)
    xy = sum((x - xbar) * (y - ybar) for x, y in zip(xs, ys, strict=True))
    if xx:
        result["beta"] = str(xy / xx)
    if xx and yy:
        result["correlation"] = str(xy / (xx * yy).sqrt())
    return result


def observation(read, name, stamp, age):
    points = read(name, stamp - age, stamp)
    return max(
        (
            p
            for p in points
            if p["listing"] == name and stamp - age <= p["ms"] <= p["as_of"] <= stamp
        ),
        key=lambda p: (p["ms"], p["as_of"], p["frame"]),
        default=None,
    )


def replay(case, read):
    j = case["job"]
    a = j["answer"]
    name = a["listing"]
    start, end = j["start"], j["due"]
    points = list(read(name, start, end))
    report = assess(j, points)
    reflected = case["reflection"]
    require(
        report["terminal_frame"]
        and report["terminal_frame"] == reflected["terminal_frame"],
        "unreconciled terminal",
    )
    terminal = next(
        p
        for p in points
        if p["frame"] == report["terminal_frame"]
        and p["listing"] == name
        and p["revision"] == j["snapshot"]["revision"]
        and start < p["ms"] <= p["as_of"] <= end
    )
    debate = case["debate"] or {}
    original = debate.get("original", a)
    require(
        original["listing"] == name
        and j["snapshot"]["exchange_time"] <= start <= case["finished"] <= end,
        "invalid cutoff",
    )
    forecast = verdict(test_claim(original["forecast"], terminal))
    prob = PROBABILITY.fullmatch(original["forecast"].partition(" | ")[0])
    probability = D(prob[1]) if prob else None
    up = int(price(terminal["view"]) > price(j["snapshot"]["view"]))
    errors = set(report["anomalies"]) & TESTS.keys()
    if forecast == "contradicted":
        errors.add("forecast_miss")
    conflict = any(
        report[k] != reflected[k]
        for k in (
            "forecast",
            "forecast_status",
            "assessment",
            "claims",
            "brier",
            "first_observed_invalidation_ms",
            "anomalies",
        )
    )
    if conflict:
        errors.add("reflection_conflict")
    # Score an explicit invalidation independently of the later narrative.
    breach = next(
        (
            p["ms"]
            for p in sorted(points, key=lambda p: p["ms"])
            if p["listing"] == name
            and p["revision"] == j["snapshot"]["revision"]
            and start < p["ms"] <= p["as_of"] <= end
            and p["as_of"] - p["ms"] <= j["age"]
            and test_claim(original["invalidation"], p)
        ),
        None,
    )
    if breach:
        errors.add("invalidation_observed")
    close = case["close"]
    net = None
    if close:
        closed = assess(close["job"], [])
        require(
            closed["net_usdt"]
            == close["report"]["net_usdt"]
            == report["net_usdt"]
            == reflected["net_usdt"],
            "unreconciled close",
        )
        net = D(closed["net_usdt"])
        if (net > 0 and ("forecast_miss" in errors or "false_premise" in errors)) or (
            net < 0 and forecast == "supported"
        ):
            errors.add("outcome_bias_check")
    review = debate.get("review")
    return {
        "episode": case["episode"],
        "regime": case["regime"],
        "decision": j["decision_id"],
        "assessment": case["assessment"],
        "close_assessment": close["assessment"] if close else None,
        "listing": name,
        "start": start,
        "end": end,
        "snapshot": j["evidence"][0],
        "terminal": terminal["frame"],
        "forced": case["forced"],
        "forecast": original["forecast"],
        "original_status": forecast,
        "final_status": report["forecast_status"],
        "objection": original["strongest_objection"],
        "objection_status": verdict(
            test_claim(original["strongest_objection"], terminal)
        ),
        "critic_status": verdict(test_claim(review["explanation"], terminal))
        if review and review["finding"] == "objection"
        else None,
        "premise_scored": bool(report["claims"])
        and all(x["status"] != "unknown" for x in report["claims"]),
        "reflection_conflict": conflict,
        "critic": review,
        "invalidation": original["invalidation"],
        "breach_ms": breach,
        "reflection": reflected["assessment"],
        "review": case["review"],
        "probability": str(probability) if probability is not None else None,
        "up": up,
        "brier": str((probability - up) ** 2) if probability is not None else None,
        "errors": sorted(errors),
        "net_usdt": str(net) if net is not None else None,
        "hypothetical_move": report["hypothetical_move_per_unit"]
        if not close
        else None,
    }


def lessons(rows):
    tests = []
    for row in rows:
        review = row["review"]
        if not review:
            continue
        peers = [
            r
            for r in rows
            if r["listing"] == row["listing"]
            and r["regime"] == row["regime"]
            and (r["net_usdt"] is None) == (row["net_usdt"] is None)
        ]
        for error in sorted(
            set(row["errors"]) & {"forecast_miss", "cost_overrun", "false_premise"}
        ):

            def scored(r, code):
                if code == "forecast_miss":
                    return "unknown" not in (r["original_status"], r["final_status"])
                if code == "false_premise":
                    return r["premise_scored"]
                return r["net_usdt"] is not None

            before = [r for r in peers if r["end"] <= review["at"] and scored(r, error)]
            after = [r for r in peers if r["start"] > review["at"] and scored(r, error)]

            def rate(group, code):
                return sum(code in r["errors"] for r in group) / D(len(group))

            delta = (
                rate(after, error) - rate(before, error) if before and after else None
            )
            tests.append(
                {
                    "lesson": review["id"],
                    "source": row["episode"],
                    "error": error,
                    "before": [r["episode"] for r in before],
                    "after": [r["episode"] for r in after],
                    "rate_change": str(delta) if delta is not None else None,
                    "adoption": "unverified",
                }
            )
    return tests


def evaluate(data, read):
    with localcontext() as ctx:
        ctx.prec = 60
        return _evaluate(data, read)


def _evaluate(data, read):
    plan = data["plan"]
    require(
        plan["version"] == VERSION and data["gate"]["status"] == "eligible",
        "insufficient history",
    )
    cases = data["cases"]
    ids = {c["episode"] for c in cases}
    require(
        cases
        and len(ids) == len(cases) == len({c["job"]["decision_id"] for c in cases}),
        "duplicate episode",
    )
    ledger(data)
    canonical = {e["event_id"]: e for e in data["events"]}
    used = set()
    rows = []
    exposures = defaultdict(list)
    beta = []
    signed_exposures = defaultdict(list)
    bins = defaultdict(list)
    repeats = defaultdict(list)
    for c in sorted(cases, key=lambda x: x["job"]["start"]):
        j = c["job"]
        require(
            j["episode"] == c["episode"]
            and j["mandate"] == plan["mandate"]
            and j["agent_id"] == plan["agent"],
            "foreign case",
        )
        row = replay(c, read)
        rows.append(row)
        for error in row["errors"]:
            repeats[error].append(row["episode"])
        if row["probability"] is not None:
            bins[min(9, int(D(row["probability"]) * 10))].append(row)
        if not c["close"]:
            continue
        fills = c["close"]["job"]["events"]
        require(
            fills == j["events"]
            and all(
                canonical.get(e["event_id"]) == e and e["event_id"] not in used
                for e in fills
            ),
            "unbound fills",
        )
        used.update(e["event_id"] for e in fills)
        start, end = fills[0]["observed_ms"], fills[-1]["observed_ms"]
        moves = {}
        frames = {}
        for name in plan["universe"]:
            first, last = (observation(read, name, t, j["age"]) for t in (start, end))
            if (
                first
                and last
                and first["revision"] == last["revision"]
                and last["ms"] > first["ms"]
            ):
                moves[name] = price(last["view"]) / price(first["view"]) - 1
                frames[name] = [first["frame"], last["frame"]]
        row["market_frames"] = frames
        side = 1 if D(fills[0]["fill_quantity"]) > 0 else -1
        row["entry_side"] = "long" if side > 0 else "short"
        if row["listing"] in moves:
            for peer, move in moves.items():
                signed_exposures[peer].append(
                    (c["episode"], move, side * moves[row["listing"]])
                )
        if plan["benchmark"] in moves:
            beta.append(
                (
                    c["episode"],
                    moves[plan["benchmark"]],
                    D(row["net_usdt"]) * 100 / plan["equity_cents"],
                )
            )
        for a, b in combinations(sorted(moves), 2):
            exposures[a + " / " + b].append((c["episode"], moves[a], moves[b]))
    calibration = []
    for key, group in sorted(bins.items()):
        calibration.append(
            {
                "decile": key,
                "n": len(group),
                "predicted": str(sum(D(r["probability"]) for r in group) / len(group)),
                "observed": str(D(sum(r["up"] for r in group)) / len(group)),
                "brier": str(sum(D(r["brier"]) for r in group) / len(group)),
                "episodes": [r["episode"] for r in group],
            }
        )
    proposals = [
        {"error": error, "episodes": episodes, "test": TESTS[error]}
        for error, episodes in sorted(repeats.items())
        if len(episodes) >= 2
    ]
    return {
        "version": VERSION,
        "input_digest": digest(data),
        "cases": rows,
        "calibration": calibration,
        "market": relation(beta),
        "exposures": {name: relation(v) for name, v in signed_exposures.items()},
        "correlations": {name: relation(v) for name, v in exposures.items()},
        "lesson_tests": lessons(rows),
        "proposals": proposals,
        "policy_change": False,
        "order_rights": False,
    }
