"""Immutable pre-trade research. No decision, order or portfolio capabilities."""

from decimal import Decimal as D
from decimal import localcontext
from fractions import Fraction as F
from math import ceil

from .arm_a_competency import validate_snapshot, market_check
from .arm_a_qualification import member, positive
from .arm_a_risk import verify_frame
from .arm_risk import BP, alternatives, drawdowns, require, size, stats, stress, up
from .receipt import digest


def portfolio_diagnostics(rows):
    """Long-only two-series allocation diagnostics. Never authorize proxy trades."""
    if len(rows) < 30:
        return {"available": False, "reason": "insufficient_history"}
    n = len(rows)
    x = [v for _, v, _ in rows]
    y = [v for _, _, v in rows]
    xx = n * sum(v * v for v in x) - sum(x) ** 2
    yy = n * sum(v * v for v in y) - sum(y) ** 2
    xy = n * sum(u * v for u, v in zip(x, y, strict=True)) - sum(x) * sum(y)
    if min(xx, yy) <= 0 or xx * yy <= xy**2:
        return {"available": False, "reason": "singular_covariance"}
    with localcontext() as ctx:
        ctx.prec = 60
        sx, sy = D(xx).sqrt(), D(yy).sqrt()
        weights = {
            "equal_weight": 5000,
            "inverse_volatility": int(BP * sy / (sx + sy)),
            "minimum_variance": min(
                10000, max(0, 10000 * (yy - xy) // (xx + yy - 2 * xy))
            ),
        }
        results = {}
        for method, w in weights.items():
            v = 10000 - w
            variance = xx * w * w + 2 * w * v * xy + yy * v * v
            unit = D(n * (n - 1)).sqrt() * BP
            tail = (n + 19) // 20
            worst = sorted(w * i + v * j for i, j in zip(x, y, strict=True))[:tail]
            results[method] = {
                "first_weight_bps": w,
                "vol_bps": up(D(variance).sqrt() / unit),
                "perfect_correlation_vol_bps": up((sx * w + sy * v) / unit),
                "es95_bps": max(0, ceil(F(-sum(worst), 10000 * tail))),
            }
        return {"available": True, "diagnostic_only": True, "methods": results}


def evidence(a, data, at, feed_key):
    require(type(at) is int and at < a["end_ms"], "expired")
    env = data["environment"]
    require(
        digest(env) == a["environment"] and digest(data["history"]) == a["history"],
        "unbound_inputs",
    )
    source = data["source"]
    require(
        digest(source) == a["source"]
        and source["history"] == a["history"]
        and source["unit"] == "net_bps"
        and type(source["available_ms"]) is int
        and (data["history"][-1][0] if data["history"] else 0)
        <= source["available_ms"]
        <= at
        and type(source["horizon_seconds"]) is int
        and source["horizon_seconds"] > 0
        and isinstance(source["benchmark"], str)
        and source["benchmark"].strip()
        and len(source["artifact"]) == 64
        and all(c in "0123456789abcdef" for c in source["artifact"]),
        "unbound_source",
    )
    expanded = a["contract"] == "paper" and len(a["products"]) > 8
    proof = validate_snapshot(
        data["capture"],
        env,
        a["products"],
        digest(a),
        lambda: at,
        feed_key,
        partial=expanded,
    )
    frame = verify_frame(data["frame"], feed_key, a["commit"])
    require(
        0 <= at - frame["as_of"] <= a["age_ms"]
        and all(v == "ok" for v in frame["inventory"].values()),
        "stale_frame",
    )
    book = data["account"]
    require(
        set(book)
        == {
            "as_of",
            "equity_cents",
            "free_cents",
            "held_cents",
            "pending_cents",
            "reserved_cents",
            "isolated_cents",
        }
        and all(type(v) is int and v >= 0 for v in book.values())
        and 0 <= at - book["as_of"] <= a["age_ms"]
        and 0 < book["equity_cents"] <= a["budget_cents"]
        and book["free_cents"] <= book["equity_cents"]
        and (a["margin"] == "isolated") == bool(book["isolated_cents"]),
        "account_mismatch",
    )
    require(
        a["contract"] == "study"
        or (
            a["margin"] == "cross"
            and a["venue_leverage"] == 1
            and a["ceiling_bps"] <= 10000
            and book["equity_cents"] == a["budget_cents"]
            and not any(
                book[k] for k in ("held_cents", "pending_cents", "reserved_cents")
            )
        ),
        "study_only",
    )

    def inspect(symbol):
        spec = member(env, symbol)
        require(
            symbol in proof["body"]["evidence"]
            and spec["version"] == a["rule_version"],
            "rules_changed",
        )
        (row,) = [
            r for r in frame["rows"] if r["listing_id"] == "bybit:linear:" + symbol
        ]
        q = row["quote"]
        require(
            row["revision"] == digest(spec["listing"])
            and row["state"] == "fresh"
            and row["stream"] == "subscribed"
            and row["status"] == "Trading"
            and spec["version"] == a["rule_version"]
            and at - a["age_ms"]
            <= q["exchange_time"]
            <= q["receive_time"]
            <= frame["as_of"],
            "stale_listing",
        )
        view = q["view"]
        mark = positive(view["markPrice"])
        require(
            all(
                abs(positive(view[k]) - mark) * BP <= mark * a["divergence_bps"]
                for k in ("bid", "ask", "indexPrice", "lastPrice")
            )
            and abs(D(view["fundingRate"])) <= positive(spec["funding_cap"]),
            "dislocated_market",
        )
        if expanded:
            market_check(view, spec, a["divergence_bps"])
        return view

    markets = {}
    excluded = {}
    for symbol in a["products"]:
        try:
            markets[symbol] = inspect(symbol)
        except (
            ValueError,
            KeyError,
            TypeError,
            ArithmeticError,
            AttributeError,
        ) as exc:
            if not expanded:
                raise
            excluded[symbol] = (
                str(exc)
                if str(exc)
                in {
                    "stale_listing",
                    "rules_changed",
                    "thin_depth",
                    "dislocated_market",
                    "invalid_tick",
                }
                else "invalid_quote"
            )
    if expanded:
        require(
            len(markets) >= min(10, len(a["products"])), "insufficient_fresh_coverage"
        )
    h = stats(data["history"], at)
    supplemental = {}
    if a.get("controls"):
        controls = a["controls"]
        loss = book["equity_cents"] * controls["loss_bps"] // 10000
        gross = a["gross_cents"]
        if a.get("pool"):
            for sleeve in a["pool"]["sleeves"].values():
                gross = min(gross, sleeve["gross_cents"])
                loss = min(loss, sleeve["loss_cents"])
        limits = a | {"loss_cents": loss, "gross_cents": gross}
        specs = [member(env, s) for s in a["products"]]
        low, high = 0, min(a["ceiling_bps"], gross * 10000 // book["equity_cents"])
        while low < high:
            mid = (low + high + 1) // 2
            request = D(book["equity_cents"] * mid) / BP
            if any(stress(limits, s, book, request)["vetoes"] for s in specs):
                high = mid - 1
            else:
                low = mid
        feasible = []
        for symbol, view in markets.items():
            spec = member(env, symbol)
            if all(
                D(
                    size(
                        limits,
                        spec,
                        book,
                        view,
                        D(book["equity_cents"] * low)
                        / BP
                        / (
                            100
                            * max(positive(view["markPrice"]), positive(view[touch]))
                        ),
                        side,
                    )["permitted"]
                )
                > 0
                for side, touch in (("buy", "ask"), ("sell", "bid"))
            ):
                feasible.append(symbol)
        supplemental = dict(
            portfolio_comparison=portfolio_diagnostics(data["history"]),
            venue_proof=proof,
            reconciliation=dict(
                model_exam=a["qualification"],
                public_rules=digest(proof),
                environment=a["environment"],
                authority=digest(a),
            ),
            feasibility=dict(
                max_bps=low,
                loss_cents=loss,
                gross_cents=gross,
                two_sided_at_max=sorted(feasible),
                required=min(len(a["products"]), 10),
            ),
        )
    return {
        **supplemental,
        "input_digest": digest(data),
        "frame": data["frame"]["receipt"]["receipt_digest"],
        "rules": digest(proof),
        "rules_until": proof["body"]["expires_ms"],
        "history": h,
        "source": source,
        "specifications": {s: member(env, s) for s in a["products"]},
        "alternatives": alternatives(a, h),
        "account": book,
        "prices": markets,
        **({"excluded": excluded} if expanded else {}),
        "qualification": digest(
            [a["contract"], a["margin"], a["venue_leverage"], a["environment"], proof]
        ),
    }


def calculate(a, data, at, key, choice):
    with localcontext() as ctx:
        ctx.prec = 60
        report = evidence(a, data, at, key)
        choices = report["alternatives"]
        if not choices or choice["method"] == "abstain":
            return report | {
                "status": "abstain",
                "reasons": [
                    "insufficient_evidence" if not choices else "architect_abstained"
                ],
            }
        cap = choice["allocation_bps"]
        loss = choice["stressed_loss_bps"]
        require(
            type(cap) is int
            and type(loss) is int
            and 0 < cap <= choices[choice["method"]]
            and 0 < loss <= 10000
            and loss * a["budget_cents"] <= a["loss_cents"] * 10000,
            "outside_authority",
        )
        book = data["account"]
        bound = a | {
            "ceiling_bps": cap,
            "loss_cents": book["equity_cents"] * loss // 10000,
        }
        if a.get("controls"):
            require(loss == a["controls"]["loss_bps"], "changed_loss_budget")
            bound.update(
                {k: report["feasibility"][k] for k in ("gross_cents", "loss_cents")}
            )
        cases = {}
        reasons = set()
        eligible = set(report["prices"])
        for symbol in a["products"]:
            view = report["prices"].get(symbol)
            spec = member(data["environment"], symbol)
            for side, touch in (("buy", "ask"), ("sell", "bid")):
                request = D(book["equity_cents"]) * cap / BP
                permitted = None
                if view is not None:
                    qty = request / (
                        100 * max(positive(view["markPrice"]), positive(view[touch]))
                    )
                    permitted = size(bound, spec, book, view, qty, side)
                full = stress(bound, spec, book, request)
                cases[symbol + ":" + side] = {
                    "requested_cents": str(request),
                    "sizing": permitted,
                    "stress": full,
                }
                reasons.update(full["vetoes"])
                if permitted is not None and not D(permitted["permitted"]):
                    if "excluded" not in report:
                        reasons.add("zero_lots")
                    eligible.discard(symbol)
        if "excluded" in report:
            report["executable_at_snapshot"] = sorted(eligible)
            if len(eligible) < min(10, len(a["products"])):
                reasons.add("insufficient_executable_coverage")
        paths = drawdowns(data["history"], cap)
        if (
            paths["ruined"]
            or paths["drawdown_bps"] * a["budget_cents"] > 10000 * a["total_cents"]
        ):
            reasons.add("historical_drawdown")
        return report | {
            "cases": cases,
            "paths": paths,
            "status": "rejected" if reasons else "proposed",
            "reasons": sorted(reasons),
        }


def independent_checks(a, data, choice, report):
    """Re-derive tail, payoff, sizing bounds and margin in exact rational units.
    Executed by the reviewer in addition to full deterministic replay.
    """
    values = [v for _, v, _ in data["history"]]
    k = ceil(len(values) / 20)
    tail = max(0, ceil(F(-sum(sorted(values)[:k]), k)))
    losses = [-v for v in values if v < 0]
    gains = [v for v in values if v > 0]
    h = report["history"]
    require(
        tail == h["expected_shortfall_bps"]
        and len(gains) * 10000 // len(values) == h["win_bps"]
        and sum(gains) // len(gains) == h["mean_win_bps"]
        and ceil(F(sum(losses), len(losses))) == h["mean_loss_bps"],
        "history_disagreement",
    )
    var = F(
        len(values) * sum(v * v for v in values) - sum(values) ** 2,
        len(values) * (len(values) - 1),
    )
    vol = h["volatility_bps"]
    require((vol - 1) ** 2 < var <= vol**2, "volatility_disagreement")
    fixed = min(
        a["ceiling_bps"],
        10000 * a["gross_cents"] // a["budget_cents"],
        (100000000 * a["loss_cents"])
        // (a["budget_cents"] * max(tail, a["gap_bps"] + a["slippage_bps"])),
    )
    require(
        report["alternatives"]
        == {
            "fixed_fractional_bps": fixed,
            "volatility_target_bps": min(fixed, a["vol_target_bps"] * 10000 // vol),
        },
        "sizing_disagreement",
    )
    verified = {}
    book = data["account"]
    pool = book["isolated_cents"] or book["equity_cents"]
    other = book["pending_cents"] + book["reserved_cents"]
    requested = F(book["equity_cents"] * choice["allocation_bps"], 10000)
    for name, case in report["cases"].items():
        symbol, side = name.split(":")
        spec = member(data["environment"], symbol)
        row = case["sizing"]
        if symbol in report.get("excluded", {}):
            require(row is None, "excluded_quantity")
        else:
            q = F(row["permitted"])
            lot = spec["listing"]["lotSizeFilter"]
            depth = F(
                report["prices"][symbol]["ask_size" if side == "buy" else "bid_size"]
            )
            if a.get("controls"):
                exit_field = "bid_size" if side == "buy" else "ask_size"
                depth = min(depth, F(report["prices"][symbol][exit_field]))
            require(
                q % F(lot["qtyStep"]) == 0
                and q <= depth
                and q * 100 * max(F(row["mark"]), F(row["touch"])) <= requested,
                "quantity_disagreement",
            )
        gross = requested + other + book["held_cents"]
        periods = (
            ceil(F(a["hold_seconds"], 3600) / F(spec["funding_interval_hours"])) + 1
        )
        cost = 2 * F(spec["fee_rate"]) + 3 * F(spec["funding_cap"]) * periods
        move = F(2 * (a["gap_bps"] + a["slippage_bps"]), 10000)
        maintenance = max(F(t["maintenance_margin_rate"]) for t in spec["tiers"])
        loss = ceil(gross * (cost + move) + F(pool, 200))
        headroom = pool - loss - ceil(gross * (1 + move) * maintenance)
        initial = ceil(gross / a["venue_leverage"])
        outage = case["stress"]["matrix"]["outage"]
        require(
            (initial, loss, headroom)
            == (
                case["stress"]["initial_margin_cents"],
                outage["loss_cents"],
                outage["headroom_cents"],
            ),
            "margin_disagreement",
        )
        if a.get("controls"):
            for scenario, jump in (("long_wipeout", 10000), ("short_squeeze", 13000)):
                shock = F(jump + 4 * a["slippage_bps"], 10000)
                extreme = ceil(gross * (shock + (1 + shock) * cost) + F(pool, 200))
                row = case["stress"]["matrix"][scenario]
                require(
                    row["loss_cents"] == extreme
                    and row["headroom_cents"]
                    == pool - extreme - ceil(gross * (1 + shock) * maintenance)
                    and extreme <= report["feasibility"]["loss_cents"],
                    "tail_disagreement",
                )
        verified[name] = [initial, loss, headroom]
    return {
        "tail_bps": tail,
        "outage": verified,
        "volatility_bps": vol,
        "fixed_bps": fixed,
    }
