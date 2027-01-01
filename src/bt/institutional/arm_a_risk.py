"""VM1 paper pre-dispatch check. No private adapter, model, fill or order capability."""

from __future__ import annotations

import hmac
import json
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import ROUND_CEILING, localcontext
from decimal import Decimal as D
from uuid import UUID

from bt.portfolio_engine.candidate_service import validate_portfolio_candidate_dossier

from . import arm_a_competency as competency
from . import arm_risk as managed_risk
from .arm_a_qualification import instant, member, number, positive, qualified_member
from .realtime_risk import (
    realtime_risk_decision_receipt,
    require_realtime_risk_authorization,
)
from .receipt import ProducerReceipt, build_receipt, digest, verify_receipt
from .risk import venue_rule_receipt

PRODUCER = "bt.institutional.arm_a_risk.paper_risk_receipt"
SOURCES = {
    "RISK-001": "risk.stress_dossier_receipt",
    "RISK-003": "risk_budget.dynamic_risk_budget_receipt",
    "RISK-004": "candidate_admission.candidate_admission_receipt",
    "EXEC-001": "execution.execution_journal_receipt",
    "EXEC-004": "oms.oms_reconciliation_receipt",
}


@dataclass(frozen=True)
class Intent:
    """The model may propose only a limit order, never policy or account state."""

    intent_id: str
    side: str
    quantity: str
    price: str
    reduce_only: bool


def mac(key, value):
    if len(key) < 32:
        raise ValueError("missing_key")
    return hmac.digest(key, value.encode(), "sha256").hex()


def isolated_endowment(contract):
    terms = contract["terms"]
    reg = contract["registration"]
    exp = terms["experiment"]
    from .arm_a_onestep import COHORT, OBJECTIVE

    mode = exp.get("positions")
    leverage = terms["paper_risk"]["leverage"]
    if mode:
        if not (
            mode["mode"] in ("one_way", "hedge")
            and 1 <= mode["max_legs"] <= 200
            and type(leverage) is int
            and 1 <= leverage <= 150
            and exp.get("competency_revision")
            and exp.get("timing")
            and (
                not exp.get("policy") or (leverage == 1 and managed_risk.managed(terms))
            )
        ):
            return False
    elif leverage != 1:
        return False
    if (reg["slot"] == 6) != (exp["cohort"] == COHORT):
        return False
    if exp["cohort"] == COHORT:
        cash = reg["virtual_usdt_cents"]
        return (
            not exp.get("challenge")
            and exp.get("competency_revision")
            and exp.get("timing")
            and terms["objective"] == OBJECTIVE
            and terms["reporting_timezone"] == "UTC"
            and terms["daily_drawdown_usdt_cents"] * 25 == cash
            and terms["total_drawdown_usdt_cents"] * 25 == cash * 2
            and cash <= 40000000
            and terms["max_exposure_usdt_cents"] == cash * leverage
            and all(
                terms["paper_risk"][k] == cash * leverage
                for k in ("gross_cents", "net_cents", "cluster_cents")
            )
            and datetime.fromisoformat(terms["end"])
            - datetime.fromisoformat(terms["start"])
            == timedelta(seconds=terms["max_hold_seconds"])
        )
    control = exp["cohort"] == "self_managed"
    if (reg["slot"] == 5) != control:
        return False
    if not control:
        return True
    policy = terms["paper_risk"]
    return (
        not exp.get("policy")
        and not exp.get("challenge")
        and {policy[k] for k in ("gross_cents", "net_cents", "cluster_cents")}
        | {terms["max_exposure_usdt_cents"]}
        == {reg["virtual_usdt_cents"] * leverage}
        and datetime.fromisoformat(terms["end"])
        - datetime.fromisoformat(terms["start"])
        == timedelta(seconds=terms["max_hold_seconds"])
        and {policy["loss_cents"]}
        | {
            terms[k]
            for k in (
                "daily_drawdown_usdt_cents",
                "total_drawdown_usdt_cents",
            )
        }
        == {reg["virtual_usdt_cents"]}
    )


def experimental_admission(contract, token, keys, commit):
    terms = contract["terms"]
    exp = terms.get("experiment")
    key = keys.get("experiment")
    if (
        not exp
        or exp["version"] != "arm-a-experiment/v1"
        or not key
        or any(key == v for k, v in keys.items() if k != "experiment")
        or not isinstance(token, str)
        or not hmac.compare_digest(
            mac(key, "arm-a-experiment/v1:" + digest(contract)), token
        )
        or exp["source_commit"] != commit
        or terms["model"] != "codex"
        or exp["protection"] != "reduce_at_touch"
        or contract["mode"] != "paper_only"
        or terms["paper_risk"]["max_orders"] != 1
        or exp["cohort"]
        not in ("generalist", "architect", "self_managed", "hyro_one_step")
        or (exp["cohort"] == "architect") != bool(exp.get("policy"))
        or not isolated_endowment(contract)
    ):
        raise ValueError("invalid_experiment")
    return digest(["arm-a-experiment/v1", token])


def verify_frame(frame, key, commit):
    doc = frame["receipt"]
    if (
        not verify_receipt(doc)
        or doc["milestone"] != "ARM-A-002"
        or doc["source_commit"] != commit
        or doc["producer"] != "bt.institutional.arm_a.coverage_receipt"
        or not hmac.compare_digest(mac(key, doc["receipt_digest"]), frame["signature"])
    ):
        raise ValueError("untrusted_frame")
    return doc["result"]


def check_dependencies(deps, dossier, candidate, now):
    validate_portfolio_candidate_dossier(dossier)
    if (
        dossier["decision"] != "candidate"
        or candidate not in dossier["candidate_digests"]
    ):
        raise ValueError("candidate_missing")
    for kind, suffix in SOURCES.items():
        if kind == "RISK-004" and kind not in deps:
            continue  # RISK-005 records the veto or permits a strictly reducing exit.
        doc = deps[kind]
        if (
            not verify_receipt(doc)
            or doc["milestone"] != kind
            or doc["producer"] != "bt.institutional." + suffix
        ):
            raise ValueError("invalid_dependency")
    if "RISK-004" in deps:
        admission = deps["RISK-004"]["result"]
        if (
            admission["port001_dossier_digest"] != dossier["dossier_digest"]
            or admission["automatic_transition"] is not False
            or admission["recommended_action"] != admission["requested_action"]
            or admission["dependency_receipts"]["RISK-003"]
            != deps["RISK-003"]["receipt_digest"]
        ):
            raise ValueError("admission_mismatch")

        if datetime.fromisoformat(admission["known_at"]) > instant(now):
            raise ValueError("future_admission")


def evaluate(intent, ctx, terms, policy, row, now, reserved, metrics, failures, env):
    account = ctx["account"]
    exp = terms.get("experiment")
    autonomous = exp and exp["cohort"] in ("self_managed", "hyro_one_step")
    if not exp:
        deps = ctx["dependencies"]
        check_dependencies(deps, ctx["portfolio"], policy["candidate"], now)
    symbol = row["symbol"]
    if (
        account["portfolio"] != policy["portfolio"]
        or account["mode"]
        != (
            "cross_" + exp["positions"]["mode"]
            if exp and exp.get("positions")
            else "cross_one_way"
        )
        or account["reconciled"] is not True
        or account["connector_ok"] is not True
        or account["journal_confirmed"] is not True
        or account["exit_rejected"] is not False
    ):
        raise ValueError("unreconciled_or_unavailable")
    if (
        type(account["version"]) is not int
        or account["version"] < 1
        or account["version"] != ctx["expected_version"]
        or not 0 <= now - account["as_of"] <= terms["max_quote_age_ms"]
    ):
        raise ValueError("stale_account")
    if (
        not ctx["received_ms"] <= now < ctx["deadline_ms"]
        or ctx["received_ms"] < row["quote"]["exchange_time"]
    ):
        raise ValueError("intent_expired")
    if intent.side not in ("buy", "sell") or type(intent.reduce_only) is not bool:
        raise ValueError("invalid_intent")
    qty, price = positive(intent.quantity), positive(intent.price)
    view = row["quote"]["view"]
    mark, index, last = map(
        positive, (view["markPrice"], view["indexPrice"], view["lastPrice"])
    )
    lot = env["listing"]["lotSizeFilter"]
    tick = positive(env["listing"]["priceFilter"]["tickSize"])
    if not positive(lot["minOrderQty"]) <= qty <= positive(
        lot["maxOrderQty"]
    ) or qty * price < positive(lot["minNotionalValue"]):
        failures.append("venue_minimum_or_maximum")
    multi = bool(exp and exp.get("positions"))
    if (not multi and number(policy["leverage"]) != 1) or policy[
        "version"
    ] != "arm-a-003/v1":
        raise ValueError("leverage_forbidden")

    def cap(key):
        return positive(policy[key]) / 100

    def rate(key):
        value = positive(policy[key]) / 10000
        if value >= 1:
            raise ValueError("invalid_stress")
        return value

    deviation = rate("divergence_bps")
    if max(abs(mark - last), abs(mark - index), abs(mark - price)) > mark * deviation:
        failures.append("price_divergence")
    balance = positive(account["equity"])
    daily, rolling = number(account["daily_loss"]), number(account["rolling_drawdown"])
    if min(daily, rolling) < 0 or type(account["kill"]) is not bool:
        raise ValueError("invalid_account")
    # The reconciled account is the pre-reservation baseline. Unresolved orders
    # never net against each other. Treat all other symbols as one correlated cluster.
    position = number(account["quantity"])
    other = number(account["other_gross"])
    pending = number(account["pending_gross"])
    pending_exit = number(account["pending_exit_quantity"])
    if min(other, pending, pending_exit) < 0 or account["symbol"] != symbol:
        raise ValueError("invalid_book")
    reserved_gross = sum(
        (
            max(positive(r["notional"]), mark * positive(r["quantity"]))
            for r in reserved
            if not r["exit"]
        ),
        D(0),
    )
    reserved_exit = sum(
        (
            positive(r["quantity"])
            for r in reserved
            if r["exit"] and r["symbol"] == symbol
        ),
        D(0),
    )
    signed = qty if intent.side == "buy" else -qty
    if intent.reduce_only and (
        position * signed >= 0 or qty + reserved_exit + pending_exit > abs(position)
    ):
        failures.append("reduce_only_flip_or_duplicate")
    notional = qty * max(price, mark)
    before = abs(position) * mark + other + pending + reserved_gross
    gross = before + (0 if intent.reduce_only else notional)
    # Worst possible net without assuming fills or offsets on other listings.
    net = (
        max(abs(position * mark), abs(position * mark + signed * max(price, mark)))
        + other
        + pending
        + reserved_gross
    )
    max_gross = min(
        cap("gross_cents"), positive(terms["max_exposure_usdt_cents"]) / 100
    )
    adverse = rate("gap_bps") + rate("slippage_bps")
    funding = positive(env["funding_cap"])
    if abs(number(view["fundingRate"])) > funding:
        failures.append("funding_outside_exam")
    periods = (
        positive(terms["max_hold_seconds"])
        / (positive(env["funding_interval_hours"]) * 3600)
    ).to_integral_value(rounding=ROUND_CEILING) + 1
    if autonomous:
        # Only current margin, entry/exit fees and the next funding charge.
        periods = 1
    costs = gross * (positive(env["fee_rate"]) * 2 + funding * periods)
    loss = gross * adverse + costs
    tiers = env["tiers"]
    # Conservative cross-margin bound, no maintenance deductions or diversification.
    maintenance = (
        gross
        * (1 + adverse)
        * max(positive(t["maintenance_margin_rate"]) for t in tiers)
    )
    headroom = balance - loss - maintenance
    if exp and exp.get("policy"):
        max_gross = min(
            max_gross, balance * positive(exp["policy"]["allocation_bps"]) / 10000
        )
    metrics.update(
        requested=str(notional),
        gross=str(gross),
        net_bound=str(net),
        maximum=str(max_gross),
        initial_margin=str(gross / policy["leverage"]),
        maintenance=str(maintenance),
        headroom=str(headroom),
        costs=str(costs),
        stress_loss=str(loss),
    )
    if not intent.reduce_only:
        for condition, reason in [
            (account["kill"], "kill_active"),
            (gross > max_gross, "gross_limit"),
            (net > cap("net_cents"), "net_limit"),
            (gross > cap("cluster_cents"), "correlation_limit"),
            (gross + costs > balance, "initial_margin"),
            (headroom <= cap("buffer_cents"), "liquidation_buffer"),
            (loss > cap("loss_cents"), "loss_budget"),
            (
                daily + loss >= positive(terms["daily_drawdown_usdt_cents"]) / 100,
                "daily_stop",
            ),
            (
                rolling + loss >= positive(terms["total_drawdown_usdt_cents"]) / 100,
                "rolling_stop",
            ),
            (
                gross * (1 + adverse) >= positive(tiers[-1]["notional_cap"]),
                "aggregate_tier_unknown",
            ),
        ]:
            if multi and reason not in (
                "kill_active",
                "gross_limit",
                "correlation_limit",
            ):
                continue  # Exact aggregate tier, margin and stress checks run under the ledger lock.
            if autonomous and reason in {
                "daily_stop",
                "rolling_stop",
                "loss_budget",
                "liquidation_buffer",
            }:
                continue
            if condition:
                failures.append(reason)
    if exp:
        if qty % positive(lot["qtyStep"]) or price % tick:
            failures.append("venue_increment")
        if (
            (other and not multi)
            or pending
            or pending_exit
            or reserved
            or account["orders"]
        ):
            failures.append("nonisolated_book")
        if not intent.reduce_only:
            if account["incidents"]:
                failures.append("critical_incident")
            if (
                exp.get("policy")
                and loss
                > balance * positive(exp["policy"]["stressed_loss_bps"]) / 10000
            ):
                failures.append("architect_loss_limit")
        # Domain-specific evidence only. Never mint a RISK or PORT receipt here.
        metrics["venue_receipt"] = digest(["paper-venue/v1", env, row, vars(intent)])
        metrics["risk_receipt"] = digest(
            ["paper-check/v1", policy, account, metrics, failures]
        )
        return dict(
            symbol=symbol,
            quantity=str(qty),
            exit=intent.reduce_only,
            notional=str(notional),
        )
    dataset = ctx["frame"]["receipt"]["dataset_digest"]
    venue = venue_rule_receipt(
        stress_receipt=ProducerReceipt(**deps["RISK-001"]),
        rule_pack={
            "version": env["version"],
            "margin_tiers": tiers,
            "quantity_increment": lot["qtyStep"],
            "price_increment": str(tick),
            "maximum_mark_deviation": str(deviation),
            "maximum_abs_funding_rate": str(funding),
            "minimum_liquidation_buffer": "0",
        },
        position={
            "quantity": str(qty),
            "mark_price": str(mark),
            "index_price": str(index),
            "entry_price": str(price),
            "requested_leverage": "1",
            "side": "long" if signed > 0 else "short",
            "collateral": str(balance),
            "fee_reserve": str(costs),
            "accrued_funding": str(abs(number(view["fundingRate"])) * qty * mark),
        },
        dataset_digest=dataset,
        source_commit=ctx["commit"],
    )
    failures.extend(venue.result["failures"])
    snapshot = instant(account["as_of"]).isoformat()
    order = {
        "symbol": symbol,
        "side": intent.side,
        "quantity": str(qty),
        "reference_price": str(price),
        "reduce_only": intent.reduce_only,
    }
    risk = realtime_risk_decision_receipt(
        intent={
            **order,
            "intent_id": intent.intent_id,
            "price": str(price),
            "candidate_digest": policy["candidate"],
            "expected_state_version": ctx["expected_version"],
            "received_at": instant(ctx["received_ms"]).isoformat(),
        },
        state={
            "state_id": digest(account),
            "version": account["version"],
            "observed_at": snapshot,
            "available_at": snapshot,
            "positions": {symbol: str(position)},
            "connector_healthy": True,
            "reconciliation_healthy": True,
            "kill_active": account["kill"],
            "critical_incidents": account["incidents"],
            "open_orders": account["orders"] + len(reserved),
            "gross_notional": str(before),
            "daily_pnl": str(-daily),
        },
        dependency_receipts={k: v for k, v in deps.items() if k != "RISK-001"}
        | {"RISK-002": venue},
        policy={
            "allowed_symbols": [symbol],
            "maximum_order_quantity": lot["maxOrderQty"],
            "maximum_order_notional": str(max_gross),
            "maximum_open_orders": policy["max_orders"],
            "maximum_daily_loss": str(
                positive(terms["daily_drawdown_usdt_cents"]) / 100
            ),
            "snapshot_expiry_seconds": terms["max_quote_age_ms"] / 1000,
            "maximum_gross_notional": str(max_gross),
            "decision_deadline_ms": ctx["deadline_ms"] - ctx["received_ms"],
        },
        known_at=instant(now),
        dataset_digest=dataset,
        source_commit=ctx["commit"],
    )
    metrics.update(venue_receipt=venue.receipt_digest, risk_receipt=risk.receipt_digest)
    if not risk.result["allowed"]:
        failures.extend(risk.result["reasons"])
    else:
        require_realtime_risk_authorization(
            receipt=risk,
            order=order,
            expected_state_version=account["version"],
            now=instant(now),
            maximum_age_seconds=terms["max_quote_age_ms"] / 1000,
        )
    return {
        "symbol": symbol,
        "quantity": str(qty),
        "exit": intent.reduce_only,
        "notional": str(notional),
    }


def decision_intent(binding, context, *, terms=None, sizing=None, agent=None):
    """Use the executable side of the decision frame and round toward zero."""
    account = context["account"]
    row = next(
        r
        for r in context["frame"]["receipt"]["result"]["rows"]
        if r["listing_id"] == "bybit:linear:" + account["symbol"]
    )
    view = row["quote"]["view"]
    held = number(account["quantity"])
    target = number(binding["target_signed_cents"]) / 100
    step = positive(
        member(context["environment"], account["symbol"])["listing"]["lotSizeFilter"][
            "qtyStep"
        ]
    )
    action = binding["action"]
    if not {
        "enter": target and not held,
        "exit": held and not target,
        "resize": target * held > 0,
    }.get(action):
        raise ValueError("position_mismatch")
    side = "buy" if target > held * positive(view["ask"]) else "sell"
    price = positive(view["ask" if side == "buy" else "bid"])
    desired = (target / price // step) * step
    delta = desired - held
    terms = terms or binding.get("proposal", {}).get("terms", {})
    managed = managed_risk.managed(terms)
    if managed and delta and (delta > 0) != (side == "buy"):
        raise ValueError("unrepresentable_target")
    if managed and abs(target) > abs(held * price):
        env = member(context["environment"], account["symbol"])
        result = managed_risk.evaluate_increment(
            terms,
            env,
            account,
            view,
            abs(delta),
            side,
            agent or binding.get("proposal", {}).get("agent_id"),
        )
        if sizing is not None:
            sizing.update(
                {
                    k: result[k]
                    for k in (
                        "requested",
                        "permitted",
                        "binding",
                        "effective_bps",
                        "distance_bps",
                        "worst_headroom_cents",
                        "worst_loss_cents",
                    )
                }
            )
        return Intent(
            binding["intent_id"], side, result["permitted"], str(price), False
        )
    if not delta or (delta > 0) != (side == "buy") or (target and not desired):
        raise ValueError("unrepresentable_target")
    return Intent(
        binding["intent_id"],
        side,
        str(abs(delta)),
        str(price),
        abs(desired) < abs(held),
    )


def paper_risk_receipt(db_path, *, intent: Intent, context, approval, keys, clock):
    """Trusted VM1 caller supplies all context except the five proposed order fields.

    Serialize the entire read/check/reserve cycle across processes. This packet never
    releases a reservation. Only reconciliation can establish a new baseline.
    """
    ctx = context
    contract = approval["proposal"]
    mandate = digest(contract)
    experimental = None
    sizing = {}
    if contract["terms"].get("experiment"):
        if "dependencies" in ctx or "portfolio" in ctx:
            raise ValueError("mixed_admission")
        experimental = experimental_admission(
            contract, approval.get("admission"), keys, ctx["commit"]
        )
    elif "admission" in approval:
        raise ValueError("mixed_admission")
    authority = mandate + ctx["frame"]["receipt"]["receipt_digest"]
    if contract["terms"]["model"] == "codex":
        binding = {
            k: approval[k]
            for k in (
                "parent",
                "intent_id",
                "episode",
                "deadline_ms",
                "target_signed_cents",
                "action",
            )
        }
        if len(contract["terms"]["bybit_linear_perpetual"]) > 1:
            symbol = ctx["account"]["symbol"]
            if (
                not experimental
                or symbol not in contract["terms"]["bybit_linear_perpetual"]
                or approval.get("listing") != "bybit:linear:" + symbol
            ):
                raise ValueError("decision_mismatch")
            binding["listing"] = approval["listing"]
        if contract["terms"].get("experiment", {}).get("positions"):
            binding["side"] = approval["side"]
            if binding["side"] not in ("long", "short") or (
                binding["target_signed_cents"]
                and (binding["target_signed_cents"] > 0) != (binding["side"] == "long")
            ):
                raise ValueError("decision_mismatch")
        authority += digest(binding)
        if intent.intent_id != binding["intent_id"] or any(
            ctx[k] != binding[k] for k in ("parent", "episode", "deadline_ms")
        ):
            raise ValueError("decision_mismatch")
        if intent != decision_intent(
            binding,
            ctx,
            terms=contract["terms"],
            sizing=sizing,
            agent=contract["agent_id"],
        ):
            raise ValueError("target_mismatch")
    if (
        not hmac.compare_digest(
            mac(keys["authority"], authority),
            approval["signature"],
        )
        or contract["mode"] != "paper_only"
    ):
        raise ValueError("invalid_vm2_authority")
    terms = contract["terms"]
    policy = terms["paper_risk"] | {"agent_id": contract["agent_id"]}
    portfolio = str(UUID(policy["portfolio"]))
    intent_id = str(UUID(intent.intent_id))
    if intent_id != intent.intent_id:
        raise ValueError("invalid_identity")
    frame = verify_frame(ctx["frame"], keys["feed"], ctx["commit"])
    frame_id = ctx["frame"]["receipt"]["receipt_digest"]
    scope = digest({"intent": vars(intent), "mandate": mandate, "context": ctx})
    with (
        closing(sqlite3.connect(db_path, timeout=10)) as db,
        db,
        localcontext() as precision,
    ):
        precision.prec = 60
        db.execute("""CREATE TABLE IF NOT EXISTS paper_risk(
          intent TEXT PRIMARY KEY, scope TEXT NOT NULL, portfolio TEXT NOT NULL,
          version INTEGER, account TEXT, pool TEXT, reservation TEXT, envelope TEXT NOT NULL)""")
        db.execute("""CREATE TABLE IF NOT EXISTS paper_reconciled(
            intent TEXT PRIMARY KEY, event TEXT UNIQUE NOT NULL)""")
        db.execute("BEGIN IMMEDIATE")
        old = db.execute(
            "SELECT scope,envelope FROM paper_risk WHERE intent=?", (intent_id,)
        ).fetchone()
        if old:
            if old[0] != scope:
                raise ValueError("intent_conflict")
            return json.loads(old[1])
        now = clock()
        failures = []
        metrics = {}
        held = []
        reservation = None
        account = ctx["account"]
        multi = False
        if terms["model"] == "codex":
            if not db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='experiment'"
            ).fetchone():
                raise ValueError("candidate_not_registered")
            row = db.execute(
                "SELECT registration FROM experiment WHERE portfolio=?", (portfolio,)
            ).fetchone()
            if db.execute(
                "SELECT 1 FROM sqlite_master WHERE name='paper_successions'"
            ).fetchone():
                row = (
                    db.execute(
                        "SELECT registration FROM paper_successions WHERE portfolio=? ORDER BY id DESC LIMIT 1",
                        (portfolio,),
                    ).fetchone()
                    or row
                )
            if not row:
                raise ValueError("candidate_not_registered")
            registration = json.loads(row[0])
            if (
                registration["mandate"] != mandate
                or registration["dossier"]
                != (experimental or ctx["portfolio"]["dossier_digest"])
                or registration["policy"]["source_commit"] != ctx["commit"]
                or digest(registration["policy"]) != policy["candidate"]
            ):
                raise ValueError("candidate_binding_mismatch")
            previous = db.execute(
                "SELECT payload FROM paper_events WHERE portfolio=? ORDER BY seq DESC LIMIT 1",
                (portfolio,),
            ).fetchone()
            state = json.loads(previous[0]) if previous else None
            multi = experimental and terms["experiment"].get("positions")
            if multi:
                from . import arm_a_margin as margin

                listing = "bybit:linear:" + account["symbol"]
                side = binding["side"]
                capital = positive(contract["registration"]["virtual_usdt_cents"]) / 100
                marks = margin.prices(
                    terms, ctx["environment"], state, frame, now, [listing]
                )
                if any(
                    k.split(":")[-1]
                    not in ctx["exam"]["validation"]["body"]["evidence"]
                    for k in marks
                ):
                    raise ValueError("unqualified_position")
                snapshot = margin.simulate(
                    terms, capital, state, marks, listing, side, now
                )
                cash = D(snapshot["equity"])
                if state:
                    state = margin.select_leg(state, listing, side)
                if number(account["equity"]) > cash:
                    raise ValueError("virtual_top_up")
                other = D(snapshot["gross"]) - abs(number(account["quantity"])) * D(
                    marks[listing]["mark"]
                )
                if (
                    managed_risk.managed(terms)
                    and number(account["other_gross"]) != other
                ):
                    raise ValueError("account_mismatch")
                account = dict(account, other_gross=str(other))
                ctx = dict(ctx, account=account)
            elif experimental:
                if (
                    state
                    and (number(state["quantity"]) or number(state["remaining"]))
                    and state["listing"] != "bybit:linear:" + account["symbol"]
                ):
                    raise ValueError("account_mismatch")
                # No external deposit or optimistic valuation can replenish losses.
                cash = positive(contract["registration"]["virtual_usdt_cents"]) / 100
                if state:
                    cash += number(state["net"])
                    if number(state["quantity"]):
                        view = next(
                            r["quote"]["view"]
                            for r in frame["rows"]
                            if r["symbol"] == account["symbol"]
                            and r["product"] == "linear_usdt_perpetual"
                        )
                        cash += number(state["quantity"]) * (
                            positive(view["markPrice"]) - number(state["entry"])
                        )
                if state and terms["experiment"]["cohort"] not in (
                    "self_managed",
                    "hyro_one_step",
                ):
                    # Bound both reported loss figures from below by ledger drawdown.
                    pnl = (
                        cash
                        - positive(contract["registration"]["virtual_usdt_cents"]) / 100
                    )
                    loss = max(D(0), number(state["peak"]) - pnl)
                    account = dict(
                        account,
                        daily_loss=str(max(loss, number(account["daily_loss"]))),
                        rolling_drawdown=str(
                            max(loss, number(account["rolling_drawdown"]))
                        ),
                    )
                    ctx = dict(ctx, account=account)
                if number(account["equity"]) > cash:
                    raise ValueError("virtual_top_up")
            if state and (
                state["halt"]
                or not db.execute(
                    "SELECT 1 FROM paper_baselines WHERE event=?", (state["event_id"],)
                ).fetchone()
                or account["as_of"] < state["observed_ms"]
                or account["version"] != state["sequence"] + 1
                or (
                    not multi
                    and number(state["quantity"])
                    and state["episode"] != ctx["episode"]
                )
            ):
                raise ValueError("unreconciled_book")
            if (
                number(account["quantity"])
                != number(state["quantity"] if state else "0")
                or (not state and account["version"] != 1)
                or account["orders"] != 0
                or db.execute(
                    "SELECT 1 FROM paper_risk WHERE portfolio=? AND reservation IS NOT NULL AND intent NOT IN (SELECT intent FROM paper_reconciled)",
                    (portfolio,),
                ).fetchone()
            ):
                raise ValueError("account_mismatch")
        pool = digest(
            {
                k: policy[k]
                for k in (
                    "environment",
                    "gross_cents",
                    "net_cents",
                    "cluster_cents",
                    "loss_cents",
                    "gap_bps",
                    "slippage_bps",
                    "buffer_cents",
                    "max_orders",
                )
            }
        )
        for ver, identity, bound, raw in db.execute(
            "SELECT version,account,pool,reservation FROM paper_risk WHERE portfolio=? AND reservation IS NOT NULL AND intent NOT IN (SELECT intent FROM paper_reconciled)",
            (portfolio,),
        ):
            if (
                ver != account.get("version")
                or identity != digest(account)
                or bound != pool
            ):
                failures.append("reconciliation_required")
            held.append(json.loads(raw))
        deadline = now
        try:
            if (
                not experimental
                and number(account["equity"])
                > positive(contract["registration"]["virtual_usdt_cents"]) / 100
            ):
                raise ValueError("invalid_account")

            if (
                not datetime.fromisoformat(terms["start"])
                <= instant(now)
                < datetime.fromisoformat(terms["end"])
            ):
                raise ValueError("expired_mandate")
            if (
                not experimental and len(terms["bybit_linear_perpetual"]) != 1
            ) or "snapshot" not in terms["tools"]:
                raise ValueError("unsupported_mandate")
            symbol = (
                account["symbol"]
                if experimental and len(terms["bybit_linear_perpetual"]) > 1
                else terms["bybit_linear_perpetual"][0]
            )
            rows = [
                r for r in frame["rows"] if r["listing_id"] == "bybit:linear:" + symbol
            ]
            if len(rows) != 1 or frame["inventory"] != {
                k: "ok" for k in ("linear", "inverse", "spot", "option")
            }:
                raise ValueError("incomplete_coverage")
            row = rows[0]
            quote = row["quote"]
            if (
                row["product"] != "linear_usdt_perpetual"
                or row["status"] != "Trading"
                or row["stream"] != "subscribed"
                or row["state"] != "fresh"
                or not quote
                or not quote["exchange_time"]
                <= quote["receive_time"]
                <= frame["as_of"]
                <= now
                or now - quote["exchange_time"] > min(15000, terms["max_quote_age_ms"])
            ):
                raise ValueError("stale_or_disconnected")
            if any(
                type(account[k]) is not int or account[k] < 0
                for k in ("incidents", "orders")
            ):
                raise ValueError("unknown_account")
            if experimental and terms["experiment"].get("competency_revision"):
                until = competency.verify(
                    terms,
                    contract["agent_id"],
                    mandate,
                    ctx["environment"],
                    ctx["exam"],
                    keys,
                    now,
                )
                if (
                    symbol not in ctx["exam"]["validation"]["body"]["evidence"]
                    or row["symbol"] != symbol
                ):
                    raise ValueError("unqualified_symbol")
                env = competency.active_spec(ctx["environment"], policy, row, until)
                if len(terms["bybit_linear_perpetual"]) > 8 and not intent.reduce_only:
                    competency.market_check(
                        quote["view"], env, policy["divergence_bps"]
                    )
            else:
                env = qualified_member(
                    ctx["environment"], ctx["exam"], policy, row, now
                )
            if sizing:
                if not number(intent.quantity):
                    raise ValueError("no_permitted_lot")
                # Recompute after applying reconciled loss floors inside the reservation lock.
                late = managed_risk.evaluate_increment(
                    terms,
                    env,
                    account,
                    quote["view"],
                    number(intent.quantity),
                    intent.side,
                    contract["agent_id"],
                )
                if number(late["permitted"]) != number(intent.quantity):
                    raise ValueError("risk_changed")
            reservation = evaluate(
                intent, ctx, terms, policy, row, now, held, metrics, failures, env
            )
            if multi and not intent.reduce_only:
                reason, projected = margin.assess(
                    terms,
                    capital,
                    state,
                    marks,
                    listing,
                    side,
                    now,
                    number(intent.quantity) * (1 if intent.side == "buy" else -1),
                    number(intent.price),
                )
                if reason:
                    failures.append(reason)
                metrics.update(
                    initial_margin=projected["initial"],
                    maintenance=projected["maintenance"],
                    gross=projected["gross"],
                    headroom=projected["available"],
                )
                metrics.pop("risk_receipt", None)
                metrics["risk_receipt"] = digest(
                    [
                        "paper-portfolio-check/v1",
                        policy,
                        account,
                        projected,
                        metrics,
                        failures,
                    ]
                )
            if (
                experimental
                and not multi
                and terms["experiment"]["cohort"] == "hyro_one_step"
                and not intent.reduce_only
            ):
                from .arm_a_onestep import block

                gate = block(terms, state, now, number(metrics["gross"]), cash, symbol)
                if gate:
                    failures.append(gate)
            deadline = min(
                ctx["deadline_ms"],
                now + 5000,
                int(datetime.fromisoformat(terms["end"]).timestamp() * 1000),
                quote["exchange_time"] + 15001,
                quote["exchange_time"] + terms["max_quote_age_ms"] + 1,
                env["expires_ms"],
                account["as_of"] + terms["max_quote_age_ms"] + 1,
            )
            checked = clock()
            if "RISK-004" in ctx.get("dependencies", {}):
                expiry = ctx["dependencies"]["RISK-004"]["result"]["expires_at"]
                deadline = min(
                    deadline, int(datetime.fromisoformat(expiry).timestamp() * 1000)
                )
            if not now <= checked < deadline:
                failures.append("expired_during_check")
        except (
            ValueError,
            KeyError,
            TypeError,
            ArithmeticError,
            OverflowError,
            AttributeError,
        ) as exc:
            # Do not export raw source data or exception text.
            reason = str(exc)
            failures.append(reason if reason in VETO_CODES else "invalid_evidence")
        if failures:
            reservation = None
        result = {
            **({"experiment": mandate} if experimental else {}),
            **({"sizing": sizing} if sizing else {}),
            "schema": "arm-a-003/v1",
            "order_digest": digest(vars(intent)),
            "mode": "paper",
            "host": "VM1",
            "role": "bulletproof",
            "agent_id": contract["agent_id"],
            "mandate": mandate,
            "intent_id": intent_id,
            "episode": str(UUID(ctx["episode"])),
            "parent": str(UUID(ctx["parent"])),
            "frame": frame_id,
            "observed_ms": now,
            "expires_ms": deadline,
            "listing_id": "bybit:linear:"
            + (
                account["symbol"]
                if experimental and len(terms["bybit_linear_perpetual"]) > 1
                else terms["bybit_linear_perpetual"][0]
            ),
            "environment": policy["environment"],
            "exam": policy["exam"],
            **(
                {"spec_validation": digest(ctx["exam"]["validation"])}
                if reservation
                and experimental
                and terms["experiment"].get("competency_revision")
                else {}
            ),
            "rule_version": policy["rule_version"],
            "portfolio": portfolio,
            "leverage": policy["leverage"],
            **({"side": side} if multi else {}),
            "status": "reserved" if reservation else "veto",
            "reasons": sorted(set(failures)),
            "metrics": metrics,
            "order_rights": False,
        }
        doc = build_receipt(
            milestone="ARM-A-003",
            producer=PRODUCER,
            producer_version="1.0.0",
            source_commit=ctx["commit"],
            inputs={"request": scope, "held": held},
            dataset_digest=ctx["frame"]["receipt"]["dataset_digest"],
            configuration=policy,
            artifacts={"reservation": reservation, "metrics": metrics},
            result=result,
        ).as_dict()
        envelope = {
            "receipt": doc,
            "signature": mac(keys["risk"], doc["receipt_digest"]),
        }
        db.execute(
            "INSERT INTO paper_risk VALUES(?,?,?,?,?,?,?,?)",
            (
                intent_id,
                scope,
                portfolio,
                account["version"] if reservation else None,
                digest(account),
                pool,
                json.dumps(reservation) if reservation else None,
                json.dumps(envelope),
            ),
        )
        return envelope


VETO_CODES = set(
    """dislocated_market invalid_depth invalid_tick thin_depth unqualified_symbol
no_permitted_lot risk_changed qualification_mismatch qualification_expired unknown_margin_tier
unsupported_environment candidate_missing invalid_dependency admission_mismatch future_admission
unreconciled_or_unavailable stale_account intent_expired invalid_intent leverage_forbidden
invalid_account invalid_book expired_mandate unsupported_mandate incomplete_coverage
stale_or_disconnected unknown_account unknown_costs invalid_lot_range adapter_precision""".split()
)
