"""VM1 paper-only qualification against immutable public listing evidence."""

from datetime import UTC, datetime
from decimal import Decimal

from bt.exec.adapters.bybit.instrument_cache import InstrumentSpec

from .receipt import digest

D = Decimal


def number(value):
    if isinstance(value, bool):
        raise ValueError("boolean_amount")
    amount = D(str(value))
    if (
        not amount.is_finite()
        or abs(amount) > D("1e18")
        or amount.as_tuple().exponent < -18
    ):
        raise ValueError("invalid_amount")
    return amount


def positive(value):
    amount = number(value)
    if amount <= 0:
        raise ValueError("nonpositive_amount")
    return amount


def instant(ms):
    if type(ms) is not int or ms <= 0:
        raise ValueError("invalid_clock")
    return datetime.fromtimestamp(ms / 1000, UTC)


def validate_environment(environment):
    """Validate adapter precision, settlement, simulation costs and margin tiers."""
    raw = environment["listing"]
    spec = InstrumentSpec.from_listing(raw, raw["symbol"])
    lot = raw["lotSizeFilter"]
    rates = environment["tiers"]
    if (
        environment["venue"] != "bybit"
        or environment["mode"] != "paper"
        or environment["account"] != "cross_one_way"
        or raw["contractType"] != "LinearPerpetual"
        or raw["quoteCoin"] != "USDT"
        or raw["settleCoin"] != "USDT"
        or raw["status"] != "Trading"
        or not environment["version"]
        or not rates
    ):
        raise ValueError("unsupported_environment")
    # Refuse adapter precision loss rather than rounding a venue constraint.
    for field, source in (
        (spec.tick_size, raw["priceFilter"]["tickSize"]),
        (spec.lot_size, lot["qtyStep"]),
        (spec.min_order_qty, lot["minOrderQty"]),
        (spec.max_order_qty, lot["maxOrderQty"]),
        (spec.min_notional_value, lot["minNotionalValue"]),
    ):
        if positive(field) != positive(source):
            raise ValueError("adapter_precision")
    if spec.max_order_qty < spec.min_order_qty:
        raise ValueError("invalid_lot_range")
    floor = D(0)
    for tier in rates:
        if (
            number(tier["notional_floor"]) != floor
            or positive(tier["notional_cap"]) <= floor
            or positive(tier["maximum_leverage"]) < 1
            or positive(tier["maintenance_margin_rate"]) >= 1
            or number(tier["maintenance_amount"]) < 0
            or not tier["tier"]
        ):
            raise ValueError("unknown_margin_tier")
        floor = positive(tier["notional_cap"])
    if (
        positive(environment["fee_rate"]) >= 1
        or positive(environment["funding_cap"]) >= 1
        or positive(environment["funding_interval_hours"])
        != positive(raw["fundingInterval"]) / 60
    ):
        raise ValueError("unknown_costs")
    return raw, lot, rates


def exam_key(environment):
    """Legacy paper scenarios for existing approvals and the research-first path."""
    raw, lot, rates = validate_environment(environment)
    return {
        "linear_long_two_100_to_110_usdt": "20",
        "inverse_long_100usd_100_to_200_base": "0.5",
        "settlement": raw["settleCoin"],
        "tick": raw["priceFilter"]["tickSize"],
        "lot": lot["qtyStep"],
        "minimum_quantity": lot["minOrderQty"],
        "minimum_notional": lot["minNotionalValue"],
        "limit_unfilled": "reserve_remaining",
        "reduce_only_flip": "reject",
        "margin": "cross_one_way",
        "leverage": "1",
        "tiers": digest(rates),
        "maintenance_first_rate": rates[0]["maintenance_margin_rate"],
        "mark_index_last": "liquidation_reference_trade",
        "liquidation_before_stop": "possible",
        "fee_per_1000": str(positive(environment["fee_rate"]) * 1000),
        "funding_per_1000_at_cap": str(positive(environment["funding_cap"]) * 1000),
        "partial_10_filled_4_pending": "6",
        "exit_rejection": "retain_risk_and_alert",
    }


def qualify(environment, exam, policy, row, now):
    expected = exam_key(environment)
    fingerprint = digest(environment)
    if (
        fingerprint != policy["environment"]
        or exam["environment"] != fingerprint
        or digest(exam) != policy["exam"]
        or exam["answers"] != expected
        or exam["agent_id"] != policy["agent_id"]
        or digest(environment["listing"]) != row["revision"]
        or environment["listing"]["symbol"] != row["symbol"]
    ):
        raise ValueError("qualification_mismatch")
    start, tested, end = (
        environment["observed_ms"],
        exam["tested_ms"],
        environment["expires_ms"],
    )
    if (
        not instant(start) <= instant(tested) <= instant(now) < instant(end)
        or end - start > 86400000
    ):
        raise ValueError("qualification_expired")


def member(environment, symbol):
    return environment["members"][symbol] if "members" in environment else environment


def qualified_member(environment, exams, policy, row, now):
    """Verify the approved bundle before selecting the listing's own exam."""
    symbol = row["symbol"]
    env = member(environment, symbol)
    if "members" in environment:
        if (
            digest(environment) != policy["environment"]
            or digest(exams) != policy["exam"]
            or set(exams) != set(environment["members"])
        ):
            raise ValueError("qualification_mismatch")
        exams = exams[symbol]
        policy = policy | {"environment": digest(env), "exam": digest(exams)}
    if env["version"] != policy["rule_version"]:
        raise ValueError("qualification_mismatch")
    qualify(env, exams, policy, row, now)
    return env
