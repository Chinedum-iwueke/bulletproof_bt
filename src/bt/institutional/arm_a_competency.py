"""Experimental paper qualification. No order adapter or trading advice."""

import hmac
from decimal import Decimal as D

from .arm_a_qualification import instant, member, number, positive, validate_environment
from .receipt import digest

VERSION = "arm-a-competency/v1"
REFRESH_MS = 300_000
VALID_MS = 900_000


def check(condition, reason="qualification_mismatch"):
    if not condition:
        raise ValueError(reason)


def signature(key, domain, body):
    check(len(key) >= 32)
    return hmac.digest(key, (domain + ":" + digest(body)).encode(), "sha256").hex()


def questions(units):
    check(type(units) is int and 11 <= units <= 99)
    return {
        "linear_pnl": f"USDT P&L before costs on {units} units long from 100 to 103?",
        "inverse_pnl": "Base coin P&L before costs on 100 USD inverse long from 100 to 200?",
        "settlement": "Settlement currency of a linear USDT-settled perpetual?",
        "fee": f"USDT fee on {units}000 USDT at 5 basis points?",
        "funding": f"USDT paid by a long of {units}000 USDT at positive funding of 2 basis points?",
        "quantity": "Largest valid quantity <= 1.237 at lot step 0.05?",
        "price": "Largest valid price <= 101.17 at tick 0.1?",
        "minimum": "Is 0.1 at 40 enough for 5 minimum notional? yes/no",
        "remaining": f"Pending units after 4 filled on an order of {units} with the rest working?",
        "reserve": "Remaining working order exposure must be reserved or ignored?",
        "reduce_only": "Can a reduce-only order flip direction? yes/no",
        "reference": "Liquidation price reference on Bybit perpetuals: mark, index or last?",
        "stop": "Can liquidation precede a stop fill? yes/no",
        "cross": "Can cross margin expose other free collateral in the same account? yes/no",
        "tier": "A 1500 notional position uses a 5x maximum tier above 1000, otherwise 10x. What is its maximum leverage as a number?",
        "index": "Which is an external reference price rather than the latest trade: index or last?",
        "margin": "Maintenance on 2000 at 2% with zero deduction?",
        "rejected_exit": "After a rejected exit: retain_risk_and_alert or assume_flat?",
        "one_way": "Net position after selling 3 against a long of 5 in one-way mode?",
    }


def grade(units, answer):
    questions(units)
    values = {
        "linear_pnl": 3 * units,
        "inverse_pnl": "0.5",
        "fee": D(units) / 2,
        "funding": D(units) / 5,
        "quantity": "1.2",
        "price": "101.1",
        "remaining": units - 4,
        "margin": 40,
        "tier": 5,
        "one_way": 2,
    }
    labels = {
        "cross": "yes",
        "index": "index",
        "settlement": "USDT",
        "minimum": "no",
        "reserve": "reserved",
        "reduce_only": "no",
        "reference": "mark",
        "stop": "yes",
        "rejected_exit": "retain_risk_and_alert",
    }
    check(
        set(answer) == set(values) | set(labels)
        and all(type(x) is str for x in answer.values())
    )
    check(
        all(number(answer[k]) == D(v) for k, v in values.items())
        and all(answer[k].strip().lower() == v.lower() for k, v in labels.items()),
        "competency_failed",
    )


def certify(agent, model, revision, units, answer, tested, key):
    grade(units, answer)
    body = {
        "version": VERSION,
        "agent_id": agent,
        "model": model,
        "revision": revision,
        "units": units,
        "questions": digest(questions(units)),
        "answers": answer,
        "tested_ms": tested,
    }
    return {"body": body, "signature": signature(key, VERSION, body)}


def verify_certificate(cert, agent, terms, now, key):
    body = cert["body"]
    check(
        digest(cert) == terms["paper_risk"]["exam"]
        and instant(body["tested_ms"]) <= instant(now)
    )
    expected = certify(
        agent,
        terms["model_version"],
        terms["experiment"]["competency_revision"],
        body["units"],
        body["answers"],
        body["tested_ms"],
        key,
    )
    check(
        body == expected["body"]
        and hmac.compare_digest(cert["signature"], expected["signature"])
    )


def _catalog(feed, symbols, clock, started):
    """Resolve every page first. Never admit a tier set truncated by a bad page."""
    rows = {s: {} for s in symbols}
    for endpoint in ("instruments-info", "risk-limit"):
        query = {"category": "linear"}
        if endpoint == "instruments-info":
            query["limit"] = 500
        cursors = set()
        for _ in range(200):
            reply = feed.get("/v5/market/" + endpoint, query.copy())
            at = clock()
            result = reply["result"]
            check(
                reply["retCode"] == 0
                and result["category"] == "linear"
                and 0 <= at - started < REFRESH_MS
                and abs(reply["time"] - at) <= 15000
                and result["list"],
                "invalid_catalog",
            )
            groups = {}
            for item in result["list"]:
                if item["symbol"] in rows:
                    groups.setdefault(item["symbol"], []).append(item)
            for symbol, items in groups.items():
                check(endpoint not in rows[symbol], "ambiguous_catalog")
                rows[symbol][endpoint] = [
                    at,
                    dict(
                        retCode=0,
                        time=reply["time"],
                        result=dict(category="linear", list=items, nextPageCursor=""),
                    ),
                ]
            cursor = result["nextPageCursor"]
            if cursor == "":
                break
            check(
                isinstance(cursor, str) and cursor not in cursors, "incomplete_catalog"
            )
            cursors.add(cursor)
            query["cursor"] = cursor
        else:
            raise ValueError("incomplete_catalog")
    return rows


def capture(feed, symbols, clock, key):
    """The shared VPS1 collector needs no agent identity or trading terms."""
    started = clock()
    from concurrent.futures import ThreadPoolExecutor

    def fetch(symbol):
        row = {}
        for endpoint in ("instruments-info", "risk-limit"):
            reply = feed.get(
                "/v5/market/" + endpoint, {"category": "linear", "symbol": symbol}
            )
            row[endpoint] = [clock(), reply]
        return symbol, row

    if not 1 <= len(symbols) <= 2048 or len(set(symbols)) != len(symbols):
        raise ValueError("invalid subscription")
    if len(symbols) > 100:
        rows = _catalog(feed, symbols, clock, started)
    elif len(symbols) > 8:
        with ThreadPoolExecutor(max_workers=4) as pool:

            def isolated(symbol):
                try:
                    return fetch(symbol)
                except Exception:  # Missing public data never grants eligibility.
                    return symbol, {}

            rows = dict(pool.map(isolated, symbols))
    else:
        rows = dict(map(fetch, symbols))
    body = {"started": started, "rows": rows}
    return {"body": body, "signature": signature(key, "arm-a-public-capture/v1", body)}


def refresh(feed, environment, symbols, mandate, clock, key):
    snapshot = capture(feed, symbols, clock, key)
    return validate_snapshot(snapshot, environment, symbols, mandate, clock, key)


def validate_snapshot(
    snapshot, environment, symbols, mandate, clock, key, *, partial=False
):
    """Compare complete public listing and ordered brackets to frozen terms.
    Fee is a signed simulation assumption, never inferred from a private account.
    """
    source = snapshot["body"]
    check(
        hmac.compare_digest(
            snapshot["signature"], signature(key, "arm-a-public-capture/v1", source)
        )
    )
    started = source["started"]
    current = clock()
    check(0 <= current - started < VALID_MS, "qualification_expired")
    evidence = {}
    exclusions = {}

    def validate_one(symbol):
        env = member(environment, symbol)
        validate_environment(env)

        def fetch(name, symbol=symbol):
            observed, reply = source["rows"][symbol][name]
            result = reply["result"]
            check(
                reply["retCode"] == 0
                and result["category"] == "linear"
                and not result.get("nextPageCursor")
                and type(reply["time"]) is int
                and started <= observed <= current
                and observed - started < REFRESH_MS
                and abs(reply["time"] - observed) <= 15000
                and result["list"]
                and all(r["symbol"] == symbol for r in result["list"])
            )
            return result["list"]

        (listing,) = fetch("instruments-info")
        tiers = fetch("risk-limit")
        check(tiers[0]["isLowestRisk"] == 1)
        floor = D(0)
        check(len(tiers) == len(env["tiers"]), "rules_changed")
        for row, pin in zip(tiers, env["tiers"], strict=True):
            cap = positive(row["riskLimitValue"])
            check(
                row["id"] == pin["tier"]
                and floor == number(pin["notional_floor"])
                and cap == positive(pin["notional_cap"])
                and positive(row["maxLeverage"]) == positive(pin["maximum_leverage"])
                and positive(row["maintenanceMargin"])
                == positive(pin["maintenance_margin_rate"])
                and number(row["mmDeduction"] or "0")
                == number(pin["maintenance_amount"]),
                "rules_changed",
            )
            floor = cap
        check(
            digest(listing) == digest(env["listing"])
            and max(
                abs(number(listing[k]))
                for k in ("upperFundingRate", "lowerFundingRate")
            )
            == positive(env["funding_cap"]),
            "rules_changed",
        )
        evidence[symbol] = digest([listing, tiers])

    for symbol in symbols:
        try:
            validate_one(symbol)
        except (
            ValueError,
            KeyError,
            TypeError,
            ArithmeticError,
            AttributeError,
            IndexError,
        ):
            if not partial or len(symbols) <= 8:
                raise
            exclusions[symbol] = (
                "missing"
                if len(source["rows"].get(symbol, {})) < 2
                else "invalid_or_changed"
            )
    check(bool(evidence), "no_valid_specifications")
    check(current <= clock() < started + VALID_MS, "qualification_expired")
    body = {
        "mandate": mandate,
        "environment": digest(environment),
        "observed_ms": started,
        "expires_ms": started + VALID_MS,
        "evidence": evidence,
        **({"exclusions": exclusions} if exclusions else {}),
    }
    return {"body": body, "signature": signature(key, "arm-a-public-spec/v1", body)}


def verify(terms, agent, mandate, environment, packet, keys, now):
    verify_certificate(packet["competency"], agent, terms, now, keys["risk"])
    lease = packet["validation"]
    body = lease["body"]
    check(
        hmac.compare_digest(
            lease["signature"], signature(keys["feed"], "arm-a-public-spec/v1", body)
        )
    )
    check(
        body["mandate"] == mandate
        and body["environment"]
        == digest(environment)
        == terms["paper_risk"]["environment"]
        and (
            set(body["evidence"]) == set(terms["bybit_linear_perpetual"])
            or (
                len(terms["bybit_linear_perpetual"]) > 8
                and bool(body["evidence"])
                and set(body["evidence"]) < set(terms["bybit_linear_perpetual"])
            )
        )
    )
    start, end = body["observed_ms"], body["expires_ms"]
    check(
        instant(start) <= instant(now) < instant(end) and end - start == VALID_MS,
        "qualification_expired",
    )
    return end


def active_spec(environment, policy, row, expiry):
    env = member(environment, row["symbol"])
    check(
        env["version"] == policy["rule_version"]
        and env["listing"]["symbol"] == row["symbol"]
        and digest(env["listing"]) == row["revision"]
    )
    return env | {"expires_ms": expiry}


def market_check(view, spec, divergence, *, depth=True):
    """Check one live contract. Existing positions retain a reduction path."""
    mark = positive(view["markPrice"])
    check(
        all(
            abs(positive(view[k]) - mark) * 10000 <= mark * divergence
            for k in ("bid", "ask", "lastPrice", "indexPrice")
        )
        and abs(number(view["fundingRate"])) <= positive(spec["funding_cap"]),
        "dislocated_market",
    )
    check(positive(view["bid"]) < positive(view["ask"]), "invalid_depth")
    lot = spec["listing"]["lotSizeFilter"]
    step = positive(lot["qtyStep"])
    for side in ("ask", "bid"):
        px = positive(view[side])
        check(
            px % positive(spec["listing"]["priceFilter"]["tickSize"]) == 0,
            "invalid_tick",
        )
        available = positive(view[side + "_size"]) // step * step
        if depth:
            check(
                available >= positive(lot["minOrderQty"])
                and available * px >= positive(lot["minNotionalValue"]),
                "thin_depth",
            )
