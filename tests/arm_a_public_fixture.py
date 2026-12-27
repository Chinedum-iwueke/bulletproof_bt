"""Synthetic public exchange and model response fixtures."""

from bt.institutional import arm_a_competency as competency
from bt.institutional.receipt import digest
from tests.test_arm_a_coverage import NOW


class Public:
    def __init__(self, env, at):
        self.env = env
        self.at = at
        self.margin = "0.05"
        self.cursor = ""

    def get(self, path, query):
        name = query["symbol"]
        listing = competency.member(self.env, name)["listing"]
        tier = {
            "symbol": name,
            "id": 1,
            "isLowestRisk": 1,
            "riskLimitValue": "10000",
            "maxLeverage": "10",
            "maintenanceMargin": self.margin,
            "mmDeduction": "",
        }
        return {
            "retCode": 0,
            "time": self.at,
            "result": {
                "category": "linear",
                "nextPageCursor": self.cursor,
                "list": [listing if path.endswith("instruments-info") else tier],
            },
        }


def renew(env, mandate, at, keys):
    symbols = list(env["members"]) if "members" in env else ["BTCUSDT"]
    return competency.refresh(
        Public(env, at), env, symbols, mandate, lambda: at, keys["feed"]
    )


def enroll(ctx, contract, keys):
    terms = contract["terms"]
    terms["experiment"]["competency_revision"] = "a" * 64
    env = ctx["environment"]
    for symbol in terms["bybit_linear_perpetual"]:
        spec = competency.member(env, symbol)
        spec["listing"].update(upperFundingRate="0.001", lowerFundingRate="-0.001")
        spec.update(observed_ms=NOW - 3 * 86400000, expires_ms=NOW - 2 * 86400000)
        row = next(
            r
            for r in ctx["frame"]["receipt"]["result"]["rows"]
            if r["symbol"] == symbol and r["listing_id"].startswith("bybit:linear:")
        )
        row["revision"] = digest(spec["listing"])
    from tests.test_arm_a_execution import resign

    resign(ctx["frame"], keys["feed"])
    answer = {
        "linear_pnl": "60",
        "inverse_pnl": "0.5",
        "fee": "10",
        "funding": "4",
        "quantity": "1.20",
        "price": "101.1",
        "minimum": "no",
        "remaining": "16",
        "reserve": "reserved",
        "reduce_only": "no",
        "settlement": "USDT",
        "reference": "mark",
        "stop": "yes",
        "margin": "40",
        "tier": "5",
        "cross": "yes",
        "index": "index",
        "rejected_exit": "retain_risk_and_alert",
        "one_way": "2",
    }
    cert = competency.certify(
        contract["agent_id"],
        "offline",
        "a" * 64,
        20,
        answer,
        NOW - 3 * 86400000,
        keys["risk"],
    )
    terms["paper_risk"].update(environment=digest(env), exam=digest(cert))
    ctx["exam"] = {"competency": cert}
