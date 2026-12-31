"""Pure research tools. Only paired numbers cross the arithmetic process boundary."""

import json
import subprocess
import sys
import tempfile
from decimal import Decimal, localcontext
from pathlib import Path

from .arm_risk import require, stress
from .arm_risk_study import calculate
from .receipt import digest

METHODS = ("fixed_fractional_bps", "volatility_target_bps")


def history(rows, start, stop, expression):
    require(
        type(start) is type(stop) is int and 0 <= start < stop <= len(rows) <= 10000,
        "window_bounds",
    )
    require(
        type(expression) is str
        and 1 <= len(expression) <= 160
        and expression.isascii(),
        "expression_bounds",
    )
    payload = json.dumps(
        {"expression": expression, "rows": [[x, y] for _, x, y in rows[start:stop]]},
        allow_nan=False,
    )
    with tempfile.TemporaryDirectory() as cwd:
        result = subprocess.run(
            [
                sys.executable,
                "-IS",
                str(Path(__file__).resolve().with_name("arm_risk_formula.py")),
            ],
            input=payload,
            text=True,
            env={},
            cwd=cwd,
            timeout=4,
            check=True,
            capture_output=True,
            close_fds=True,
        )
    return json.loads(result.stdout)


def compare(
    a, data, at, key, facts, fixed_bps, volatility_bps, loss_bps, extra_gap_bps
):
    # Base checks always use the original signed envelope. The extra test
    # only increases the adverse shock and can never authorize an order.
    require(
        all(
            type(v) is int and v > 0
            for v in (fixed_bps, volatility_bps, loss_bps, extra_gap_bps)
        )
        and fixed_bps != volatility_bps
        and extra_gap_bps <= 2000
        and (a["gap_bps"] + extra_gap_bps) * 2 + a["slippage_bps"] * 4 < 10000,
        "invalid_contrast",
    )
    results = {}
    for method, cap in zip(METHODS, (fixed_bps, volatility_bps), strict=True):
        choice = dict(method=method, allocation_bps=cap, stressed_loss_bps=loss_bps)
        base = calculate(a, data, at, key, choice)
        require(
            base["input_digest"] == facts["input_digest"]
            and base["status"] in ("proposed", "rejected"),
            "unexpected_baseline",
        )
        account = base["account"]
        bound = a | {
            "gap_bps": a["gap_bps"] + extra_gap_bps,
            "ceiling_bps": cap,
            "loss_cents": account["equity_cents"] * loss_bps // 10000,
        }
        if a.get("controls"):
            bound.update(
                {k: base["feasibility"][k] for k in ("gross_cents", "loss_cents")}
            )
        with localcontext() as ctx:
            ctx.prec = 60
            request = Decimal(account["equity_cents"]) * cap / 10000
            shocks = [
                stress(bound, spec, account, request)
                for spec in base["specifications"].values()
            ]
        failures = sorted({v for s in shocks for v in s["vetoes"]})
        results[method] = choice | {
            "baseline": digest(base),
            **(
                {
                    "two_sided": len(
                        base.get("executable_at_snapshot", base["prices"])
                    ),
                    "extreme_loss_cents": max(
                        c["stress"]["matrix"]["short_squeeze"]["loss_cents"]
                        for c in base["cases"].values()
                    ),
                }
                if a.get("controls")
                else {}
            ),
            "reasons": base["reasons"],
            "shock_vetoes": failures,
            "eligible": not failures and base["status"] == "proposed",
            "paths": base["paths"],
            "baseline_loss_cents": max(
                c["stress"]["worst_loss_cents"] for c in base["cases"].values()
            ),
            "shock_loss_cents": max(s["worst_loss_cents"] for s in shocks),
            "shock_headroom_cents": min(s["worst_headroom_cents"] for s in shocks),
        }
    return results
