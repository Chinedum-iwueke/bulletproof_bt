"""ARM-RISK-017..020. Research only. Returns, shocks and fees in bp per observation.
Weights are fractions of initial equity. Positions are whole signed lots.
"""

import numpy as np
from scipy.cluster.hierarchy import linkage, leaves_list
from scipy.spatial.distance import squareform
from scipy.optimize import minimize, linprog
from .receipt import digest, is_sha256

VERSION = "arm-risk-allocation/v1"
METHODS = (
    "cash",
    "equal",
    "fixed_fractional",
    "inverse_volatility",
    "volatility_target",
    "minimum_variance",
    "risk_parity",
    "hierarchical_risk_parity",
    "maximum_diversification",
    "expected_shortfall",
    "fractional_kelly",
    "robust",
    "mean_variance",
)


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def whole(v, low, high=10**10):
    check(type(v) is int and low <= v <= high, "invalid integer")
    return v


def values(x):
    return np.round(x, 9).tolist()


def covariance(x):
    sample = np.cov(x, rowvar=False, ddof=1)
    sd = np.sqrt(np.diag(sample))
    check(np.min(sd) > 1e-8, "constant asset")
    shrunk = 0.75 * sample + 0.25 * np.diag(sd**2)
    corr = sample / np.outer(sd, sd)
    halves = np.array_split(x, 2)
    shift = None
    if all(np.min(np.std(h, axis=0)) > 1e-8 for h in halves):
        shift = float(
            np.max(np.abs(np.corrcoef(halves[0].T) - np.corrcoef(halves[1].T)))
        )
    return shrunk, dict(
        n=len(x),
        sample=values(sample),
        shrunk=values(shrunk),
        diagonal_shrinkage=0.25,
        rank=int(np.linalg.matrix_rank(sample)),
        correlation=values(corr),
        max_half_correlation_change=shift,
        unstable=shift is None or shift > 0.4,
        estimator="fixed 25% diagonal shrinkage, aligned non-overlapping rows",
    )


def attribution(c, w, legs):
    variance = float(w @ c @ w)
    sigma = np.sqrt(max(variance, 0.0))
    marginal = c @ w / sigma if sigma > 1e-10 else np.zeros(len(w))
    contribution = w * marginal
    total = np.abs(contribution).sum()
    groups = {}
    factors = {}
    for i, leg in enumerate(legs):
        group = leg["cluster"]
        groups[group] = groups.get(group, 0.0) + float(contribution[i])
        for key, beta in leg["beta_bp"].items():
            factors[key] = factors.get(key, 0.0) + float(w[i] * beta / 10000)
    check(abs(contribution.sum() - sigma) < 1e-7, "risk reconciliation")
    return dict(
        vol_bp=float(sigma),
        marginal_bp=values(marginal),
        component_bp=values(contribution),
        effective_legs=float(total**2 / (contribution @ contribution))
        if total
        else None,
        cluster_component_bp=groups,
        factor_exposure=factors,
        adverse_perfect_correlation_bp=float(abs(w) @ np.sqrt(c.diagonal())),
    )


def hrp(c):
    sd = np.sqrt(c.diagonal())
    distance = np.sqrt(np.maximum(0, (1 - c / np.outer(sd, sd)) / 2))
    order = leaves_list(linkage(squareform(distance, checks=False), method="single"))
    w = np.ones(len(c))

    def variance(ids):
        inv = 1 / c.diagonal()[ids]
        u = inv / inv.sum()
        return u @ c[np.ix_(ids, ids)] @ u

    def split(ids):
        if len(ids) < 2:
            return
        left, right = ids[: len(ids) // 2], ids[len(ids) // 2 :]
        l, r = variance(left), variance(right)
        w[left] *= r / (l + r)
        w[right] *= l / (l + r)
        split(left)
        split(right)

    split(order)
    return w


def optimise(method, c, x, mu, gross, target, budget, shock):
    n = len(c)
    sd = np.sqrt(c.diagonal())
    equal = np.ones(n) / n
    inv = 1 / sd
    inv /= inv.sum()
    if method == "cash":
        return equal * 0
    if method == "equal":
        return equal * gross
    if method == "inverse_volatility":
        return inv * gross
    if method == "volatility_target":
        return inv * min(gross, target / np.sqrt(inv @ c @ inv))
    if method == "fixed_fractional":
        return np.minimum(gross * equal, budget * equal / shock)
    if method == "hierarchical_risk_parity":
        return hrp(c) * gross
    if method == "expected_shortfall":
        # Rockafellar-Uryasev empirical CVaR with free loss threshold.
        from scipy.sparse import hstack, eye

        t = len(x)
        check(t >= 100, "fewer than five tail observations")
        result = linprog(
            np.r_[np.zeros(n), 1, np.ones(t) * 20 / t],
            A_ub=hstack([-x, -np.ones((t, 1)), -eye(t)]),
            b_ub=np.zeros(t),
            A_eq=[np.r_[np.ones(n), np.zeros(t + 1)]],
            b_eq=[gross],
            bounds=[(0, gross)] * n + [(None, None)] + [(0, None)] * t,
            method="highs",
            options={"time_limit": 3},
        )
        check(result.success, "tail solver")
        return result.x[:n]
    constraint = "eq"
    if method == "risk_parity":

        def objective(w):
            part = w * (c @ w)
            return np.sum((part / part.sum() - 1 / n) ** 2) if part.sum() > 0 else 1.0
    elif method == "maximum_diversification":

        def objective(w):
            return -(w @ sd) / max(1e-12, np.sqrt(w @ c @ w))
    elif method == "minimum_variance":

        def objective(w):
            return (w @ c @ w) / sd.max() ** 2
    else:
        check(
            method in ("fractional_kelly", "robust", "mean_variance")
            and mu is not None,
            "missing forward assumptions",
        )
        constraint = "ineq"

        def objective(w):
            if method == "fractional_kelly":
                # Half Kelly, quadratic small-return approximation.
                return w @ c @ w / 10000 - w @ mu
            penalty = 1.96 * np.sqrt(w @ c @ w / len(x)) if method == "robust" else 0.0
            return 0.5 * (w @ c @ w) / target - w @ mu + penalty

    result = minimize(
        objective,
        inv * gross,
        method="SLSQP",
        bounds=[(0, gross)] * n,
        constraints=[{"type": constraint, "fun": lambda w: gross - w.sum()}],
        options={"ftol": 1e-12, "maxiter": 500},
    )
    check(result.success and result.x.sum() <= gross + 1e-7, "optimizer failed")
    if method == "risk_parity":
        check(result.fun < 1e-8, "parity residual")
    return result.x


def compare(case):
    legs = case["legs"]
    n = len(legs)
    check(2 <= n <= 24 and len(set(l["symbol"] for l in legs)) == n, "asset alignment")
    cutoff = whole(case["cutoff_ms"], 1, 10**15)
    interval = whole(case["interval_ms"], 1)
    equity = whole(case["equity_cents"], 1)
    gross = whole(case["gross_bp"], 1, 100000) / 10000
    target = whole(case["target_bp"], 1, 10000)
    budget = whole(case["loss_bp"], 1, 10000)
    rows = case["rows"]
    check(2 <= len(rows) <= 4096 and is_sha256(case["source"]), "history bounds")
    prev = None
    for row in rows:
        stamp = whole(row["end_ms"], 1, cutoff)
        whole(row["available_ms"], stamp, cutoff)
        check(
            (prev is None or stamp - prev == interval) and len(row["bp"]) == n,
            "unaligned",
        )
        for r in row["bp"]:
            whole(r, -10000, 100000)
        prev = stamp
    check(cutoff - prev <= interval, "stale window")

    def vector(key, low, high=10**10):
        return np.array([whole(l[key], low, high) for l in legs], dtype=float)

    lot = vector("lot_cents", 1) / equity
    side = vector("side", -1, 1)
    check(all(abs(side) == 1), "direction")
    cost = vector("roundtrip_bp", 0, 10000)
    shock = vector("gap_bp", 1, 100000) + cost
    initial = vector("initial_bp", 1, 10000)
    maintenance = vector("maintenance_bp", 1, 10000)
    check(all(maintenance < initial), "margin tiers")
    cap = vector("max_lots", 1)
    minimum = vector("min_lots", 1)
    before = vector("current_lots", -(10**9)) * lot
    for l in legs:
        check(
            l["cluster"] and l["symbol"] and len(l["beta_bp"]) <= 16, "missing grouping"
        )
        for beta in l["beta_bp"].values():
            whole(beta, -100000, 100000)
    x = np.array([r["bp"] for r in rows], dtype=float)
    mu = (
        vector("forecast_bp", -10000, 10000) * side - cost
        if all("forecast_bp" in l for l in legs)
        else None
    )
    result = dict(
        version=VERSION,
        case=digest(case),
        authority=False,
        methods={},
        units="bp of starting equity per interval",
    )
    try:
        check(len(rows) >= max(30, 3 * n), "insufficient history")
        c, result["estimates"] = covariance(x)
        result["before"] = attribution(c, before, legs)
    except ValueError as error:
        result["methods"] = {m: dict(unavailable=str(error)) for m in METHODS[1:]}
        result["methods"]["cash"] = dict(lots=[0] * n, feasible=True, stress_bp=0)
        return result
    signed = c * np.outer(side, side)
    for m in METHODS:
        try:
            w = optimise(m, signed, x * side - cost, mu, gross, target, budget, shock)
            count = np.floor(w / lot + 1e-10)
            weights = count * lot
            reasons = []

            def bind(bad, label):
                if bad:
                    reasons.append(label)

            bind(any((w > 1e-9) & (count < minimum)), "minimum_lot")
            bind(any(count > cap), "tier_cap")
            bind(weights.sum() > gross + 1e-10, "gross")
            bind(weights @ (initial + cost) > 10000, "initial_collateral")
            bind(weights @ (maintenance + shock) >= 10000, "cross_liquidation_stress")
            bind(weights @ shock > budget, "loss_budget")
            actual = weights * side
            net = x @ actual - weights @ cost
            tail = max(1, int(np.ceil(len(net) * 0.05)))
            result["methods"][m] = dict(
                requested=values(w * side),
                lots=(count * side).astype(int).tolist(),
                feasible=not reasons,
                binding=reasons,
                stress_bp=float(weights @ shock),
                cost_bp=float(weights @ cost),
                mean_net_bp=float(net.mean()),
                mean_double_cost_bp=float(net.mean() - weights @ cost),
                historical_tail_loss_bp=float(-np.sort(net)[:tail].mean()),
                after=attribution(c, actual, legs),
            )
        except ValueError as error:
            result["methods"][m] = dict(unavailable=str(error))
    return result
