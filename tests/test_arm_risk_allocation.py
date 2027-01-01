from statistics import covariance, stdev
import numpy as np
import pytest
from bt.institutional.arm_risk_allocation import compare, METHODS, attribution


def case():
    legs = [
        dict(
            symbol=s,
            cluster="market",
            beta_bp={"market": 10000},
            side=side,
            lot_cents=10,
            min_lots=1,
            max_lots=40000,
            initial_bp=5000,
            maintenance_bp=1000,
            roundtrip_bp=4,
            gap_bp=500,
            current_lots=side * 100,
            forecast_bp=side * 10,
        )
        for s, side in zip(["A", "B"], [1, -1])
    ]
    return dict(
        legs=legs,
        cutoff_ms=120000,
        interval_ms=1000,
        source="1" * 64,
        equity_cents=100000,
        gross_bp=10000,
        target_bp=20,
        loss_bp=550,
        rows=[
            dict(
                end_ms=i * 1000,
                available_ms=i * 1000,
                bp=[30 * (-1) ** i, 60 * (-1) ** (i // 2)],
            )
            for i in range(1, 121)
        ],
    )


def test_oracles():
    c = case()
    r = compare(c)
    assert r["authority"] is False
    m = r["methods"]
    assert tuple(m) == METHODS
    assert all("unavailable" not in v for v in m.values())
    x, y = zip(*(row["bp"] for row in c["rows"]))
    assert r["estimates"]["sample"][0][1] == pytest.approx(covariance(x, y))
    for method in ("risk_parity", "maximum_diversification", "inverse_volatility"):
        assert m[method]["requested"] == pytest.approx([2 / 3, -1 / 3], abs=1e-6)
    for method in ("minimum_variance", "hierarchical_risk_parity"):
        assert m[method]["requested"] == pytest.approx([0.8, -0.2], abs=1e-6)
    assert m["expected_shortfall"]["requested"] == pytest.approx([1, 0])
    for k, v in m.items():
        a, b = v["lots"]
        assert a >= 0 and b <= 0
        p = [(a * i + b * j) / 10000 for i, j in zip(x, y)]
        sigma = stdev(p)
        assert v["after"]["vol_bp"] == pytest.approx(sigma)
        assert sum(v["after"]["component_bp"]) == pytest.approx(sigma, abs=1e-7)
        assert v["stress_bp"] == pytest.approx((a - b) * 504 / 10000)
    assert r["before"]["factor_exposure"]["market"] == 0
    assert m["cash"]["after"]["effective_legs"] is None
    assert m["volatility_target"]["after"]["vol_bp"] <= 20
    assert m["equal"]["mean_double_cost_bp"] == pytest.approx(-8)


def test_breaks():
    d = case()
    for row in d["rows"]:
        row["bp"][1] = row["bp"][0] * (1 if row["end_ms"] < 61000 else -1)
    assert compare(d)["estimates"]["unstable"]
    for row in d["rows"]:
        row["bp"][1] = row["bp"][0]
    assert compare(d)["estimates"]["rank"] == 1
    assert (
        attribution(np.ones((2, 2)), np.array([1, -1]), d["legs"])["effective_legs"]
        is None
    )
    d["legs"][1].pop("forecast_bp")
    assert "unavailable" in compare(d)["methods"]["robust"]
    d["gross_bp"] = 30000
    d["legs"][0]["gap_bp"] = 8000
    assert set(compare(d)["methods"]["equal"]["binding"]) == {
        "initial_collateral",
        "loss_budget",
        "cross_liquidation_stress",
    }
    d["rows"] = d["rows"][-15:]
    assert all(
        "unavailable" in v for k, v in compare(d)["methods"].items() if k != "cash"
    )
    d["rows"][0]["available_ms"] = 120001
    with pytest.raises(ValueError):
        compare(d)
    d = case()
    del d["rows"][1]
    with pytest.raises(ValueError, match="unaligned"):
        compare(d)
