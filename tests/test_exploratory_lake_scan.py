import numpy as np
import pandas as pd
import pytest

from scripts import exploratory_lake_scan as scanner
from scripts.exploratory_lake_scan import (
    adjust_family,
    conditional_bits,
    mutual_bits,
    panel,
    signals,
    walk,
)


def test_market_proxy_rejects_pair_overlap_before_loading(monkeypatch):
    start, end = pd.Timestamp("2025-01-01"), pd.Timestamp("2025-04-01")
    monkeypatch.setattr(
        scanner,
        "bound_inputs",
        lambda _: ({"research_timeframe": "5m"}, [{"instrument": "A"}], {}, start, end),
    )
    with pytest.raises(ValueError, match="exclude tested"):
        scanner.market_proxy(["run"], None, start, end, "5m", {"A", "B"})


def test_regime_signals_use_completed_bars_and_lagged_baselines():
    bars = pd.DataFrame(
        {"close": np.ones(300), "high": 1.01, "low": 0.99, "volume": 10.0}
    )
    bars.loc[288, "volume"] = 100
    bars.loc[289, "volume"] = 1
    bars.loc[290, "close"] = 0.98
    r = scanner.regime_signals(bars)
    assert r.unusual_activity.iloc[:288].isna().all()
    assert r.unusual_activity[288] > 0
    assert r.liquidity_contraction_proxy[289] > 0
    assert r.market_stress[290] > 0 and r.high_volatility[290] > 0


def test_regime_walk_finds_stress_only_lag_and_abstains_on_empty_state():
    rng = np.random.default_rng(743)
    step = pd.Timedelta(minutes=5)
    idx = pd.date_range("2025-01-01", periods=288 * 88 + 1, freq=step, tz="UTC")
    market = pd.DataFrame({"stress": rng.random(len(idx)), "inactive": 0}, index=idx)
    source = pd.DataFrame({"ret": rng.normal(size=len(idx))}, index=idx)
    target = pd.DataFrame(
        {
            "ret": (source.ret.shift(3) ** 2 - 1) * (market.stress.shift(1) > 0.8)
            + rng.normal(size=len(idx)) * 0.2
        },
        index=idx,
    )
    weights = rng.multinomial(10, [0.1] * 10, size=(399, 4)).reshape(399, 40)

    def run():
        return {
            (r["regime"], r["lead_bars"]): r
            for r in scanner.regime_walk(
                source, target, market, idx[0], idx[-1], step, "ret", False, weights
            )
        }

    results = run()
    best = results["stress", 3]
    assert best["folds_won"] == 4
    assert best["gain_inside"] > 0.25 and best["gain_outside"] < 0.05
    assert best["joint_p"] < 0.01
    assert results["stress", 1]["gain_inside"] < 0.05
    assert results["inactive", 3]["joint_p"] is None
    assert all(f["last_train_label"] < f["first_test_decision"] for f in best["folds"])
    market.iloc[-800:, 0] = 50
    assert run()["stress", 3]["folds"][:3] == best["folds"][:3]


def test_shared_regime_removes_apparent_dependence():
    state = np.repeat([0, 1], 8)
    x = state * 2 + np.tile([0, 0, 1, 1], 4)
    y = state * 2 + np.tile([0, 1], 8)
    groups = [np.flatnonzero(state == k) for k in (0, 1)]
    assert mutual_bits(x, y) == pytest.approx(1)
    assert conditional_bits(x, y, groups) == pytest.approx(0)
    assert conditional_bits(x, x, groups) == pytest.approx(1)


def test_conditional_locates_planted_lead_on_identical_decisions():
    rng = np.random.default_rng(213)
    step = pd.Timedelta(minutes=5)
    idx = pd.date_range("2025-01-01", periods=288 * 120 + 1, freq=step, tz="UTC")
    market = pd.Series(rng.uniform(size=len(idx)), index=idx)
    source = pd.DataFrame({"ret": rng.normal(size=len(idx))}, index=idx)
    target = pd.DataFrame(
        {
            "ret": source.ret.shift(3) ** 2
            + market.shift(1)
            + rng.normal(size=len(idx)) * 0.1,
            "vol": rng.uniform(size=len(idx)),
        },
        index=idx,
    )
    source = source.drop(idx[20000])

    def run(lead):
        return walk(
            source,
            target,
            idx[0],
            idx[-1],
            step,
            False,
            model="conditional",
            market=market,
            lead=lead,
        )

    best, wrong = run(3), run(1)
    assert best["excess_bits"] > 0.5
    assert best["shift_p"] == pytest.approx(1 / 15**4)
    assert abs(wrong["excess_bits"]) < 0.02
    assert best["folds_beating_both"] == 4
    assert best["gain_vs_controlled"] > 0.25
    for f, g in zip(best["folds"], wrong["folds"], strict=True):
        assert f["test"] == g["test"] == sum(f["regime_counts"])
        assert f["last_train_label"] < f["first_test_decision"]
    market.iloc[-600:] = 100
    assert run(3)["folds"][:3] == best["folds"][:3]
    market[:] = 0
    assert run(3)["shift_p"] is None


def test_mi_bits_and_family_correction():
    x = np.array([0, 0, 1, 1])
    assert mutual_bits(x, x) == pytest.approx(1)
    assert mutual_bits(x, np.array([0, 1, 0, 1])) == pytest.approx(0)
    rows = [{"shift_p": p} for p in (0.012, 0.01, None, 0.3)]
    adjust_family(rows)
    assert [r.get("holm_p") for r in rows] == [0.04, 0.04, None, 0.6]


def test_mi_detects_nonlinear_lag_without_linear_correlation():
    rng = np.random.default_rng(780)
    step = pd.Timedelta(minutes=15)
    idx = pd.date_range("2025-01-01", periods=96 * 120 + 1, freq=step, tz="UTC")
    x = pd.DataFrame({"ret": rng.normal(size=len(idx))}, index=idx)
    noise = pd.DataFrame({"ret": rng.normal(size=len(idx))}, index=idx)
    y = x.shift(1) ** 2 + noise * 0.1

    def run(target):
        return walk(x, target, idx[0], idx[-1], step, False, model="dependence")

    result = run(y)
    assert result["excess_bits"] > 0.6
    assert result["gain_vs_linear_peer"] > 0.4
    assert result["folds_beating_both"] == 4
    assert result["shift_p"] < 0.01
    for fold in result["folds"]:
        assert abs(fold["pearson"]) < 0.2 and abs(fold["spearman"]) < 0.2
        assert len(fold["day_shift_bits"]) == 15
        assert fold["last_train_label"] < fold["first_test_decision"]
    assert abs(run(noise)["excess_bits"]) < 0.02
    assert run(noise * 0)["shift_p"] is None
    y.iloc[-800:] = 800
    assert run(y)["folds"][:3] == result["folds"][:3]
    gap = idx[96 * 65]
    missing = run(y.drop(gap))
    assert missing["folds"][0]["test"] == result["folds"][0]["test"] - 2
    assert missing["folds"][0]["edges"] == result["folds"][0]["edges"]


def test_expanding_ridge_recovers_lag_and_does_not_see_future():
    rng = np.random.default_rng(12)
    index = pd.date_range("2025-01-01", periods=4800, freq="5min", tz="UTC")
    x = pd.DataFrame({"ret": rng.normal(size=len(index))}, index=index)
    y = x.shift(1) * 0.7 + rng.normal(size=(len(index), 1)) * 0.3

    def run():
        return walk(x, y, index[0], index[-1], pd.Timedelta(minutes=5), False)

    r = run()
    assert r["relative_mse_reduction"] > 0.7
    assert r["folds_improved"] == 4
    for f in r["folds"]:
        assert f["last_train_label"] < f["first_test_decision"]
        assert f["last_test_label"] < index[-1].isoformat()
    x.iloc[-400:] = 900
    y.iloc[-400:] = -45
    assert run()["folds"][:3] == r["folds"][:3]


def test_boost_finds_nonlinear_lag_without_looking_ahead():
    pytest.importorskip("sklearn")
    rng = np.random.default_rng(57)
    idx = pd.date_range("2025-01-01", periods=4800, freq="5min", tz="UTC")
    x = pd.DataFrame({"ret": rng.normal(size=len(idx))}, index=idx)
    y = x.shift(1).pow(2) + rng.normal(size=(len(idx), 1)) * 0.15

    def run(model):
        return walk(x, y, idx[0], idx[-1], pd.Timedelta(minutes=5), False, model=model)

    linear = run("ridge")
    nonlinear = run("boost")
    assert nonlinear["folds_improved"] == 4
    assert nonlinear["relative_mse_reduction"] > linear["relative_mse_reduction"] + 0.5
    x.iloc[-300:] = -100
    y.iloc[-300:] = 100
    assert run("boost")["folds"][:3] == nonlinear["folds"][:3]


def test_gap_is_not_a_return_and_insufficient_support_abstains():
    index = pd.date_range("2025-01-01", periods=100, freq="5min", tz="UTC")
    bars = pd.DataFrame(
        {"close": 1.0, "volume": 10.0, "high": 1.0, "low": 1.0}, index=index
    )
    bars.iloc[32] = np.nan
    x = signals(bars)
    assert x.ret.iloc[32:34].isna().all()
    assert (
        walk(x, x, index[0], index[-1], pd.Timedelta(minutes=5), True)[
            "relative_mse_reduction"
        ]
        is None
    )


def test_wrong_panel_digest_fails_before_loading(tmp_path):
    path = tmp_path / "A.parquet"
    path.touch()
    with pytest.raises(ValueError, match="digest"):
        panel(
            {"instrument": "A.parquet", "path": str(path), "sha256": "0" * 64},
            tmp_path,
            None,
            None,
            "5m",
        )
