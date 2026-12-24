import numpy as np
import pandas as pd
import pytest

from scripts.exploratory_lake_scan import panel, signals, walk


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
