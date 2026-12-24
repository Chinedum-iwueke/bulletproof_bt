import numpy as np
import pandas as pd

from scripts.episode_replication import STEP, WITNESSES, score, triggers


def test_first_crossing_not_future_low_or_repeated_shock():
    idx = pd.date_range("2025-01-01", periods=2100, freq=STEP, tz="UTC")
    close = pd.DataFrame(100.0, index=idx, columns=WITNESSES)
    close.iloc[900:, :2] = 95
    close.iloc[920:] = 90
    close.iloc[930:] = 80
    close.iloc[1000:] = 70
    close.iloc[2000:] = 60
    assert list(triggers(close)[1]) == [idx[920], idx[2000]]
    assert list(triggers(close.iloc[:925])[1]) == [idx[920]]
    assert list(triggers(close.drop(idx[918]))[1]) == [idx[2000]]


def test_replication_abstains_and_does_not_use_later_data():
    idx = pd.date_range("2025-01-01", periods=36 * 288, freq=STEP, tz="UTC")
    rng = np.random.default_rng(53)
    features = {
        k: pd.DataFrame({"ret": rng.normal(size=len(idx))}, index=idx)
        for k in ("A", "B")
    }
    market = pd.DataFrame({"stress": rng.random(len(idx))}, index=idx)
    trial = {
        "source": "A",
        "target": "B",
        "outcome": "return",
        "lead_bars": 1,
        "predictor": "ret",
        "regime": "stress",
    }
    at = idx[33 * 288]
    first = score(features, market, trial, at)
    assert first["status"] == "measured"
    features["B"].iloc[-100:] = 100
    assert score(features, market, trial, at) == first
    before = score(features, market, trial, at, preceding=True)
    assert before["status"] == "measured"
    features["B"].loc[at + STEP :] = 200
    assert score(features, market, trial, at, preceding=True) == before
    market.loc[at:] = 0
    assert score(features, market, trial, at)["status"] == "insufficient_regime_support"
    assert score(features, market.drop(at), trial, at)["status"] == "incomplete_window"
