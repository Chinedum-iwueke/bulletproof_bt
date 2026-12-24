import numpy as np
import pandas as pd

from scripts.disc010_diagnostic import episodes


def test_selection_ignores_outcome_and_reports_missing_analogues():
    step = pd.Timedelta(minutes=5)
    times = pd.date_range("2025-01-01", periods=288*120, freq=step, tz="UTC")
    data = pd.DataFrame({"x": np.arange(len(times)) % 100, "effect": 0.1}, index=times)
    trial = {"target_horizon_bars": 2, "lookback_bars": 3, "tail_quantile": 0.9}

    def summary(values):
        return {"support": len(values), "mean_signed_return": float(values.mean()) if len(values)>=40 else None}

    result = episodes(data, trial, step, summary)
    assert result["status"] == "measured"
    stamps = [pd.Timestamp(p["at"]) for p in result["pairs"]]
    assert len(stamps) == 4
    assert all(b-a >= pd.Timedelta(days=14)+3*step for a,b in zip(stamps,stamps[1:]))
    alternative = episodes(data.assign(effect=-0.5), trial, step, summary)
    assert [pd.Timestamp(p["at"]) for p in alternative["pairs"]] == stamps
    cutoff = np.percentile(data.x.iloc[:288*30],90)
    for at,pair in zip(stamps,result["pairs"]):
        assert pair["after"]["support"] == sum(
            (data.loc[at:at+pd.Timedelta(days=7)-3*step,"x"] >= cutoff)
        )
    for short in (data.iloc[:288*42],data.drop(times[50]),data.assign(x=1)):
        assert episodes(short, trial, step, summary)["status"] == "missing_analogue"
