import json

import numpy as np
import pandas as pd
import pytest

from scripts import disc010_followup as follow
from scripts.disc010_diagnostic import measure


def test_window_checks_exits_and_low_support():
    idx = pd.to_datetime(["2025-01-01", "2025-01-02", "2025-01-10"], utc=True)
    tail = pd.Series([-7.0, 10.0, 1.0], index=idx)
    assert follow.deletion(tail, 1)["minimum_effect"] == -3
    assert follow.deletion(tail, 2)["status"] == "insufficient_remaining_support"


def test_reproduce_then_route_without_changing_horizon():
    rng = np.random.default_rng(107)
    step = pd.Timedelta(minutes=15)
    idx = pd.date_range("2025-01-01", periods=8000, freq=step, tz="UTC")
    x = rng.normal(0, 0.001, len(idx))
    frame = pd.DataFrame({"A__close": np.exp(x.cumsum())}, index=idx)
    frame["B__close"] = np.exp(np.cumsum(np.roll(x, 1)))
    frame["B__high"] = frame.B__close * 1.01
    frame["B__low"] = frame.B__close * 0.99
    frame["B__volume"] = 100.0
    contract = {
        "predictor": "log_return",
        "lookback_bars": 1,
        "target_horizon_bars": 2,
        "predictor_instrument": "A",
        "target_instrument": "B",
        "relation": "same_direction",
        "tail_quantile": 0.9,
        "minimum_support": 40,
        "minimum_effect": 1e-6,
    }
    factor = np.log(frame.A__close).diff().iloc[1:-2]
    outcome = (
        np.sign(factor) * np.log(frame.B__close.shift(-2) / frame.B__close).iloc[1:-2]
    )
    cutoff = factor.abs().quantile(0.9)
    tail = outcome[factor.abs() >= cutoff]
    row = {
        "trial_digest": "test",
        "trial_contract": contract,
        "exploration_observations": len(factor),
        "exploration_support": len(tail),
        "exploration_fitted_cutoff": cutoff,
        "exploration_effect": tail.mean(),
    }

    def run():
        return follow.investigate(frame, row, idx[0], idx[-1] + step, step)

    result = run()
    for method in (
        "event_sensitivity",
        "volatility_split",
        "reverse_pair",
        "overlap_phases",
    ):
        evidence = measure(frame, result, idx[0], idx[-1] + step, step, method)
        assert evidence["trial"] == "test"
        obs = evidence["measurement"]
        if method == "overlap_phases":
            assert set(obs) == {"0", "1"}
            assert sum(v["support"] for v in obs.values()) == result["support"]
        elif method == "volatility_split":
            assert obs["high"]["support"] + obs["other"]["support"] == result["support"]
        elif method == "event_sensitivity":
            assert obs["3"]["mean_signed_return"] == pytest.approx(
                result["deletion"]["minimum_effect"]
            )
        else:
            assert obs["reverse"]["support"] > 0
    assert result["status"] == "needs_independent_review"
    assert all(
        f["last_train_label"] < f["first_test_decision"] for f in result["folds"]
    )
    contract["minimum_effect"] = 1.0
    assert run()["status"] == "needs_independent_episode_replication"
    row["exploration_support"] += 1
    assert run()["status"] == "reproduction_mismatch"


def test_queue_respects_pause_and_replayed_ticket(tmp_path, monkeypatch):
    key = "a" * 64
    ticket = {
        "schema": "disc010-followup-v1",
        "parent": key,
        "registration": "simulated",
        "run": "disc010-cycle-000001-0123456789abcdef",
    }
    args = tmp_path, tmp_path, tmp_path, tmp_path / "pause", tmp_path / "drain"
    path = tmp_path / "pending" / (key + ".json")
    follow.atomic_json(path, ticket)
    assert follow.tick(*args) == "paused"
    follow.atomic_json(
        args[-1], {"schema_version": "alpha-autonomy-drain-v1.0.0", "paused": False}
    )
    args[-2].touch()
    assert follow.tick(*args) == "paused"
    args[-2].unlink()
    calls = []

    def fake(*values):
        calls.append(values)
        return {"status": "await_support"}

    monkeypatch.setattr(follow, "analyze", fake)
    assert follow.tick(*args) == "await_support"
    follow.atomic_json(path, ticket)
    assert follow.tick(*args) == "already_assessed"
    assert len(calls) == 1
    assert not json.loads((tmp_path / "assessments" / path.name).read_text())[
        "execution_authority"
    ]
    follow.atomic_json(path, ticket | {"run": "../escape"})
    assert follow.tick(*args).startswith("blocked")
    assert len(calls) == 1
