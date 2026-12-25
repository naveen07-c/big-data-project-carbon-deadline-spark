"""Tests for scheduler.profiler.StageProfiler (BD-01 Lane A, task A-02).

Covers the frozen contract surface: record / estimate (last-value-wins,
StageSpec prior fallback, default fallback) and reset.  Plain unit tests,
no Spark, no network.
"""
import pytest

from contracts.interfaces import StageSpec
from scheduler.profiler import (
    DEFAULT_DURATION_S,
    DEFAULT_ENERGY_J,
    DEFAULT_POWER_W,
    StageProfiler,
)


# ---------------------------------------------------------------------------
# defaults
# ---------------------------------------------------------------------------


def test_default_fallback_values():
    p = StageProfiler()
    assert p.estimate("never_seen") == (60.0, 12000.0)
    # 12000 J == 60 s * 200 W per the contract note
    assert DEFAULT_ENERGY_J == pytest.approx(DEFAULT_DURATION_S * DEFAULT_POWER_W)
    assert (DEFAULT_DURATION_S, DEFAULT_ENERGY_J) == (60.0, 12000.0)


def test_default_power_constant():
    assert DEFAULT_POWER_W == 200.0


# ---------------------------------------------------------------------------
# record / estimate: last value wins
# ---------------------------------------------------------------------------


def test_record_then_estimate_returns_observed():
    p = StageProfiler()
    p.record("stage_1", 12.5, 3000.0)
    assert p.estimate("stage_1") == (12.5, 3000.0)


def test_estimate_last_value_wins():
    p = StageProfiler()
    p.record("stage_1", 10.0, 1000.0)
    p.record("stage_1", 20.0, 2500.0)
    p.record("stage_1", 5.0, 750.0)
    assert p.estimate("stage_1") == (5.0, 750.0)


def test_record_coerces_to_float():
    p = StageProfiler()
    p.record("stage_1", 3, 500)  # ints accepted
    dur, energy = p.estimate("stage_1")
    assert isinstance(dur, float) and isinstance(energy, float)
    assert (dur, energy) == (3.0, 500.0)


def test_stages_are_independent():
    p = StageProfiler()
    p.record("a", 1.0, 100.0)
    p.record("b", 2.0, 200.0)
    assert p.estimate("a") == (1.0, 100.0)
    assert p.estimate("b") == (2.0, 200.0)
    # recording one stage does not disturb the other
    p.record("a", 9.0, 900.0)
    assert p.estimate("b") == (2.0, 200.0)


def test_estimate_is_pure_read():
    p = StageProfiler()
    p.record("s", 1.0, 10.0)
    first = p.estimate("s")
    second = p.estimate("s")
    assert first == second
    assert not p.is_observed("unknown_stage")


# ---------------------------------------------------------------------------
# prior fallback
# ---------------------------------------------------------------------------


def test_prior_fallback_when_never_observed():
    priors = {
        "stage_1": StageSpec(stage_id="stage_1", est_duration_s=30.0, energy_j=6000.0),
    }
    p = StageProfiler(priors)
    assert p.estimate("stage_1") == (30.0, 6000.0)


def test_observed_value_overrides_prior():
    priors = {
        "stage_1": StageSpec(stage_id="stage_1", est_duration_s=30.0, energy_j=6000.0),
    }
    p = StageProfiler(priors)
    p.record("stage_1", 5.0, 800.0)
    assert p.estimate("stage_1") == (5.0, 800.0)


def test_prior_without_energy_derives_from_power_model():
    priors = {
        "stage_1": StageSpec(stage_id="stage_1", est_duration_s=25.0),  # energy_j None
    }
    p = StageProfiler(priors)
    assert p.estimate("stage_1") == (25.0, 25.0 * DEFAULT_POWER_W)


def test_priors_mapping_is_copied_not_aliased():
    priors = {"stage_1": StageSpec(stage_id="stage_1", est_duration_s=30.0)}
    p = StageProfiler(priors)
    priors["stage_2"] = StageSpec(stage_id="stage_2", est_duration_s=99.0)
    # mutation after construction must not leak in
    assert p.estimate("stage_2") == (60.0, 12000.0)


def test_prior_with_zero_duration_is_returned_as_is():
    # No range validation in the profiler (contract is silent); document it.
    priors = {"s": StageSpec(stage_id="s", est_duration_s=0.0, energy_j=0.0)}
    p = StageProfiler(priors)
    assert p.estimate("s") == (0.0, 0.0)


# ---------------------------------------------------------------------------
# reset
# ---------------------------------------------------------------------------


def test_reset_clears_observations():
    p = StageProfiler()
    p.record("stage_1", 10.0, 1000.0)
    p.reset()
    assert not p.is_observed("stage_1")
    assert p.observed_stages() == []


def test_reset_falls_back_to_prior_after_clear():
    priors = {"stage_1": StageSpec(stage_id="stage_1", est_duration_s=30.0, energy_j=6000.0)}
    p = StageProfiler(priors)
    p.record("stage_1", 5.0, 800.0)
    p.reset()
    assert p.estimate("stage_1") == (30.0, 6000.0)


def test_reset_falls_back_to_default_without_prior():
    p = StageProfiler()
    p.record("stage_1", 5.0, 800.0)
    p.reset()
    assert p.estimate("stage_1") == (60.0, 12000.0)


def test_reset_does_not_clear_priors():
    priors = {"a": StageSpec(stage_id="a", est_duration_s=1.0, energy_j=2.0)}
    p = StageProfiler(priors)
    p.reset()
    p.reset()
    assert p.estimate("a") == (1.0, 2.0)


# ---------------------------------------------------------------------------
# determinism / misc
# ---------------------------------------------------------------------------


def test_two_profilers_are_independent():
    p1 = StageProfiler()
    p2 = StageProfiler()
    p1.record("s", 1.0, 1.0)
    assert p2.estimate("s") == (60.0, 12000.0)


def test_observed_stages_sorted():
    p = StageProfiler()
    p.record("b", 1.0, 1.0)
    p.record("a", 1.0, 1.0)
    assert p.observed_stages() == ["a", "b"]
