"""Scenario 11: statistical drift, for every DAG role, under every runner.

The `drift` fault skews a block's output while every row stays schema-valid. Schema
validation alone lets it through; a drift policy catches it (FAIL -> ROLLBACK, with
the usual containment downstream) or reports it (WARN -> event, output promoted).
"""

import dataclasses

import pandas as pd
import pytest

from guardian.agent.evidence import build_evidence
from guardian.core.drift import DRIFT_RULE
from guardian.core.events import EventKind
from guardian.core.guardian import Guardian
from guardian.core.models import BlockStatus, DriftPolicy, DriftThresholds, Quality
from guardian.demo.faults import crash, drift

from ..helpers.roles import representative, role_params
from .runners import StandaloneRunner
from .test_scenarios import ROLES, SPEC, assert_dependents_follow_rules, check_invariants

by_role = pytest.mark.parametrize("role", role_params(ROLES))


def with_drift(runner, block: str, policy: DriftPolicy | None) -> None:
    """Give ``block`` exactly ``policy`` and every other block none, so each scenario is
    about one block (None: no drift detection anywhere, schema validation alone)."""
    runner.spec = dataclasses.replace(
        runner.spec,
        blocks=tuple(
            dataclasses.replace(b, drift=policy if b.name == block else None)
            for b in runner.spec.blocks
        ),
    )


def warm_up(runner) -> None:
    """Three clean runs: the drift baseline needs min_history promoted snapshots."""
    for run_id in ("r1", "r2", "r3"):
        result = runner.run(run_id)
        assert all(r.outcome == "PASS" for r in result.values()), run_id


@by_role
def test_11a_schema_validation_alone_misses_drift(runner, role: str) -> None:
    block = representative(SPEC, role)
    with_drift(runner, block, None)
    warm_up(runner)
    runner.inject_fault(block, drift())
    result = runner.run("r4")
    # Every row is schema-valid: nothing is quarantined, the skewed output is promoted.
    assert result[block].outcome == "PASS"
    assert runner.quarantine(block=block, run_id="r4") == []
    assert runner.status(block) is BlockStatus.HEALTHY
    assert runner.events(EventKind.DRIFT) == []
    before, after = runner.snapshot(block, "r3"), runner.snapshot(block, "r4")
    assert len(before) == len(after) and not before.equals(after)  # but the data moved


@by_role
def test_11b_drift_detection_catches_it(runner, role: str) -> None:
    block = representative(SPEC, role)
    with_drift(runner, block, DriftPolicy())
    warm_up(runner)
    runner.inject_fault(block, drift())
    result = runner.run("r4")

    assert result[block].outcome == "ROLLBACK"
    assert runner.status(block) is BlockStatus.DEGRADED
    assert_dependents_follow_rules(runner, result, "r4", block, "r3")
    check_invariants(runner, "r1", "r2", "r3", "r4")
    records = runner.quarantine(block=block, run_id="r4")
    assert records and {r.rule_name for r in records} == {DRIFT_RULE}  # all rows valid
    (event,) = runner.events(EventKind.DRIFT, block=block)
    assert event.data["level"] == "FAIL" and event.data["reference_runs"] == ["r1", "r2", "r3"]
    (rollback,) = runner.events(EventKind.ROLLBACK, block=block, run_id="r4")
    assert rollback.data["reason"].startswith("distribution drift:")

    # The agent's evidence carries the drift details.
    runner.close()
    with Guardian(runner.spec, runner.root) as g:
        bundle = build_evidence(g, block, "r4", git=False)
    (item,) = bundle.of_kind("drift")
    assert item.data["level"] == "FAIL" and item.data["columns"][0]["level"] == "FAIL"
    assert item.data["thresholds"]["fail"] == {"psi": 0.25, "z": 6.0}

    # If the new distribution is right after all, replay is the human override: it
    # re-validates the rows (all valid) without re-checking drift.
    replayed = runner.replay(block)
    assert (replayed.replayed, replayed.still_failing) == (len(records), 0)


@by_role
def test_11c_drift_below_fail_threshold_only_warns(runner, role: str) -> None:
    block = representative(SPEC, role)
    lenient = DriftPolicy(fail=DriftThresholds(psi=1e6, z=1e9))
    with_drift(runner, block, lenient)
    warm_up(runner)
    runner.inject_fault(block, drift())
    result = runner.run("r4")
    assert result[block].outcome == "PASS"
    assert runner.quarantine(block=block, run_id="r4") == []
    (event,) = runner.events(EventKind.DRIFT, block=block)
    assert event.data["level"] == "WARN" and event.data["columns"]
    check_invariants(runner, "r4")


# ---------------------------------------------------------------- drift and fallbacks


def _fallback_edge() -> tuple[str, str, str]:
    """(consumer, the block it normally reads, the block its fallback reads)."""
    for block in SPEC.blocks:
        for edge in block.fallbacks:
            return block.name, edge.replaces, edge.source
    raise AssertionError("the demo spec declares no fallback")


def test_11d_a_skewed_fallback_source_does_not_reach_the_consumer(tmp_path) -> None:
    """The skew starts at the block the fallback reads. Its own check stops it there, so
    the consumer reads the last good data and not the same skew through the fallback."""
    consumer, _, source = _fallback_edge()
    runner = StandaloneRunner(SPEC, tmp_path)
    warm_up(runner)
    runner.inject_fault(source, drift())
    result = runner.run("r4")
    assert result[source].outcome == "ROLLBACK"
    assert runner.provenance(consumer, "r4")["quality"] == Quality.STALE.value
    before, after = runner.snapshot(consumer, "r3"), runner.snapshot(consumer, "r4")
    pd.testing.assert_frame_equal(before, after)


def test_11e_a_fallback_run_only_warns_and_is_not_learned_from(tmp_path) -> None:
    consumer, protected, _ = _fallback_edge()
    runner = StandaloneRunner(SPEC, tmp_path)
    strict = DriftPolicy(warn=DriftThresholds(psi=1e-9, z=1e-9), fail=DriftThresholds(psi=1e-9))
    with_drift(runner, consumer, strict)
    warm_up(runner)
    runner.inject_fault(protected, crash())
    result = runner.run("r4")
    # The adapter leaves things out, so the output differs, but it is still delivered.
    assert result[consumer].outcome == "PASS"
    assert runner.provenance(consumer, "r4")["quality"] == Quality.FALLBACK.value
    (event,) = runner.events(EventKind.DRIFT, block=consumer)
    assert event.data["level"] == "WARN"
    runner.clear_faults(protected)
    assert runner.run("r5")[consumer].outcome == "PASS"
    with Guardian(runner.spec, tmp_path) as g:
        assert g.drift.get(consumer, "r5")["reference_runs"] == ["r1", "r2", "r3"]
