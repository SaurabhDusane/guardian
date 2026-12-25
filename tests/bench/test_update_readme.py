"""bench/update_readme.py: the README Results table is rendered from results.json only."""

import copy
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[2]
sys.path.insert(0, str(ROOT / "bench"))

import run_bench  # noqa: E402
import update_readme  # noqa: E402


def series(measurement, config, samples, unit="s", **notes):
    s = run_bench.Series(measurement, 10_000, config, f"label {config}", unit, list(samples))
    s.notes.update(notes)
    return s.summary()


@pytest.fixture
def results() -> dict:
    summaries = [
        series("overhead", "bare", [1.0, 1.0, 1.1, 0.9, 1.0]),
        series("overhead", "core", [1.5] * 5),
        series("overhead", "provenance", [1.6] * 5),
        series("overhead", "observability", [2.0] * 5),
        series("throughput", "clean", [1000.0] * 5, unit="rows/s"),
        series("throughput", "protected_crash", [900.0] * 5, unit="rows/s"),
        series("throughput", "unprotected_crash", [1100.0] * 5, unit="rows/s"),
        series("recovery", "1%", [1.2] * 5, rows_quarantined=100),
        series("recovery", "cli_floor", [1.0] * 5),
        series("shadow", "none", [2.0] * 5),
        series("shadow", "one", [2.5] * 5),
    ]
    return {
        "schema": 1,
        "meta": {
            "quick": False,
            "complete": True,
            "started": "2026-09-27T00:00:00+00:00",
            "finished": "2026-09-27T01:00:00+00:00",
            "command": "python bench/run_bench.py",
            "scales": [10_000],
            "repeats": 5,
            "sample_rate": 0.1,
            "quarantine_fractions": [0.01],
            "git_commit": "0123456789abcdef",
            "git_dirty": False,
            "machine": {
                "cpu": "Test CPU",
                "logical_cores": 8,
                "physical_cores": 4,
                "ram_gib": 16.0,
                "os": "TestOS",
                "python": "CPython 3.11",
                "uv": "uv 0.9",
                "packages": {"pandas": "3.0"},
            },
        },
        "blocks": {"source": ["b1"], "fallback_protected (crashed)": "b6"},
        "series": summaries,
        "derived": run_bench.derive(summaries),
    }


def test_quartiles_are_inclusive() -> None:
    assert run_bench.quartiles([5.0, 1.0, 3.0, 2.0, 4.0]) == (2.0, 3.0, 4.0)
    assert run_bench.quartiles([2.0]) == (2.0, 2.0, 2.0)


def test_derived_figures_come_from_medians(results) -> None:
    derived = {(d["config"], d["metric"]): d["value"] for d in results["derived"]}
    assert derived[("core", "added_pct")] == pytest.approx(50.0)
    assert derived[("observability", "added_pct")] == pytest.approx(100.0)
    assert derived[("protected_crash", "pct_of_clean")] == pytest.approx(90.0)
    assert derived[("one", "added_s")] == pytest.approx(0.5)


def test_table_quotes_every_measurement(results) -> None:
    table = update_readme.summary_table(update_readme.Results(results))
    assert "| Measurement | 10k rows |" in table
    assert "**+50.0%** (1.50 s)" in table  # core over bare
    assert "**+100.0%** (2.00 s)" in table  # + observability
    assert "**90%** of clean" in table
    assert "**1.20 s (IQR 0.00)** (100 rows)" in table
    assert "**+25.0%** (+0.50 s)" in table  # shadow


def test_skipped_configuration_is_marked(results) -> None:
    data = copy.deepcopy(results)
    for s in data["series"]:
        if s["config"] == "observability":
            s["skipped"] = "OpenTelemetry not installed"
    data["derived"] = [d for d in data["derived"] if d["config"] != "observability"]
    table = update_readme.summary_table(update_readme.Results(data))
    assert "+ observability exporters (d): added over (a) | skipped |" in table


def test_update_replaces_only_the_marked_section(results) -> None:
    readme = f"before\n{update_readme.START}\nold numbers\n{update_readme.END}\nafter\n"
    updated = update_readme.update_readme(readme, results)
    assert updated.startswith("before\n") and updated.endswith("\nafter\n")
    assert "old numbers" not in updated and "Test CPU" in updated
    assert update_readme.update_readme(updated, results) == updated  # idempotent


def test_quick_or_unfinished_results_are_refused(tmp_path, results) -> None:
    import json

    readme = tmp_path / "README.md"
    readme.write_text(f"{update_readme.START}\n{update_readme.END}\n", encoding="utf-8")
    for change in ({"quick": True}, {"complete": False}):
        data = copy.deepcopy(results)
        data["meta"].update(change)
        path = tmp_path / "results.json"
        path.write_text(json.dumps(data), encoding="utf-8")
        args = ["--results", str(path), "--readme", str(readme)]
        with pytest.raises(SystemExit):
            update_readme.main(args)
        assert update_readme.main([*args, "--allow-partial"]) == 0
        assert update_readme.main([*args, "--allow-partial", "--check"]) == 0


def test_repo_readme_has_the_results_markers() -> None:
    text = (ROOT / "README.md").read_text(encoding="utf-8")
    assert text.index(update_readme.START) < text.index(update_readme.END)


# ---------------------------------------------------------------- agent eval table


@pytest.fixture
def agent_report() -> dict:
    meta = {"date": "2026-09-27T00:00:00+00:00", "git_commit": "abcdef1234567", "real_model": True}
    usage = {"input_tokens": 120_000, "output_tokens": 30_000, "tokens_estimated": False,
             "cost_usd": 0.81}  # fmt: skip
    return {
        "format": 1,
        "note": "Synthetic faults.",
        "diagnose": {
            "meta": meta,
            "model": "the-model",
            "cases": 32,
            "repeats": 3,
            "answers": 96,
            "correct": 90,
            "rule_correct": 96,
            "by_fault": {"schema_drift": [24, 24], "code_bug": [18, 24]},
            "rejected_bad_citation": 2,
            "expected_calibration_error": 0.0412,
            "agreement": {"unanimous": 30, "cases": 32},
            "median_latency_s": 7.5,
            "usage": usage,
        },
        "propose": {
            "meta": meta,
            "model": "the-model",
            "cases": 8,
            "repeats": 1,
            "promoted": 6,
            "attempts": 8,
            "failures": {"unit tests failed": 2},
            "usage": {**usage, "cost_usd": None},
        },
    }


def test_agent_table_quotes_the_eval(agent_report) -> None:
    table = update_readme.agent_table(agent_report)
    assert "model `the-model`" in table and "`abcdef1234`" in table and "Synthetic" in table
    assert "| Diagnosis accuracy | **93.8% (90/96)** |" in table
    assert "| The same cases by a rule on two measured facts, no model | 100.0% (96/96) |" in table
    assert "| Accuracy on code_bug faults | 75.0% (18/24) |" in table
    assert "| Answers rejected for citing nonexistent evidence | 2.1% (2/96) |" in table
    assert "| Expected calibration error | 0.041 |" in table
    assert "| Same diagnosis in every repeat | 93.8% (30/32) |" in table
    assert "120,000 in / 30,000 out, $0.81" in table
    assert "| Fix success (passes shadow promotion) | **75.0% (6/8)** |" in table
    assert "unit tests failed: 2" in table and "cost unknown (no prices)" in table


def test_agent_table_includes_new_data_and_exact_output(agent_report) -> None:
    fix = agent_report["propose"] | {"exact": [5, 8], "after_a_failed_try": 1}
    new = {**fix, "cases": 10, "attempts": 10, "fixed": [6, 8], "left_alone": [2, 2]}
    table = update_readme.agent_table({**agent_report, "propose": fix, "propose_new_data": new})
    assert "| Fixes that give exactly the original code's output | 62.5% (5/8) |" in table
    assert "| Fixes promoted after an earlier one failed its checks | 1 |" in table
    assert "| New formats fixed, with the exact output | **75.0% (6/8)** |" in table
    assert "| Lost data left alone | 100.0% (2/2) |" in table and "10 cases x" in table
    fake = {"propose_new_data": {**new, "meta": {**new["meta"], "real_model": False}}}
    assert update_readme.not_real(fake) == ["propose_new_data"]


def test_agent_table_never_adds_up_the_two_sets(agent_report) -> None:
    def sets(first: int, second: int, left: int) -> dict:
        return {
            "1": {"fixed": [first, 8], "left_alone": [2, 2]},
            "2": {"fixed": [second, 8], "left_alone": [left, 2]},
        }

    fix = agent_report["propose"]
    new = {**fix, "cases": 20, "fixed": [14, 16], "left_alone": [4, 4], "by_set": sets(8, 6, 2)}
    report = {**agent_report, "propose": {**fix, "exact": [8, 8]}, "propose_new_data": new}
    table = update_readme.agent_table(report)
    assert "14/16" not in table and "before" not in table
    unseen = "| New formats fixed, with the exact output: set 2, kept for scoring | "
    known = "| New formats fixed, with the exact output: set 1, which the agent was improved on | "
    assert f"{unseen}**75.0% (6/8)** |" in table and f"{known}100.0% (8/8) |" in table

    before = {
        "diagnose": {"correct": 80, "answers": 96},
        "propose": {"promoted": 5, "attempts": 8, "exact": [4, 8]},
        "propose_new_data": {"by_set": sets(1, 3, 1)},
    }
    table = update_readme.agent_table(report, before)
    assert f"{unseen}**75.0% (6/8)**, before: 3/8 |" in table
    assert f"{known}100.0% (8/8), before: 1/8 |" in table
    assert "| Lost data left alone | 100.0% (4/4), before: 3/4 |" in table
    assert "| Diagnosis accuracy | **93.8% (90/96)**, before: 80/96 |" in table
    assert "| Fix success (passes shadow promotion) | **75.0% (6/8)**, before: 5/8 |" in table
    assert "original code's output | 100.0% (8/8), before: 4/8 |" in table


def test_agent_table_fills_the_readme_and_refuses_fake_answers(
    tmp_path, agent_report, monkeypatch
) -> None:
    import json

    monkeypatch.setattr(update_readme, "BENCH", tmp_path)  # not the repo's own results

    readme = tmp_path / "README.md"
    readme.write_text(
        f"a\n{update_readme.AGENT_START}\nold\n{update_readme.AGENT_END}\nb\n", encoding="utf-8"
    )
    path = tmp_path / "agent_eval.json"
    path.write_text(json.dumps(agent_report), encoding="utf-8")
    missing = tmp_path / "none.json"
    args = ["--agent-results", str(path), "--readme", str(readme)]
    assert update_readme.main(args) == 0
    text = readme.read_text(encoding="utf-8")
    assert "old" not in text and "| Diagnosis accuracy |" in text
    assert update_readme.main([*args, "--check"]) == 0

    agent_report["propose"]["meta"] = {**agent_report["propose"]["meta"], "real_model": False}
    path.write_text(json.dumps(agent_report), encoding="utf-8")
    with pytest.raises(SystemExit):
        update_readme.main(args)
    assert update_readme.main([*args, "--allow-partial"]) == 0
    with pytest.raises(SystemExit):
        update_readme.main(["--agent-results", str(missing), "--readme", str(readme)])


def test_repo_readme_has_the_agent_eval_markers() -> None:
    text = (ROOT / "README.md").read_text(encoding="utf-8")
    assert text.index(update_readme.AGENT_START) < text.index(update_readme.AGENT_END)
