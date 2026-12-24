"""bench/run_failures.py: the failure test must be able to tell a right report from a wrong one."""

import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[2]
sys.path.insert(0, str(ROOT / "bench"))

import run_failures as rf  # noqa: E402
import update_readme  # noqa: E402

from guardian.core.guardian import Guardian  # noqa: E402
from guardian.runner.executor import Executor  # noqa: E402

ROWS = 300


@pytest.fixture(scope="module")
def day():
    spec = rf.day_spec(ROWS, 1)
    return spec, rf.plain_run(spec, {}, checks=False)


def test_final_tables_follow_the_dag(day) -> None:
    spec, _ = day
    assert rf.final_tables(spec, "b1_ingest") == ["b7_customers", "b8_aggregate"]
    assert rf.final_tables(spec, "b6_enrich") == ["b8_aggregate"]
    assert rf.final_tables(spec, "b8_aggregate") == ["b8_aggregate"]


def test_same_ignores_order_and_types_but_not_values(day) -> None:
    spec, truth = day
    table, key = truth["b8_aggregate"], spec.block("b8_aggregate").merge_key
    assert rf.same(table.sample(frac=1, random_state=1), table, key)
    assert not rf.same(table.iloc[1:], table, key)
    off = table.assign(revenue_usd=table["revenue_usd"] * 1.000001)
    assert not rf.same(off, table, key)


def test_checks_stop_only_what_is_downstream(day) -> None:
    healthy, truth = day
    fault = rf.make_fault("bad_rows_5", healthy.block("b6_enrich"), truth["b6_enrich"], 0)
    spec, registry = rf.F.apply_faults(healthy, {"b6_enrich": [fault]})
    ran = rf.plain_run(spec, registry, checks=True)
    assert "b7_customers" in ran and "b6_enrich" not in ran and "b8_aggregate" not in ran
    assert set(rf.plain_run(healthy, {}, checks=True)) == set(healthy.block_names)


def _judge(tmp_path, healthy, truth, step, name, *, tamper=False) -> str:
    fault = rf.make_fault(name, healthy.block(step), truth[step], 0)
    spec, registry = rf.F.apply_faults(healthy, {step: [fault]})
    with Guardian(rf.day_spec(ROWS, 2), tmp_path) as g:
        assert Executor(g).run("before").ok
    with Guardian(spec, tmp_path, registry=registry) as g:
        report = Executor(g).run("broken")
        if tamper:
            path = tmp_path / "snapshots" / "b8_aggregate" / "broken.parquet"
            df = g.snapshots.read("b8_aggregate", "broken")
            df.loc[df.index[0], "revenue_usd"] += 0.01
            df.to_parquet(path)
        assert rf.unaccounted_rows(g, "broken") == 0
        return rf.judge_guardian(g, report, "broken", healthy, truth, rf.final_tables(spec, step))


def test_held_rows_are_partial_only_if_the_rest_is_right(tmp_path, day) -> None:
    healthy, truth = day
    step = "b2_parse"
    assert _judge(tmp_path / "a", healthy, truth, step, "bad_rows_5") == "partial"
    # One cent off in one group of a flagged report is still a wrong report.
    assert _judge(tmp_path / "b", healthy, truth, step, "bad_rows_5", tamper=True) == (
        "wrong_flagged"
    )


def test_stale_and_silent_results_are_told_apart(tmp_path, day) -> None:
    healthy, truth = day
    assert _judge(tmp_path / "a", healthy, truth, "b5_normalize", "crash") == "yesterday"
    assert _judge(tmp_path / "b", healthy, truth, "b5_normalize", "two_percent") == "wrong_silent"


@pytest.fixture
def data() -> dict:
    def case(step, failure, none, stop, guardian):
        return {
            "day": 0, "step": step, "failure": failure, "tables": ["t"], "rows_unaccounted": 0,
            "outcomes": {"none": none, "stop": stop, "guardian": guardian},
            "correct_after_fix": True,
        }  # fmt: skip

    return {
        "meta": {
            "rows": 10_000, "days": 1, "history_days": 5, "steps": ["a", "b"],
            "steps_with_drift_check": ["a"], "failures": {"crash": "Crash", "skew": "Skew"},
            "outcomes": rf.OUTCOMES, "setups": rf.SETUPS, "git_commit": "0123456789abcdef",
            "git_dirty": False, "started": "2026-12-24T00:00:00+00:00", "quick": False,
        },
        "ordinary_days": {"days": 30, "days_with_an_alarm": 0},
        "cases": [
            case("a", "crash", "yesterday", "yesterday", "partial"),
            case("b", "crash", "yesterday", "yesterday", "yesterday"),
            case("a", "skew", "wrong_silent", "wrong_silent", "yesterday"),
            case("b", "skew", "wrong_silent", "wrong_silent", "wrong_silent"),
        ],
    }  # fmt: skip


def test_the_readme_table_is_rendered_from_the_data(tmp_path, data, monkeypatch) -> None:
    monkeypatch.setattr(update_readme, "BENCH", tmp_path)
    table = update_readme.failure_table(data)
    assert "| Wrong numbers, nothing flagged | 2 (50%) | 2 (50%) | 1 (25%) |" in table
    assert "| Today's numbers, all correct | 0 | 0 | 0 |" in table
    text = update_readme.render_failures_md(data)
    assert "| Skew | yesterday | **wrong, silent** |" in text

    readme, path = tmp_path / "README.md", tmp_path / "failures.json"
    readme.write_text(
        f"a\n{update_readme.FAILURES_START}\nold\n{update_readme.FAILURES_END}\nb\n", "utf-8"
    )
    args = ["--failures", str(path), "--readme", str(readme)]
    data["meta"]["quick"] = True
    path.write_text(json.dumps(data), "utf-8")
    with pytest.raises(SystemExit):
        update_readme.main(args)
    data["meta"]["quick"] = False
    path.write_text(json.dumps(data), "utf-8")
    assert update_readme.main(args) == 0 and update_readme.main([*args, "--check"]) == 0
    text = readme.read_text("utf-8")
    assert "old" not in text and "4 of 4 cases" in text and "0 on 30 ordinary days" in text


@pytest.mark.slow
def test_failure_test_runs_end_to_end(tmp_path) -> None:
    out = ["--rows", "300", "--days", "1", "--ordinary-days", "2", "--out-dir", str(tmp_path)]
    assert rf.main(out) == 0
    data = json.loads((tmp_path / "failures.json").read_text("utf-8"))
    assert len(data["cases"]) == 63  # 8 steps x 8 failures; b1 has no decimal column
    assert all(c["rows_unaccounted"] == 0 and c["correct_after_fix"] for c in data["cases"])
    assert (tmp_path / "failures.md").read_text("utf-8").startswith("# Failure test results")


def test_repo_readme_quotes_the_committed_failure_test() -> None:
    text = (ROOT / "README.md").read_text(encoding="utf-8")
    data = json.loads((ROOT / "bench" / "failures.json").read_text(encoding="utf-8"))
    assert update_readme.render_failure_block(data) in text
