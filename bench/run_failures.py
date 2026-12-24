"""Failure test: break every step of the demo pipeline in every way, and look at the result.

    uv run python bench/run_failures.py            # 10k rows, 3 different days
    uv run python bench/run_failures.py --quick    # 1k rows, 1 day: a sanity check
    uv run python bench/update_readme.py           # README failure table <- failures.json

Each case is one step broken in one way on one day, after several ordinary days. The same
broken day is run three ways:

- ``none``: the bare step functions, no checks;
- ``stop``: the same functions with the same schemas Guardian uses; a step with any
  failing row fails, and nothing downstream of it runs (what a scheduler with data tests
  does);
- ``guardian``: the pipeline under Guardian.

When a table is not rebuilt, its readers still have yesterday's, in all three. The final
tables downstream of the broken step are then compared with what the day should have
produced, and the case gets the worst outcome among them:

- ``correct``: today's table, equal to the one from an unbroken run;
- ``partial``: today's table with rows held back or read through a fallback, and flagged.
  Every number in it is recomputed from the rows it does contain, and must match;
- ``yesterday``: the table was not rebuilt from today's data, and that is visible;
- ``wrong_flagged``: today's table has wrong numbers, but the run reported a problem;
- ``wrong_silent``: today's table has wrong numbers and nothing says so.

Afterwards the step is fixed and the day is run again under Guardian. The test also counts
rows that were neither promoted nor quarantined, and false alarms on ordinary days.

Nothing here is timed, so the results do not depend on the machine.
"""

from __future__ import annotations

import argparse
import copy
import json
import multiprocessing
import os
import shutil
import sys
import tempfile
from collections import Counter
from collections.abc import Callable, Mapping
from concurrent.futures import ProcessPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pandas as pd

BENCH = Path(__file__).resolve().parent
sys.path.insert(0, str(BENCH))

from run_bench import git, raw_spec, scaled, to_spec  # noqa: E402
from update_readme import render_failures_md  # noqa: E402

from guardian.core.dag import dependents  # noqa: E402
from guardian.core.events import EventKind  # noqa: E402
from guardian.core.guardian import Guardian  # noqa: E402
from guardian.core.models import BlockSpec, PipelineSpec, Quality  # noqa: E402
from guardian.core.provenance import QUALITY_COL  # noqa: E402
from guardian.core.refs import load_ref  # noqa: E402
from guardian.core.validation import PanderaValidator  # noqa: E402
from guardian.demo import faults as F  # noqa: E402
from guardian.runner.executor import Executor, RunReport  # noqa: E402
from guardian.runner.spec_loader import topological_order  # noqa: E402

ROWS, DAYS, HISTORY, ORDINARY_DAYS = 10_000, 3, 5, 30
QUICK = {"rows": 1_000, "days": 1, "ordinary_days": 6}

SETUPS = {"none": "No checks", "stop": "Checks that stop the run", "guardian": "Guardian"}
OUTCOMES = {
    "correct": "Today's numbers, all correct",
    "partial": "Today's numbers, some rows or detail missing, flagged",
    "yesterday": "Yesterday's numbers, flagged",
    "wrong_flagged": "Wrong numbers, but flagged",
    "wrong_silent": "Wrong numbers, nothing flagged",
}
SEVERITY = {name: i for i, name in enumerate(OUTCOMES)}


# ---------------------------------------------------------------- the failures


def _measures(block: BlockSpec, output: pd.DataFrame) -> list[str]:
    """The step's columns that are not row identity, numeric ones first."""
    columns = [c for c in output.columns if c not in (block.merge_key or ()) and c != QUALITY_COL]
    return sorted(columns, key=lambda c: not pd.api.types.is_numeric_dtype(output[c]))


def two_percent(block: BlockSpec) -> F.Fault:
    """Every decimal number 2% too high: valid, plausible and wrong."""

    def apply(df: pd.DataFrame) -> pd.DataFrame:
        out = df.copy()
        for column in out.columns:
            if pd.api.types.is_float_dtype(out[column]) and column not in (block.merge_key or ()):
                out[column] = out[column] * 1.02
        return out

    return F.Fault("two_percent", apply)


FAILURES: dict[str, str] = {
    "crash": "The step crashes",
    "bad_rows_5": "5% of rows garbled",
    "bad_rows_50": "Half the rows garbled",
    "renamed": "A column is renamed",
    "missing_5": "5% of one column's values go missing",
    "code_bug": "A code bug spoils 5% of rows",
    "skew": "Values are valid but skewed",
    "two_percent": "Every amount is 2% too high",
}


def make_fault(name: str, block: BlockSpec, output: pd.DataFrame, seed: int) -> F.Fault | None:
    """The failure for this step, or None where it cannot apply (no decimal numbers)."""
    victim = _measures(block, output)[0]
    if name == "two_percent":
        floats = [c for c in _measures(block, output) if pd.api.types.is_float_dtype(output[c])]
        return two_percent(block) if floats else None
    return {
        "crash": lambda: F.crash(),
        "bad_rows_5": lambda: F.corrupt_rows(0.05, seed=seed),
        "bad_rows_50": lambda: F.corrupt_rows(0.5, seed=seed),
        "renamed": lambda: F.schema_drift(rename={victim: f"{victim}_new"}),
        "missing_5": lambda: F.null_burst(victim, 0.05, seed=seed),
        "code_bug": lambda: F.code_bug(0.05, seed=seed),
        "skew": lambda: F.drift(0.5, seed=seed),
    }[name]()


# ---------------------------------------------------------------- running a day


def day_spec(rows: int, seed: int) -> PipelineSpec:
    """The demo pipeline on one day's orders: well formed, so the failure is the only fault."""
    raw = copy.deepcopy(scaled(raw_spec(), rows, clean=True))
    for block in raw["blocks"]:
        if "seed" in (block.get("params") or {}):
            block["params"]["seed"] = seed
    return to_spec(raw)


def step_function(block: BlockSpec, registry: Mapping[str, Any]) -> Callable[..., pd.DataFrame]:
    fn = load_ref(block.version_ref(block.active) if block.versions else block.fn, registry)
    return getattr(fn, "fn", fn)


def plain_run(
    spec: PipelineSpec, registry: Mapping[str, Any], *, checks: bool
) -> dict[str, pd.DataFrame]:
    """Outputs of the steps that ran. A step whose input is missing does not run."""
    outputs: dict[str, pd.DataFrame] = {}
    for name in topological_order(spec):
        block = spec.block(name)
        if any(u not in outputs for u in block.inputs):
            continue
        inputs = (
            [load_ref(block.load, registry)(**block.params)]
            if block.load
            else [outputs[u] for u in block.inputs]
        )
        try:
            out = step_function(block, registry)(*inputs, **({} if block.load else block.params))
        except Exception:
            continue
        if checks and block.schema:
            result = PanderaValidator(load_ref(block.schema, registry)).validate(out)
            if result.schema_error or len(result.bad):
                continue
        outputs[name] = out
    return outputs


def same(got: pd.DataFrame, want: pd.DataFrame, key: tuple[str, ...]) -> bool:
    """Equal tables, whatever the row order and column types."""
    got = got.drop(columns=[QUALITY_COL], errors="ignore")
    want = want.drop(columns=[QUALITY_COL], errors="ignore")
    if set(got.columns) != set(want.columns) or len(got) != len(want):
        return False

    def tidy(df: pd.DataFrame) -> pd.DataFrame:
        df = df[sorted(df.columns)].copy()
        for column in df.columns:
            if not pd.api.types.is_numeric_dtype(df[column]):
                df[column] = df[column].astype(str)
        return df.sort_values(list(key), key=lambda s: s.astype(str)).reset_index(drop=True)

    try:
        pd.testing.assert_frame_equal(tidy(got), tidy(want), check_dtype=False, rtol=1e-9)
    except AssertionError:
        return False
    return True


def _with_keys_of(df: pd.DataFrame, other: pd.DataFrame, key: tuple[str, ...]) -> pd.DataFrame:
    wanted = pd.MultiIndex.from_frame(other[list(key)].astype(str))
    return df[pd.MultiIndex.from_frame(df[list(key)].astype(str)).isin(wanted)]


# ---------------------------------------------------------------- judging the result


def recompute(g: Guardian, run_id: str, healthy: PipelineSpec) -> dict[str, bool]:
    """For each step promoted on ``run_id``: is every number in it right?

    Each step is run again with its real (unbroken) function, on the same inputs Guardian
    gave it but with those inputs recomputed too, and only the rows Guardian kept are
    compared. So a garbled value anywhere shows, and rows held back do not count as wrong.
    """
    expected: dict[str, pd.DataFrame] = {}
    right: dict[str, bool] = {}
    for name in topological_order(healthy):
        if not g.snapshots.exists(name, run_id):
            continue
        block = healthy.block(name)
        if block.load:
            inputs = [load_ref(block.load)(**block.params)]
        else:
            inputs = []
            for source in g.provenance.get(name, run_id).inputs:
                df = (
                    expected[source.source_block]
                    if source.source_run_id == run_id
                    else g.snapshots.read(source.source_block, source.source_run_id)
                )
                inputs.append(load_ref(source.adapter)(df) if source.adapter else df)
        out = step_function(block, {})(*inputs, **({} if block.load else block.params))
        got = g.snapshots.read(name, run_id)
        expected[name] = _with_keys_of(out, got, block.merge_key)
        right[name] = same(got, expected[name], block.merge_key)
    return right


def flagged(g: Guardian, report: RunReport, run_id: str) -> bool:
    """Did the run say anything was wrong?"""
    if any(
        r.outcome.value != "PASS" or r.quarantined or r.rerouted or r.stale for r in report.blocks
    ):
        return True
    return any((g.drift.get(b, run_id) or {}).get("level") == "WARN" for b in g.spec.block_names)


def unaccounted_rows(g: Guardian, run_id: str) -> int:
    """Rows a step handed over that are neither in its snapshot nor in quarantine."""
    held = Counter(r.block for r in g.quarantine.list(run_id=run_id))
    missing = 0
    for event in g.events.query(kind=EventKind.VALIDATION, run_id=run_id):
        block = event.block
        kept = len(g.snapshots.read(block, run_id)) if g.snapshots.exists(block, run_id) else 0
        missing += abs(event.data["total"] - kept - held[block])
    return missing


def judge_plain(outputs, truth, tables, keys) -> str:
    def one(table: str) -> str:
        if table not in outputs:
            return "yesterday"
        return "correct" if same(outputs[table], truth[table], keys[table]) else "wrong_silent"

    return max((one(t) for t in tables), key=SEVERITY.__getitem__)


def judge_guardian(g: Guardian, report: RunReport, run_id: str, healthy, truth, tables) -> str:
    is_flagged = flagged(g, report, run_id)
    right = recompute(g, run_id, healthy)

    def one(table: str) -> str:
        if not g.snapshots.exists(table, run_id):
            return "yesterday"
        if same(g.snapshots.read(table, run_id), truth[table], healthy.block(table).merge_key):
            return "correct"
        if g.provenance.get(table, run_id).quality is Quality.STALE:
            return "yesterday"
        if right[table] and is_flagged:
            return "partial"
        return "wrong_flagged" if is_flagged else "wrong_silent"

    return max((one(t) for t in tables), key=SEVERITY.__getitem__)


# ---------------------------------------------------------------- cases


def final_tables(spec: PipelineSpec, broken: str) -> list[str]:
    """The tables at the end of the pipeline that depend on ``broken`` (or are it)."""
    reached, todo = set(), [broken]
    while todo:
        name = todo.pop()
        if name not in reached:
            reached.add(name)
            todo += dependents(spec, name)
    return [n for n in topological_order(spec) if n in reached and not dependents(spec, n)]


def seeds(day: int) -> tuple[list[int], int]:
    """The ordinary days before the broken one, and the broken one."""
    first = 1000 * (day + 1)
    return [first + i for i in range(HISTORY)], first + HISTORY


def build_history(root: Path, rows: int, day: int) -> None:
    for seed in seeds(day)[0]:
        with Guardian(day_spec(rows, seed), root) as g:
            assert Executor(g).run(f"day{seed}").ok


def run_case(args: tuple[str, int, int, str, str]) -> dict[str, Any] | None:
    history, rows, day, step, failure = args
    healthy = day_spec(rows, seeds(day)[1])
    truth = plain_run(healthy, {}, checks=False)
    fault = make_fault(failure, healthy.block(step), truth[step], seed=day)
    if fault is None:
        return None
    spec, registry = F.apply_faults(healthy, {step: [fault]})
    tables = final_tables(healthy, step)
    keys = {t: healthy.block(t).merge_key for t in tables}
    case: dict[str, Any] = {"day": day, "step": step, "failure": failure, "tables": tables}
    outcomes = {
        "none": judge_plain(plain_run(spec, registry, checks=False), truth, tables, keys),
        "stop": judge_plain(plain_run(spec, registry, checks=True), truth, tables, keys),
    }
    with tempfile.TemporaryDirectory(prefix="guardian-failure-") as tmp:
        root = Path(tmp) / "root"
        shutil.copytree(history, root)
        with Guardian(spec, root, registry=registry) as g:
            report = Executor(g).run("broken")
            outcomes["guardian"] = judge_guardian(g, report, "broken", healthy, truth, tables)
            case["reported_by"] = [
                {"step": r.block, "outcome": r.outcome.value, "held": r.quarantined}
                for r in report.blocks
                if r.outcome.value != "PASS" or r.quarantined
            ]
            case["rows_unaccounted"] = unaccounted_rows(g, "broken")
        # The step is fixed, and the day is run again.
        with Guardian(healthy, root) as g:
            Executor(g).run("rerun")
            case["correct_after_fix"] = all(
                g.snapshots.exists(t, "rerun")
                and same(g.snapshots.read(t, "rerun"), truth[t], keys[t])
                for t in tables
            )
    return {**case, "outcomes": outcomes}


def ordinary_days(rows: int, days: int) -> dict[str, int]:
    """Alarms on days when nothing is broken. Every one of them is false."""
    alarmed = 0
    with tempfile.TemporaryDirectory(prefix="guardian-ordinary-") as tmp:
        for i in range(days):
            with Guardian(day_spec(rows, 500 + i), Path(tmp)) as g:
                report = Executor(g).run(f"day{i:03d}")
                alarmed += flagged(g, report, f"day{i:03d}")
    return {"days": days, "days_with_an_alarm": alarmed}


def run(rows: int, days: int, ordinary: int, workers: int) -> dict[str, Any]:
    steps = topological_order(day_spec(rows, 1))
    started = datetime.now(UTC)
    with (
        tempfile.TemporaryDirectory(prefix="guardian-history-") as tmp,
        ProcessPoolExecutor(workers, multiprocessing.get_context("spawn")) as pool,
    ):
        roots = [Path(tmp) / f"day{d}" for d in range(days)]
        quiet = pool.submit(ordinary_days, rows, ordinary)
        for f in [pool.submit(build_history, root, rows, d) for d, root in enumerate(roots)]:
            f.result()
        jobs = [
            (str(roots[d]), rows, d, step, failure)
            for d in range(days)
            for step in steps
            for failure in FAILURES
        ]
        cases = []
        for i, case in enumerate(pool.map(run_case, jobs), 1):
            if case is not None:
                cases.append(case)
            if i % 32 == 0 or i == len(jobs):
                print(f"  {i}/{len(jobs)} cases", flush=True)
        false_alarms = quiet.result()
    changes = git("status", "--porcelain", "--untracked-files=no")
    return {
        "meta": {
            "rows": rows,
            "days": days,
            "history_days": HISTORY,
            "steps": steps,
            "steps_with_drift_check": [
                s for s in steps if day_spec(rows, 1).block(s).drift is not None
            ],
            "failures": FAILURES,
            "outcomes": OUTCOMES,
            "setups": SETUPS,
            "git_commit": git("rev-parse", "HEAD"),
            "git_dirty": bool(changes) if changes is not None else None,
            "started": started.isoformat(timespec="seconds"),
        },
        "ordinary_days": false_alarms,
        "cases": cases,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--rows", type=int, default=ROWS)
    parser.add_argument("--days", type=int, default=DAYS, help="broken days per failure")
    parser.add_argument("--ordinary-days", type=int, default=ORDINARY_DAYS)
    parser.add_argument("--workers", type=int, default=os.cpu_count() or 1)
    parser.add_argument("--quick", action="store_true", help="a small sanity check")
    parser.add_argument("--out-dir", type=Path, default=BENCH)
    args = parser.parse_args(argv)
    rows, days, ordinary = args.rows, args.days, args.ordinary_days
    if args.quick:
        rows, days, ordinary = QUICK["rows"], QUICK["days"], QUICK["ordinary_days"]
    data = run(rows, days, ordinary, args.workers)
    data["meta"]["quick"] = args.quick
    name = "failures-quick" if args.quick else "failures"
    path = args.out_dir / f"{name}.json"
    path.write_text(json.dumps(data, indent=1) + "\n", encoding="utf-8", newline="\n")
    text = render_failures_md(data)
    (args.out_dir / f"{name}.md").write_text(text, encoding="utf-8", newline="\n")
    for setup, label in SETUPS.items():
        print(label, dict(Counter(c["outcomes"][setup] for c in data["cases"])))
    print("ordinary days:", data["ordinary_days"])
    print("wrote", path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
