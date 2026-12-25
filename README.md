# Guardian

[![CI](https://github.com/SaurabhDusane/guardian/actions/workflows/ci.yml/badge.svg)](https://github.com/SaurabhDusane/guardian/actions/workflows/ci.yml)
[![Nightly](https://github.com/SaurabhDusane/guardian/actions/workflows/nightly.yml/badge.svg)](https://github.com/SaurabhDusane/guardian/actions/workflows/nightly.yml)

Guardian is a self-healing layer that attaches to an existing ETL pipeline. When one
block goes bad, the rest of the pipeline keeps running, and no row is silently lost.

- **Contain.** Every block's output is validated and snapshotted. Failing records are
  quarantined, never dropped, and consumers read the block's last-good snapshot or a
  declared fallback instead of the bad output.
- **Recover.** Once the block is fixed, its quarantined records are replayed into a new
  snapshot. A new version of a block can run in shadow on live inputs before it is
  promoted, and a promotion can be rolled back.
- **Explain.** An optional LLM agent diagnoses a failure from a redacted evidence bundle
  and can propose a fix as a draft pull request. It never merges or promotes anything.
- **One core, two runners.** The same core runs as a standalone YAML-driven DAG runner and
  as a Dagster plugin, and both run the identical pipeline spec.

[Case study and interactive demo](https://portfolio-website-two-sigma-63.vercel.app/projects/guardian) ·
[Failure test](#failure-test) ·
[Quickstart](#quickstart) ·
[Walkthrough of a failure](#walkthrough-heavy-corruption-in-one-block-scenario-3) ·
[Design decisions](#design-decisions)

## Failure test

Every step of the demo pipeline is broken in every way the test knows, and the tables at
the end of the pipeline are compared with what that day should have produced.

<!-- failure-test:start -->
189 failures: 8 steps, 8 kinds of failure, 3 different days of 10,000 orders each. Run 2026-12-24 at commit `856d7eab89`.

| What the final tables showed | No checks | Checks that stop the run | Guardian |
|---|---:|---:|---:|
| Today's numbers, all correct | 9 (5%) | 6 (3%) | 6 (3%) |
| Today's numbers, some rows or detail missing, flagged | 0 | 0 | 69 (37%) |
| Yesterday's numbers, flagged | 63 (33%) | 135 (71%) | 93 (49%) |
| Wrong numbers, but flagged | 0 | 0 | 5 (3%) |
| Wrong numbers, nothing flagged | 117 (62%) | 48 (25%) | 16 (8%) |

- **After the fix:** the day was run again and the final tables were fully correct in 189 of 189 cases.
- **Rows lost:** 0. Every row a step produced was in its output or in quarantine.
- **False alarms:** 0 on 30 ordinary days.
<!-- failure-test:end -->

**The three pipelines** run the same step functions on the same broken day, after five
ordinary days:
- **No checks:** the functions alone. A crash stops everything after it.
- **Checks that stop the run:** the same functions with the same schemas Guardian uses. A
  step with any failing row fails, and nothing after it runs. Steps that do not depend on it
  still do.
- **Guardian:** the demo pipeline as it ships.

A table that was not rebuilt still holds yesterday's numbers, in all three. A failure that
reaches two final tables gets the worse result of the two. "Some rows or detail missing" is
only given when every number in the table, recomputed from the rows it does contain, is right;
one cent off counts as wrong. Detail goes missing when a table is built from a fallback, which
has no customer segments.

Running the day again after a fix gives correct tables in any of the three. The difference is
what readers see until then, and whether anyone knows there is something to fix.

**What Guardian misses.** The one kind of failure that gets through is "every amount is 2%
too high". Each value is valid and the change is about as small as the difference between two
ordinary days. The skew check sometimes warns, but never holds the data back, and usually
nothing is flagged. Catching it takes a comparison with another source, such as the payment
provider's total, and Guardian does not do that.

**What the test changed.** Its first runs found four gaps, all fixed since: a fallback that
passed on the same skewed data it was meant to avoid, a dropped column that no schema
mentioned, a day with a missing column that made the next good day look wrong, and customer
ids that went missing without a trace. The table was made after those fixes.

**Limits.** The data is synthetic and well formed apart from the failure. Its ordinary days
all follow the same pattern, so the false-alarm count says nothing about weekends, holidays
or growth.

Every case is in [`bench/failures.md`](bench/failures.md). `uv run python
bench/run_failures.py` runs the test again; `--quick` is a smaller version. Nothing in it is
timed, so the result does not depend on the machine.

## Architecture

```mermaid
flowchart LR
    spec["pipeline.yaml<br/>(blocks, schemas, thresholds,<br/>fallback edges)"]

    subgraph adapters["Adapters (thin; no repair logic)"]
        direction TB
        standalone["Standalone runner<br/>spec_loader · executor · CLI"]
        dagster["Dagster plugin<br/>GuardianIOManager · asset checks · replay job"]
    end

    subgraph core["guardian.core (never imports dagster)"]
        direction TB
        facade["Guardian facade<br/>begin/complete_block · on_output · on_crash<br/>resolve_input · replay · set_block_status<br/>shadow · promote · rollback"]
        validation["validation<br/>Pandera: good / bad rows"]
        planner["planner<br/>which snapshot to read"]
        facade --> validation
        facade --> planner
    end

    subgraph storage["Storage root (./.guardian/)"]
        direction TB
        snaps[("snapshots/<br/>immutable Parquet<br/>+ last-good pointers")]
        quar[("quarantine.duckdb<br/>QUARANTINED / REPLAYED")]
        events[("events.jsonl + events.duckdb<br/>sampled structured events")]
        status[("block_status.json<br/>HEALTHY / DEGRADED / OUT")]
        versions[("versions.duckdb + shadow.duckdb<br/>active versions, promotions,<br/>shadow comparisons")]
        prov[("provenance.duckdb<br/>inputs, versions, quality<br/>per snapshot; block runs")]
        cands[("candidates/<br/>shadow outputs (never read<br/>by consumers)")]
    end

    spec --> standalone
    spec --> dagster
    standalone --> facade
    dagster --> facade
    facade --> snaps
    facade --> quar
    facade --> events
    facade --> status
    facade --> versions
    facade --> prov
    facade --> cands
```

| Layer | Modules | Responsibility |
|---|---|---|
| Core | `guardian/core/` | Models, validation, snapshot and quarantine stores, event log, reroute planner, version registry (`versions.py`), shadow comparison and policy (`shadow.py`), provenance, impact and lineage (`provenance.py`), `Guardian` facade. All repair and promotion semantics live here. |
| Standalone adapter | `guardian/runner/` | YAML → `PipelineSpec` (DAG checks), topological executor, `guardian` CLI. |
| Dagster adapter | `guardian/adapters/dagster/` | IO manager (`handle_output` → core, `load_input` → `resolve_input`), `guardian_validation` and `guardian_shadow` asset checks, `guardian_replay` job, `Definitions` built from the same YAML. |
| Demo | `guardian/demo/` | Messy synthetic orders behind a `DatasetLoader` interface, blocks b1–b8 (every DAG role is represented), schemas, fault injection. |

## Quickstart

Requires Python 3.11+ and [uv](https://docs.astral.sh/uv/).

### Standalone

```bash
uv sync                                        # core + dev tools
uv run guardian run demo/pipeline.yaml         # run the demo; prints a per-block summary
uv run guardian status                         # health, last-good run, quarantine counts
uv run guardian set-status b6_enrich OUT       # take a block out for optimization
uv run guardian run demo/pipeline.yaml         # b8 now reads b5 through the fallback adapter
uv run guardian set-status b6_enrich HEALTHY
uv run guardian replay b2_parse                # re-run a (fixed) block on its quarantine
uv run guardian shadow start b6_enrich v2      # shadow a new version of any block
uv run guardian shadow status                  # ...then promote / rollback / stop
uv run guardian impact b5_normalize            # what did a degraded block touch?
uv run guardian lineage b8_aggregate <run_id>  # where did a snapshot come from?
uv run pytest                                  # fast default test suite (see Development)
```

`demo/pipeline.yaml` is looked up in the working directory first, then inside the
installed package, so the command works from anywhere. Storage defaults to `./.guardian/`
(use `--root` to change it). `guardian run` also takes `--run-id`, `--sample-rate`, and
`--fault` for fault injection, and `--only BLOCK` to re-run selected blocks against the
current last-good snapshots (see the walkthrough below).

### Dagster

```bash
uv sync --extra dagster                        # or: uv pip install -e ".[dagster]"
uv run pytest -m dagster                       # the scenario suite under Dagster (slow)
```

In-process, from Python:

```python
from guardian.adapters.dagster.definitions import DEMO_SPEC, definitions_for
from guardian.adapters.dagster.io_manager import RUN_ID_TAG

defs = definitions_for(DEMO_SPEC, ".guardian")  # same YAML as the standalone runner
result = defs.resolve_job_def("guardian_pipeline").execute_in_process(tags={RUN_ID_TAG: "d1"})
for check in result.get_asset_check_evaluations():
    print(check.asset_key.to_user_string(), check.metadata["outcome"].value)

defs.resolve_job_def("guardian_replay").execute_in_process(
    run_config={"ops": {"guardian_replay_op": {"config": {"block": "b6_enrich"}}}}
)
```

With the Dagster UI (`dagster-webserver` comes with the extra):

```bash
GUARDIAN_ROOT=.guardian uv run dagster dev -m guardian.adapters.dagster.definitions
```

Every block is an asset with a `guardian_validation` check. `guardian_pipeline`
materializes all of them, and `guardian_replay` replays one block. Both modes share the
same storage format, so `guardian status --spec demo/pipeline.yaml --root <root>` works on a
root that Dagster wrote.

## Repair semantics

Every adapter must honor the following contract, and the scenario suite enforces it for
both runners.

**On a block's output: `on_output(block, run_id, df) -> Decision`**

1. Validate `df` against the block's Pandera schema. Rows are split into good and bad,
   and each bad row gets a `rule_name` and a `reason`. A frame-level failure (a missing
   column, a frame-wide check) is a *schema-level* failure. So are good rows that no
   snapshot can hold, such as a column with both text and numbers.
2. Bad rows go to quarantine with `block, run_id, rule_name, reason, ts, status`
   (`QUARANTINED`) and the original row as `payload_json`.
3. If the bad-row fraction is at or below the block's `quarantine_threshold`, the good
   rows are written as the immutable snapshot `(block, run_id)` and promoted to
   last-good. The block becomes `HEALTHY` and the decision is **PASS**.
4. Above the threshold, or on a schema-level failure, nothing is promoted. The block
   becomes `DEGRADED` and the decision is **ROLLBACK**, so consumers keep reading the
   previous last-good snapshot. The rows that were still good are quarantined too
   (rule `rollback`) so nothing is lost.
5. If the block function raises (or does not return a DataFrame with unique column names),
   the result is **ROLLBACK** with reason `crash`.

**On a consumer's input: `resolve_input(block, upstream) -> DataRef`**

| Upstream status | Fallback edge for (block, upstream)? | Reads |
|---|---|---|
| `HEALTHY` | n/a | upstream's latest last-good snapshot |
| `DEGRADED` or `OUT` | yes, and the fallback source is `HEALTHY` with a last-good | the fallback source's last-good, passed through the edge's `adapter` |
| `DEGRADED` or `OUT` | no, or the fallback source is itself `DEGRADED`/`OUT` (or has no snapshot) | upstream's last-good, marked `stale`, with **no** adapter |
| `DEGRADED` or `OUT` | upstream has no last-good either | `NoSafeInputError`; the block is reported `BLOCKED` and the rest of the pipeline continues |
| `HEALTHY` | upstream has never been promoted | `NoSafeInputError` (as above) |

An unhealthy fallback source is never used, even if it has a snapshot: when several
blocks are unhealthy at once, a consumer falls back to stale data from the block it
actually depends on. A source block (no inputs) that is `DEGRADED` or `OUT` needs no
special case: its dependents follow the same table.

Every resolution emits a `RESOLVE` or `REROUTE` event naming the source actually read.

**Recovery**

- `replay(block)` re-runs the block's (fixed) function on its `QUARANTINED` records and
  validates the result. Records whose rows now pass are marked `REPLAYED`; the rest stay
  `QUARANTINED`. Records are never deleted. The result reports `replayed` and
  `still_failing`. Where the recovered rows go depends on the block's `merge_key`:
  - **With a `merge_key`** (for example `merge_key: [order_id]` in the YAML), the
    recovered rows are *upserted* into a copy of the last-good snapshot. On a key
    conflict the replayed row wins, and among replayed rows the newest quarantine record
    wins. The result is written as a new snapshot and promoted to last-good, and the
    block becomes `HEALTHY`.
  - **Without one**, Guardian cannot tell a correction from a duplicate, so it does not
    merge. The recovered rows are written to their own snapshot, last-good is left
    unchanged, and a `WARN` event says the merge was skipped.
- Replay is **idempotent**. It only consumes `QUARANTINED` records, so running it again
  finds nothing to do and changes nothing. A replay that dies after writing its snapshot
  but before marking records can simply be re-run: the keyed upsert produces the same
  rows, not duplicates.
- `set_block_status(block, HEALTHY | OUT)` is the human control. An `OUT` block is
  skipped and its consumers reroute. `DEGRADED` is only ever set by Guardian.

**Events.** Structured JSON events go to `events.jsonl` and a DuckDB table. Routine
events are sampled at `--sample-rate`, while `PROMOTION`, `WARN`, `ERROR`, `ROLLBACK`,
`REROUTE` and `QUARANTINE` are always kept.

## Walkthrough: heavy corruption in one block (scenario 3)

The demo pipeline turns messy e-commerce orders into daily revenue by region and
customer segment, plus a per-customer summary:

```
b1_ingest → b2_parse → b3_standardize → b4_clean → b5_normalize ─┬→ b6_enrich → b8_aggregate
                                                                  │      └─ fallback for b6 ─┘
                                                                  │         (adapter b5_to_b6_shape)
                                                                  └→ b7_customers
```

**This walkthrough uses b6, but nothing in Guardian is specific to b6.** Every command
takes the block name as an argument and works for any block in the spec. What happens to
a failing block's dependents depends only on its role in the DAG: a fallback edge that
replaces it, no fallback, or no dependents at all. The scenario suite runs the same
failures against one block of every role (see [Testing by DAG role](#testing-by-dag-role)),
and [a second example below](#the-same-flow-on-another-block-b2_parse) runs the flow on
`b2_parse`, which has no fallback.

**1. A normal run.** The raw data is deliberately messy: the 57 rows quarantined in b1–b4
fall under their thresholds, so every block passes.

```
$ guardian run demo/pipeline.yaml --run-id r1
                                    Pipeline 'demo' - run r1
┏━━━━━━━━━━━━━━━━┳━━━━━━━━━┳━━━━━━━━━┳━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━┳━━━━━━┓
┃ block          ┃ outcome ┃ status  ┃ rows in ┃ promoted ┃ quarantined ┃ read from      ┃ note ┃
┡━━━━━━━━━━━━━━━━╇━━━━━━━━━╇━━━━━━━━━╇━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━╇━━━━━━┩
│ b1_ingest      │ PASS    │ HEALTHY │       0 │      498 │           2 │ -              │      │
│ b2_parse       │ PASS    │ HEALTHY │     498 │      475 │          23 │ b1_ingest      │      │
│ b3_standardize │ PASS    │ HEALTHY │     475 │      462 │          13 │ b2_parse       │      │
│ b4_clean       │ PASS    │ HEALTHY │     462 │      443 │          19 │ b3_standardize │      │
│ b5_normalize   │ PASS    │ HEALTHY │     443 │      443 │           0 │ b4_clean       │      │
│ b6_enrich      │ PASS    │ HEALTHY │     443 │      443 │           0 │ b5_normalize   │      │
│ b7_customers   │ PASS    │ HEALTHY │     443 │      115 │           0 │ b5_normalize   │      │
│ b8_aggregate   │ PASS    │ HEALTHY │     443 │      130 │           0 │ b6_enrich      │      │
└────────────────┴─────────┴─────────┴─────────┴──────────┴─────────────┴────────────────┴──────┘
run r1: 8 blocks, 57 rows quarantined. Storage: .guardian
```

**2. b6 goes bad.** We inject a fault that corrupts the `region` and `segment` columns
in 50% of b6's output. That is far above b6's 10% threshold.

```
$ guardian run demo/pipeline.yaml --run-id r2 --fault b6_enrich:corrupt:0.5:region,segment
                                                     Pipeline 'demo' - run r2
┏━━━━━━━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━┓
┃ block          ┃ outcome  ┃ status   ┃ rows in ┃ promoted ┃ quarantined ┃ read from                 ┃ note                     ┃
┡━━━━━━━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━┩
│ b1_ingest      │ PASS     │ HEALTHY  │       0 │      498 │           2 │ -                         │                          │
│ b2_parse       │ PASS     │ HEALTHY  │     498 │      475 │          23 │ b1_ingest                 │                          │
│ b3_standardize │ PASS     │ HEALTHY  │     475 │      462 │          13 │ b2_parse                  │                          │
│ b4_clean       │ PASS     │ HEALTHY  │     462 │      443 │          19 │ b3_standardize            │                          │
│ b5_normalize   │ PASS     │ HEALTHY  │     443 │      443 │           0 │ b4_clean                  │                          │
│ b6_enrich      │ ROLLBACK │ DEGRADED │     443 │        0 │         443 │ b5_normalize              │ bad-row fraction 0.5011  │
│                │          │          │         │          │             │                           │ exceeds threshold 0.1    │
│ b7_customers   │ PASS     │ HEALTHY  │     443 │      115 │           0 │ b5_normalize              │                          │
│ b8_aggregate   │ PASS     │ HEALTHY  │     443 │       98 │           0 │ b5_normalize (fallback    │                          │
│                │          │          │         │          │             │ for b6_enrich)            │                          │
└────────────────┴──────────┴──────────┴─────────┴──────────┴─────────────┴───────────────────────────┴──────────────────────────┘
run r2: 8 blocks, 500 rows quarantined. Storage: .guardian
```

This single run shows all three repair actions:

- **Rollback.** b6's r2 output is not promoted, and b6's last-good stays at r1.
- **Quarantine.** All 443 rows are kept. The 222 corrupt rows are stored under rule
  `region:isin(['NA', 'EU'])`, and the other 221 under `rollback` because the batch as a
  whole was rejected.
- **Reroute.** b8 reads *this run's* b5 output through `b5_to_b6_shape`, so the revenue
  numbers are current. Only the segment breakdown is lost: segments are `unassigned` on
  that path, which is why b8 has 98 rows instead of 130. b7 does not depend on b6 and is
  unaffected.

The event log records why:

```json
{"kind": "ROLLBACK", "block": "b6_enrich", "run_id": "r2",
 "data": {"reason": "bad-row fraction 0.5011 exceeds threshold 0.1", "last_good_run_id": "r1"}}
{"kind": "QUARANTINE", "block": "b6_enrich", "run_id": "r2",
 "data": {"rows": 443, "rules": {"region:isin(['NA', 'EU'])": 222, "rollback": 221}}}
{"kind": "REROUTE", "block": "b8_aggregate", "run_id": "r2",
 "data": {"upstream": "b6_enrich", "upstream_status": "DEGRADED", "source": "b5_normalize",
          "source_run_id": "r2", "adapter": "demo.blocks:b5_to_b6_shape", "stale": false}}
```

**3. Status.** b6 is `DEGRADED`, still serving r1, with 443 rows waiting in quarantine.
The `version` and `shadow` columns come into play in [Shadow promotion](#shadow-promotion).
(The counts for b1–b4 add up over both runs.)

```
$ guardian status
┏━━━━━━━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━┳━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━┳━━━━━━━━━━┓
┃ block          ┃ status   ┃ version ┃ shadow ┃ last-good run ┃ quarantined ┃ replayed ┃
┡━━━━━━━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━╇━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━╇━━━━━━━━━━┩
│ b1_ingest      │ HEALTHY  │ v1      │ -      │ r2            │ 4           │ 0        │
│ b2_parse       │ HEALTHY  │ v1      │ -      │ r2            │ 46          │ 0        │
│ b3_standardize │ HEALTHY  │ -       │ -      │ r2            │ 26          │ 0        │
│ b4_clean       │ HEALTHY  │ -       │ -      │ r2            │ 38          │ 0        │
│ b5_normalize   │ HEALTHY  │ v1      │ -      │ r2            │ 0           │ 0        │
│ b6_enrich      │ DEGRADED │ v1      │ -      │ r1            │ 443         │ 0        │
│ b7_customers   │ HEALTHY  │ v1      │ -      │ r2            │ 0           │ 0        │
│ b8_aggregate   │ HEALTHY  │ -       │ -      │ r2            │ 0           │ 0        │
└────────────────┴──────────┴─────────┴────────┴───────────────┴─────────────┴──────────┘
```

**4. Fix and replay.** The fault was only for that run, so the "fixed" b6 is simply the
real one. Replay re-derives `region` and `segment` from the intact columns, and all 443
records pass. b6 declares `merge_key: [order_id]`, so the recovered rows are upserted into
b6's last-good snapshot (r1). r1 and r2 contain the same generated orders, so every
recovered row replaces its r1 version, and the new snapshot has 443 rows with unique
`order_id`s, not 886. A second replay has nothing left to do:

```
$ guardian replay b6_enrich
b6_enrich: replayed 443, still failing 0, upserted into new last-good snapshot replay-20260926T055359-f98e54

$ guardian replay b6_enrich
b6_enrich: replayed 0, still failing 0 (nothing to replay)

$ guardian status
│ b6_enrich      │ HEALTHY │ v1      │ -      │ replay-20260926T055359-f98e54 │ 0           │ 443      │
```

b6 is `HEALTHY` again, with a new promoted snapshot. Its 443 records are still in
quarantine, now marked `REPLAYED`.

**5. Refresh b8.** b8's r2 output was computed on the fallback path. Re-running just b8
reads the recovered b6 snapshot, and the result is identical to the clean r1 aggregates:
the same 130 rows with the same values. The scenario suite asserts this under both runners
for the fallback-protected block's descendants
(`test_descendants_after_replay_match_clean_run`).

```
$ guardian run demo/pipeline.yaml --run-id r3 --only b8_aggregate
                                                Pipeline 'demo' - run r3
┏━━━━━━━━━━━━━━┳━━━━━━━━━┳━━━━━━━━━┳━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━┓
┃ block        ┃ outcome ┃ status  ┃ rows in ┃ promoted ┃ quarantined ┃ read from                               ┃ note ┃
┡━━━━━━━━━━━━━━╇━━━━━━━━━╇━━━━━━━━━╇━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━┩
│ b8_aggregate │ PASS    │ HEALTHY │     443 │      130 │           0 │ b6_enrich@replay-20260926T055359-f98e54 │      │
└──────────────┴─────────┴─────────┴─────────┴──────────┴─────────────┴─────────────────────────────────────────┴──────┘
run r3: 1 blocks, 0 rows quarantined. Storage: .guardian
```

> **Note: replay needs a `merge_key` to merge.** Without one, replay does not append
> (appending would have duplicated all 443 orders here). It writes the recovered rows to
> a separate snapshot, leaves last-good alone, and warns:
>
> ```
> $ guardian replay b6_enrich
> b6_enrich: replayed 443, still failing 0
> WARN: no merge_key declared; replayed rows written to separate snapshot replay-20260926T022401-2c26b9, last-good unchanged
> ```
>
> The matching `WARN` event, which is never sampled out, records the snapshot name and the
> unchanged last-good run. Every demo block declares a `merge_key`.

The same scenario runs under Dagster in `tests/scenarios`. There, the failing block's
`guardian_validation` check fails with `outcome=ROLLBACK`, and its dependents' inputs are
resolved by the IO manager.

### The same flow on another block: b2_parse

b2 has no fallback edge (role `unprotected`), so when it crashes its dependent b3 reads
b2's last-good snapshot, marked `(stale)`, with no adapter. Everything downstream still
runs, on data that is one run old at b2:

```
$ guardian run demo/pipeline.yaml --run-id r4 --fault b2_parse:crash
                                        Pipeline 'demo' - run r4
┏━━━━━━━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━┓
┃ block          ┃ outcome  ┃ status   ┃ rows in ┃ promoted ┃ quarantined ┃ read from           ┃ note  ┃
┡━━━━━━━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━┩
│ b1_ingest      │ PASS     │ HEALTHY  │       0 │      498 │           2 │ -                   │       │
│ b2_parse       │ ROLLBACK │ DEGRADED │     498 │        0 │           0 │ b1_ingest           │ crash │
│ b3_standardize │ PASS     │ HEALTHY  │     475 │      462 │          13 │ b2_parse@r2 (stale) │       │
│ b4_clean       │ PASS     │ HEALTHY  │     462 │      443 │          19 │ b3_standardize      │       │
│ b5_normalize   │ PASS     │ HEALTHY  │     443 │      443 │           0 │ b4_clean            │       │
│ b6_enrich      │ PASS     │ HEALTHY  │     443 │      443 │           0 │ b5_normalize        │       │
│ b7_customers   │ PASS     │ HEALTHY  │     443 │      115 │           0 │ b5_normalize        │       │
│ b8_aggregate   │ PASS     │ HEALTHY  │     443 │      130 │           0 │ b6_enrich           │       │
└────────────────┴──────────┴──────────┴─────────┴──────────┴─────────────┴─────────────────────┴───────┘
run r4: 8 blocks, 34 rows quarantined. Storage: .guardian
```

b2 is `DEGRADED` and nothing was quarantined, because a crash produces no rows. Once b2
is fixed (here: the next run without the fault), it passes, returns to `HEALTHY`, and b3
reads it fresh again. `guardian replay b2_parse` works the same way as for b6 whenever b2
has quarantined rows.

## Shadow promotion

Any block can have several implementations. A new one runs **in shadow** next to the
live one on real data, and is promoted only when it has proven itself. Nothing in Guardian
is specific to a block: every command takes the block name, and scenarios 7a–7g run
against one block of every DAG role, under both runners
([`tests/scenarios/test_shadow.py`](tests/scenarios/test_shadow.py)).

```yaml
  - name: b6_enrich
    versions:
      v1: demo.blocks:enrich        # live
      v2: demo.blocks:enrich_v2     # candidate: handles " c0042"-style ids too
      v_bad: demo.blocks:enrich_bad # an off-by-one in the VIP rule
    active: v1
    merge_key: [order_id]           # needed to diff and to replay
    shadow:                         # optional; these are the defaults
      required_runs: 3
      max_changed_fraction: 0.01
      # min_pass_rate: 1 - quarantine_threshold
```

A source block also declares `load:` (b1 does): the loader runs once per run and every
version receives the same loaded frame.

**How it works**

- **Candidates run on live inputs.** `guardian shadow start <block> <version>` registers
  a candidate. On every run it is executed on the same resolved live inputs as the
  active version, even when the block is `OUT`, and even if an upstream block has its
  own candidate: candidates never read each other.
- **Consumers never see candidates.** A candidate's output goes to a separate candidate
  store (`.guardian/candidates/<version>/…`) that `resolve_input` never reads.
- **Every run is compared.**
  - *Parity mode* (the live version passed on this run): a row-level diff against the
    live output on `merge_key`, counting added, removed and changed rows and naming the
    changed columns, plus per-column stats (null rate, mean, distinct count).
  - *Absolute mode* (the live version is `DEGRADED` or `OUT`, so there is no trustworthy
    baseline): the candidate's validation pass rate plus stats.
- **Promotion policy.** A candidate auto-promotes only after `required_runs` consecutive
  parity runs within tolerance. Absolute mode, or `shadow start --expect-diff` (an
  intended behaviour change), needs `guardian shadow promote <block> --approve`.
  Approval never promotes a candidate that fails `min_pass_rate` on its latest run.
- **Promoting** makes the new version active in the version registry, which overrides
  the spec's `active`. It also marks the block `HEALTHY`, so its dependents go back to
  their normal edges, and replays its quarantine through the new version (idempotent
  via `merge_key`).
- **Crash-safe.** A promotion is recorded as `PROMOTING` first, and completes only at
  the end. If it is interrupted, the old version stays live, `guardian status` shows
  `PROMOTING`, and running `guardian shadow promote <block>` again resumes it.
- **Reversible.** `guardian shadow rollback <block>` makes the previous version active
  again. Snapshots are immutable, so no data is rewritten.
- **Provenance.** Every snapshot records its version and where each input came from,
  with a quality of `FRESH`, `STALE` or `FALLBACK`. The worst input quality propagates
  downstream.

### Example: b6_enrich

A subtly wrong candidate is caught on its first run, and the live output is untouched:

```
$ guardian shadow start b6_enrich v_bad
b6_enrich: shadowing v_bad next to live v1

$ guardian run demo/pipeline.yaml --run-id r2

$ guardian shadow status b6_enrich
      b6_enrich: candidate v_bad vs live v1 (max changed 1.00%, min pass rate 90.00%, 3 runs to auto-promote)
┏━━━━━┳━━━━━━━━┳━━━━━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━┳━━━━━━━━━┳━━━━━━━━━┳━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━┳━━━━┓
┃ run ┃ mode   ┃ live rows ┃ cand. rows ┃ added ┃ removed ┃ changed ┃ changed % ┃ changed columns ┃ pass rate ┃ ok ┃
┡━━━━━╇━━━━━━━━╇━━━━━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━╇━━━━━━━━━╇━━━━━━━━━╇━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━╇━━━━┩
│ r2  │ PARITY │       443 │        443 │     0 │       0 │     184 │    41.53% │ segment         │   100.00% │ no │
└─────┴────────┴───────────┴────────────┴───────┴─────────┴─────────┴───────────┴─────────────────┴───────────┴────┘

$ guardian shadow promote b6_enrich
promoting 'b6_enrich' to 'v_bad' needs approval: it has 0 consecutive parity run(s) within tolerance; 3 are required; latest run: changed fraction 0.4153 > max_changed_fraction 0.01 (columns: segment). Use `guardian shadow promote b6_enrich --approve`.

$ guardian shadow stop b6_enrich
b6_enrich: stopped shadowing v_bad
```

The genuine improvement matches the live output exactly (0 changed rows) and
auto-promotes after its third run:

```
$ guardian shadow start b6_enrich v2
b6_enrich: shadowing v2 next to live v1

$ guardian run demo/pipeline.yaml --run-id r3
$ guardian run demo/pipeline.yaml --run-id r4
$ guardian shadow status
                            Pipeline 'demo' - blocks in shadow
┏━━━━━━━━━━━┳━━━━━━┳━━━━━━━━━━━┳━━━━━━┳━━━━━━━━━━━┳━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┓
┃ block     ┃ live ┃ candidate ┃ runs ┃ last mode ┃ streak ┃ promotion                   ┃
┡━━━━━━━━━━━╇━━━━━━╇━━━━━━━━━━━╇━━━━━━╇━━━━━━━━━━━╇━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┩
│ b6_enrich │ v1   │ v2        │ 2    │ PARITY    │ 2/3    │ auto after 3 ok parity runs │
└───────────┴──────┴───────────┴──────┴───────────┴────────┴─────────────────────────────┘

$ guardian run demo/pipeline.yaml --run-id r5

$ guardian status
┏━━━━━━━━━━━━━━━━┳━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━┳━━━━━━━━━━┓
┃ block          ┃ status  ┃ version       ┃ shadow ┃ last-good run ┃ quarantined ┃ replayed ┃
┡━━━━━━━━━━━━━━━━╇━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━╇━━━━━━━━━━┩
│ b1_ingest      │ HEALTHY │ v1            │ -      │ r5            │ 10          │ 0        │
│ b2_parse       │ HEALTHY │ v1            │ -      │ r5            │ 115         │ 0        │
│ b3_standardize │ HEALTHY │ -             │ -      │ r5            │ 65          │ 0        │
│ b4_clean       │ HEALTHY │ -             │ -      │ r5            │ 95          │ 0        │
│ b5_normalize   │ HEALTHY │ v1            │ -      │ r5            │ 0           │ 0        │
│ b6_enrich      │ HEALTHY │ v2 (spec: v1) │ -      │ r5            │ 0           │ 0        │
│ b7_customers   │ HEALTHY │ v1            │ -      │ r5            │ 0           │ 0        │
│ b8_aggregate   │ HEALTHY │ -             │ -      │ r5            │ 0           │ 0        │
└────────────────┴─────────┴───────────────┴────────┴───────────────┴─────────────┴──────────┘

$ guardian shadow rollback b6_enrich
b6_enrich: rolled back v2 -> v1; last-good is r5
```

The event log has the audit trail. `PROMOTION` events are never sampled out:
`PROMOTE PROMOTING auto v1→v2`, `PROMOTE COMPLETED auto v1→v2`, then
`ROLLBACK COMPLETED v2→v1`.

### The same on another block: an OUT block in absolute mode

With the live version out of service there is no baseline, so the candidate is judged
on its own pass rate, and promotion needs an explicit approval. Promoting brings the
block back to `HEALTHY` and b3 off its stale read:

```
$ guardian set-status b2_parse OUT
$ guardian shadow start b2_parse v2
$ guardian run demo/pipeline.yaml --run-id r6
│ b2_parse       │ SKIPPED │ OUT     │       0 │        0 │           0 │ b1_ingest           │ taken out (status OUT) │
│ b3_standardize │ PASS    │ HEALTHY │     475 │      462 │          13 │ b2_parse@r5 (stale) │                        │

$ guardian shadow status b2_parse
┃ run ┃ mode     ┃ live rows ┃ cand. rows ┃ added ┃ removed ┃ changed ┃ changed % ┃ changed columns ┃ pass rate ┃ ok  ┃
│ r6  │ ABSOLUTE │         - │        475 │     - │       - │       - │         - │ -               │    95.38% │ yes │

$ guardian shadow promote b2_parse
promoting 'b2_parse' to 'v2' needs approval: the active version is not healthy, so there is no baseline (absolute mode). Use `guardian shadow promote b2_parse --approve`.

$ guardian shadow promote b2_parse --approve
b2_parse: promoted v1 -> v2 (approved); replayed 0 quarantined record(s) through v2, still failing 115; b2_parse is HEALTHY

$ guardian run demo/pipeline.yaml --run-id r7
│ b2_parse       │ PASS    │ HEALTHY │     498 │      475 │          23 │ b1_ingest      │      │
│ b3_standardize │ PASS    │ HEALTHY │     475 │      462 │          13 │ b2_parse       │      │
```

(The 115 records that still fail are b2's genuinely unparseable rows from earlier runs,
such as `"not a date"`; v2 recovers only day-first dates and epoch timestamps, and the
demo data has none of those.)

### In Dagster

The candidate runs inside the same asset materialization as the live version: the asset
body prepares the inputs through core, and `GuardianIOManager.handle_output` calls
`Guardian.complete_block`, which records the live decision and then runs the shadow
comparison. The comparison appears in two places:

- **Materialization metadata** (`shadow_version`, `shadow_mode`,
  `shadow_changed_fraction`, `shadow_changed_columns`, `shadow_pass_rate`, …).
- **A `guardian_shadow` asset check** on every versioned block. It fails with severity
  WARN when the candidate is out of tolerance; a bad candidate never affects live data.

Promotion, rollback and approval are human actions that go through the core or the CLI,
and a promotion completed from the CLI takes effect on the next Dagster run.

## Blast radius

When a block goes bad, the next question is *what did it touch?* Guardian records
provenance for every snapshot it writes, in `.guardian/provenance.duckdb`:

- the block version that produced it;
- for each input, the snapshot actually read (`block@run_id`). That is the upstream's
  own snapshot, a fallback source's snapshot and adapter, or a stale last-good one;
- a quality flag of `FRESH`, `STALE` or `FALLBACK`.

A snapshot's quality is the worst of its inputs (FALLBACK > STALE > FRESH), and each
input's quality includes the quality of the snapshot it read, so degradation propagates
downstream. Every block's outcome per run (PASS, ROLLBACK, SKIPPED, BLOCKED) is recorded
too.

Two commands answer the question for **any block**:

- `guardian impact <block> [--since <run_id>]` lists the block's own degraded runs,
  then every downstream snapshot that read it while it was unhealthy, and transitively
  everything that read those snapshots.
- `guardian lineage <block> <run_id>` prints the upstream provenance tree of one
  snapshot.

Quality is not written into your data by default. A block can opt in with
`annotate_quality: true`, which appends a `_guardian_quality` column to its promoted
output; the demo does this for `b7_customers`. In Dagster, the same information is
attached to each materialization as `guardian_quality`, `guardian_inputs` (a one-line
summary) and `guardian_provenance` (the full record, as JSON).

### Example

Four demo runs: r1 is clean, r2 crashes `b6_enrich`, r3 crashes `b5_normalize`, and r4
is clean again. When b6 is down, b8 falls back to b5 through the adapter, so the damage
is contained:

```
$ guardian impact b6_enrich
┏━━━━━━━━━━━━━━┳━━━━━┳━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┓
┃ snapshot     ┃ run ┃ relation   ┃ quality / outcome ┃ how                                                            ┃
┡━━━━━━━━━━━━━━╇━━━━━╇━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┩
│ b6_enrich    │ r2  │ self       │ ROLLBACK          │ crash                                                          │
│ b8_aggregate │ r2  │ downstream │ FALLBACK          │ read b6_enrich: fallback to b5_normalize@r2 via                │
│              │     │            │                   │ demo.blocks:b5_to_b6_shape                                     │
└──────────────┴─────┴────────────┴───────────────────┴────────────────────────────────────────────────────────────────┘
b6_enrich: 1 degraded run(s); 1 downstream snapshot(s) in 1 block(s) touched.

$ guardian lineage b8_aggregate r2
b8_aggregate@r2  FALLBACK  (run)
└── as b6_enrich, via adapter demo.blocks:b5_to_b6_shape: b5_normalize@r2  FRESH  (run, version v1)
    └── b4_clean@r2  FRESH  (run)
        └── b3_standardize@r2  FRESH  (run)
            └── b2_parse@r2  FRESH  (run, version v1)
                └── b1_ingest@r2  FRESH  (run, version v1)
```

b5 has two dependents and no fallback edge replaces it, so its crash reaches further.
b6 and b7 read the previous b5 snapshot (STALE), and b8 inherits that through b6:

```
$ guardian impact b5_normalize
┏━━━━━━━━━━━━━━┳━━━━━┳━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┓
┃ snapshot     ┃ run ┃ relation   ┃ quality / outcome ┃ how                                      ┃
┡━━━━━━━━━━━━━━╇━━━━━╇━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┩
│ b5_normalize │ r3  │ self       │ ROLLBACK          │ crash                                    │
│ b6_enrich    │ r3  │ downstream │ STALE             │ read b5_normalize: stale b5_normalize@r2 │
│ b7_customers │ r3  │ downstream │ STALE             │ read b5_normalize: stale b5_normalize@r2 │
│ b8_aggregate │ r3  │ downstream │ STALE             │ read b6_enrich@r3                        │
└──────────────┴─────┴────────────┴───────────────────┴──────────────────────────────────────────┘
b5_normalize: 1 degraded run(s); 3 downstream snapshot(s) in 3 block(s) touched.

$ guardian lineage b8_aggregate r3
b8_aggregate@r3  STALE  (run)
└── b6_enrich@r3  STALE  (run, version v1)
    └── stale b5_normalize (DEGRADED): b5_normalize@r2  FRESH  (run, version v1)
        └── b4_clean@r2  FRESH  (run)
            └── b3_standardize@r2  FRESH  (run)
                └── b2_parse@r2  FRESH  (run, version v1)
                    └── b1_ingest@r2  FRESH  (run, version v1)

$ guardian impact b5_normalize --since r4
b5_normalize: 0 degraded run(s); 0 downstream snapshot(s) in 0 block(s) touched.
```

A leaf block has nothing downstream, so its impact is only itself:

```
$ guardian run demo/pipeline.yaml --run-id r5 --fault b8_aggregate:crash
$ guardian impact b8_aggregate
┏━━━━━━━━━━━━━━┳━━━━━┳━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━┳━━━━━━━┓
┃ snapshot     ┃ run ┃ relation ┃ quality / outcome ┃ how   ┃
┡━━━━━━━━━━━━━━╇━━━━━╇━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━╇━━━━━━━┩
│ b8_aggregate │ r5  │ self     │ ROLLBACK          │ crash │
└──────────────┴─────┴──────────┴───────────────────┴───────┘
b8_aggregate: 1 degraded run(s); 0 downstream snapshot(s) in 0 block(s) touched.
```

`b7_customers` opts into the annotation, so its r3 output carries
`_guardian_quality = STALE`, while its r1 output carries `FRESH`.

**How it is tested.** Scenarios 8a–8f run for every DAG role, under both runners
([`tests/scenarios/test_provenance.py`](tests/scenarios/test_provenance.py)):
- a fallback reader is FALLBACK;
- unprotected dependents are STALE;
- a source fault degrades the whole downstream subgraph;
- when both the fallback source and the block it replaces are down, the reader is STALE
  and gets no adapter;
- after a shadow promotion and replay, the next run is FRESH end to end.

8f is a hypothesis property test. It places random faults (crash, corruption, OUT) over
several runs, then checks `impact` for every block against four independent checks:
- an upward search over the recorded lineage (`impact` itself searches downward);
- the runner's own outcomes;
- the DAG (only descendants are touched, and every dependent that ran is);
- the quality flags.

## Drift detection

Validation catches rows that are *wrong*. Some failures are only visible in aggregate:
every row passes the schema, but the output as a whole no longer looks like the block's
output. Examples: a currency feed stuck on one value, amounts that doubled, a category
that quietly took over. Any block can opt into statistical drift detection:

```yaml
- name: b6_enrich
  drift: true                 # defaults, or:
  # drift:
  #   window: 5               # learn from the last 5 promoted snapshots
  #   min_history: 2          # no verdict until 2 exist
  #   warn: {psi: 0.1, z: 3}  # log a DRIFT event
  #   fail: {psi: 0.25, z: 6} # treat as a validation failure (ROLLBACK)
  #   columns: [...]          # default: numeric + categorical (<= max_categories values)
  #   exclude: [...]
```

**Profile.** Guardian learns a profile from the block's last `window` promoted
snapshots, the runs it PASSed. Per column it records the null rate and, for numeric
columns, the mean, std and quantile bins; for categorical ones, the category
frequencies. For datetimes and text with more than `max_categories` distinct values, such as
emails, it records only the null rate (`presence`). Merge-key columns are not profiled: they
are row identity, not a distribution. A run that lacks a column, or that was built from a
fallback, does not count towards what is normal.

**Score.** After validation passes, each run's good rows are scored against the
profile:

- **PSI** (population stability index) for every tracked column. Categorical columns
  compare category shares; numeric columns compare the share of rows in each of the
  profile's quantile bins. Nulls get a bin of their own, so a null burst moves the PSI
  too, and an unseen category counts as `__other__`. A PSI only counts if it is also above
  what random sampling can produce for that many rows and bins. Without that, a table with a
  few hundred rows raises false alarms.
- **z-score** of the mean shift for numeric columns: `|mean_now − mean_ref| / (std_ref /
  √n)`. It is a sensitive test on large outputs; set `z` to `null` (or raise it) to rely
  on PSI alone.
- **z-score** of the change in null rate, for every column. It only counts when the rate
  moved by at least two percentage points.

A column that the profile knows and the output lacks scores as all nulls, so a renamed or
dropped column is caught even if the schema does not mention it.

**Verdict.** A column reaching a `warn` threshold makes the run WARN; reaching a `fail`
threshold makes it FAIL:

- **WARN** logs a DRIFT event (never sampled out), and the output is promoted.
- **FAIL** is handled exactly like a validation failure: nothing is promoted, the block
  becomes DEGRADED, dependents read the fallback or the stale last good snapshot, and
  every row is quarantined with rule `drift`. No row is lost. If the new distribution is
  in fact correct, replaying the block accepts it (`guardian replay`): replay
  re-validates rows but does not re-check drift, so it is the human override.

An output built from a fallback can only WARN. It is meant to differ from a normal one, and
failing it would undo the fallback.

**Where to turn it on.** A step's check also catches skew that comes from the steps before
it, so not every step needs one. Turn it on for the source, the final tables, any step with a
fallback, and **the step the fallback reads**. Without the last one, a skew that starts early
fails the protected step and then reaches the consumer through the fallback anyway.

**What it costs.** Each check reads the last `window` snapshots. At 100k rows the demo's five
checks add about 0.9 s to a run of about 3.3 s. The [benchmarks](#results) do not include
this, because every repeat starts with no history.

Every check is written to `.guardian/drift/<block>/<run_id>.json`. `guardian drift
<block> [--run <run_id>]` shows it for any block. The agent's evidence bundle gains a
`drift` item with each column's PSI and z, the thresholds and the reference runs;
redacted columns show scores only, never values.

### Example

The demo turns drift detection on for five steps: `b1_ingest`, `b5_normalize`, `b6_enrich`,
`b7_customers` and `b8_aggregate`. The `drift` fault skews an output
while keeping every row schema-valid. In half the rows each column takes a value it
already holds elsewhere (a number's maximum, a category's most frequent value), and the
merge key is left alone:

```
$ guardian run demo/pipeline.yaml --run-id r1   # r1..r3: clean, the baseline
$ guardian run demo/pipeline.yaml --run-id r4 --fault b6_enrich:drift
  ... b6_enrich │ ROLLBACK │ DEGRADED │ 443 │ 0 │ 443 │ b5_normalize │ distribution drift: ...
$ guardian drift b6_enrich
                           Drift of b6_enrich on r4 vs r1, r2, r3
┏━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━┳━━━━━━━┳━━━━━━━┳━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━┳━━━━━━━┓
┃ column         ┃ kind        ┃ PSI   ┃ z     ┃ nulls ref -> now ┃ mean ref -> now ┃ level ┃
┡━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━╇━━━━━━━╇━━━━━━━╇━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━╇━━━━━━━┩
│ amount_usd     │ numeric     │ 1.088 │ 59.11 │ 0.0% -> 0.0%     │ 92.42 -> 286.3  │ FAIL  │
│ unit_price_usd │ numeric     │ 1.054 │ 62.98 │ 0.0% -> 0.0%     │ 60.87 -> 237.4  │ FAIL  │
│ quantity       │ numeric     │ 0.975 │ 20.41 │ 0.0% -> 0.0%     │ 2.005 -> 3.016  │ FAIL  │
│ country        │ categorical │ 0.498 │       │ 0.0% -> 0.0%     │                 │ FAIL  │
│ status         │ categorical │ 0.264 │       │ 0.0% -> 0.0%     │                 │ FAIL  │
│ order_size     │ categorical │ 0.204 │       │ 0.0% -> 0.0%     │                 │ WARN  │
│ region         │ categorical │ 0.137 │       │ 0.0% -> 0.0%     │                 │ WARN  │
│ segment        │ categorical │ 0.098 │       │ 0.0% -> 0.0%     │                 │ OK    │
│ customer_id    │ presence    │ 0.008 │       │ 2.3% -> 1.1%     │                 │ OK    │
│ order_date     │ presence    │ 0.000 │       │ 0.0% -> 0.0%     │                 │ OK    │
└────────────────┴─────────────┴───────┴───────┴──────────────────┴─────────────────┴───────┘
FAIL: distribution drift: amount_usd (PSI 1.088 >= 0.25; z 59.11 >= 6.0), unit_price_usd (PSI 1.054
>= 0.25; z 62.98 >= 6.0), quantity (PSI 0.975 >= 0.25; z 20.41 >= 6.0) and 4 more
```

The clean run r3 scores PSI 0.000 on every column. `order_id` (the merge key) is not
tracked, and for `customer_id` (too many distinct values) and `order_date` only the null rate
is.

**How it is tested.** Scenario 11 runs for every DAG role, under both runners
([`tests/scenarios/test_drift.py`](tests/scenarios/test_drift.py)):

- **11a:** with schema validation alone, the drifted output is promoted, with nothing
  quarantined.
- **11b:** with a drift policy, the same fault is a ROLLBACK. Dependents follow the
  fallback/stale rules, the no-silent-loss invariants hold, a FAIL DRIFT event is
  logged, and the evidence bundle carries the drift details.
- **11c:** below the fail threshold, it only WARNs.

Unit tests cover the PSI and z maths, sampling noise on small outputs, null bursts, missing
columns, unseen categories, thresholds, history windows and the policy validation. The
[failure test](#failure-test) covers the whole pipeline.

## Automated diagnosis

Once Guardian has contained a failure, someone still has to find out *why* it happened.
`guardian diagnose <block> [--run <run_id>]` gathers the evidence for any block's run
(by default its latest ROLLBACK) and asks an LLM for a root cause. The answer is
**advisory**. The agent only reads Guardian's stores and writes under
`.guardian/diagnoses/`. It never edits code, merges, or promotes.

### The evidence bundle

`guardian/agent/evidence.py` builds a bundle in which every item has a stable ID (E1, E2,
...). The model must cite these IDs. A bundle contains:

- the run's outcome;
- each failed validation rule with its row count;
- a capped sample of the quarantined rows (20 by default, `--sample-size`);
- the output schema compared with the last good run and with the declared schema;
- the run's drift check (PSI and z per column), if the block has a drift policy;
- per-column stats (nulls, distinct values, min/max/mean or top values) for the run's
  good rows, its bad rows and the last good snapshot;
- whether the block's **code** changed since its last good run. Every block run now
  records a fingerprint of the function that actually ran, and its source is kept in
  `.guardian/code/`, so the bundle can show the diff;
- the git log and diff of the block's source file (resolved from its `fn` path) since
  its last promotion;
- where each input came from on that run, and its quality (from provenance);
- the block's DAG roles, inputs, dependents and fallback edges;
- recent events for the block and its upstreams, taken from the DAG.

The bundle is deterministic: the same stored state gives the same JSON, and later runs
or earlier diagnoses do not change it. It is written to
`.guardian/diagnoses/<block>/<run_id>/evidence.json`, and `--evidence-only` stops there
without calling an LLM. Data is minimized before it can leave the machine:

- samples are capped;
- long text is cut;
- values of every column listed in any block's `redact_columns` are masked everywhere,
  including inside validation messages and events.

Redaction is pipeline-wide because a column keeps its name as data flows downstream.
The demo declares customer emails in `b1_ingest` and `b4_clean`, and they are also
masked in the evidence of `b2_parse` and `b3_standardize`, which carry the same columns
without declaring them.

### The answer, and how it is checked

The model must return JSON with four fields:

- `root_cause`: one of `upstream_data_drift`, `schema_change`, `code_bug` or
  `unknown`;
- `confidence`, from 0 to 1;
- `summary`;
- `claims`, each citing evidence IDs.

With the Anthropic client this shape is enforced as a JSON-schema structured output.
Guardian still validates every answer:

- **An answer that goes against what Guardian measured** gets one second look. Whether
  the block's code changed and whether its output's structure did are facts in the
  bundle, not opinions, so "the data drifted" is questioned when the code changed too.
  The model can change its answer or keep it: a harmless edit can land on the day the
  data goes bad. `first_answer` records what it said before.
- **Invalid JSON or a malformed answer** is retried once. If it fails again, the
  diagnosis is downgraded to `unknown` and the reason is recorded.
- **A claim that cites an ID not in the bundle**, or cites nothing, gets the whole
  answer rejected. The diagnosis becomes `unknown`, and the model's answer is kept
  only as `proposed`, for audit.
- **A refusal or an API error** is recorded as the diagnosis; it is never raised
  into the pipeline.

The result goes to `diagnosis.json` next to the evidence, and a DIAGNOSIS event is
logged. DIAGNOSIS events are never sampled out.

### Configuration

The provider, model and key come from the environment, never from code:

| variable | meaning |
|---|---|
| `GUARDIAN_LLM_PROVIDER` | `anthropic`, `ollama` for a model on your own machine, or `fake` to replay recorded answers |
| `GUARDIAN_LLM_MODEL` | model name passed to the provider |
| `GUARDIAN_LLM_API_KEY_ENV` | name of the variable holding the key (default `ANTHROPIC_API_KEY`); not used by `ollama` |
| `GUARDIAN_LLM_BASE_URL` | where Ollama listens (default `http://127.0.0.1:11434`) |
| `GUARDIAN_LLM_FAKE_RESPONSES` | recordings file for the `fake` provider |
| `GUARDIAN_LLM_MAX_TOKENS`, `GUARDIAN_LLM_THINKING` | optional (defaults `16000`, adaptive thinking `on`) |

The Anthropic client uses the official SDK, an optional extra: `uv sync --extra agent`.
The `--provider`, `--model` and `--fake-responses` flags override the variables.

**Without an API key.** With `ollama`, the evidence stays on the machine Ollama runs on, and
no key or extra is needed. Small models think for a long time, so on a machine without a
graphics card switch that off:

```bash
ollama pull qwen3.5:4b
export GUARDIAN_LLM_PROVIDER=ollama GUARDIAN_LLM_MODEL=qwen3.5:4b
export GUARDIAN_LLM_THINKING=off GUARDIAN_LLM_MAX_TOKENS=4096
guardian diagnose b6_enrich
```

**Automatic diagnosis.** Add `auto_diagnose: true` to a block to diagnose it after every
ROLLBACK. This works in both runners: the hook lives in core and is called from
`complete_block`. A diagnosis that fails, for example because no provider is
configured, is logged as a WARN event and the run carries on exactly as it would
without it. Scenarios 9a–9c check this for every DAG role under both runners.

### Example: a bad deploy of b6_enrich

```
$ guardian run demo/pipeline.yaml --run-id r1
$ guardian run demo/pipeline.yaml --run-id r2 --fault b6_enrich:code_bug
$ guardian diagnose b6_enrich --evidence-only
┏━━━━━┳━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┓
┃ id  ┃ kind              ┃ item                                                                     ┃
┡━━━━━╇━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┩
│ E1  │ run_outcome       │ b6_enrich on run r2: ROLLBACK                                            │
│ E2  │ validation_rule   │ rule order_size:isin(['small', 'medium', 'large']) failed on 222 row(s)  │
│ E3  │ validation_rule   │ rule region:isin(['NA', 'EU']) failed on 222 row(s)                      │
│ E4  │ quarantine_sample │ sample of 20 of 222 quarantined bad row(s)                               │
│ E5  │ schema_diff       │ output schema vs last good run and declared schema                       │
│ E6  │ column_stats      │ column order_id: good rows vs bad rows vs last good snapshot             │
│ ... │                   │                                                                          │
│ E17 │ code_change       │ the block's code on this run vs its last good run                        │
│ E18 │ git_history       │ git history of the block's source since its last promotion               │
│ E19 │ input             │ input b5_normalize: FRESH                                                │
│ E20 │ dag               │ b6_enrich's place in the DAG                                             │
│ E21 │ event             │ QUARANTINE event for b1_ingest on r1                                     │
│ ... │                   │                                                                          │
│ E40 │ event             │ ROLLBACK event for b6_enrich on r2                                       │
└─────┴───────────────────┴──────────────────────────────────────────────────────────────────────────┘
```

Two of those items, as written to `evidence.json` (trimmed):

```json
{"id": "E2", "kind": "validation_rule", "data": {"rule": "order_size:isin(['small', 'medium', 'large'])",
  "rows": 222, "fraction_of_output": 0.5011, "example_reasons": ["column 'region' failed isin(['NA', 'EU'])
  (value='EU '); column 'order_size' failed isin(['small', 'medium', 'large']) (value='large ')", ...]}}
{"id": "E17", "kind": "code_change", "data": {"changed": true, "last_good_run": "r1",
  "last_good": {"function": "guardian.demo.blocks:enrich", "fingerprint": "cbadb335608d8be1", ...},
  "this_run": {"function": "guardian.demo.refactor:rewrite.<locals>.block", ...},
  "diff": ["--- last good (guardian.demo.blocks:enrich)", "+++ this run (...)",
           "-    out[\"region\"] = out[\"country\"].map(REGION_BY_COUNTRY)", ...,
           "+                out.iloc[selected, j] = values.iloc[selected].map(",
           "+                    lambda v: v + \" \" if isinstance(v, str) else v", ...]}}
```

With a provider configured, `guardian diagnose b6_enrich` prints the answer below. This
particular answer is **not** model output. No API key was available where this README
was written, so it is a hand-written recording, replayed with `--provider fake`, that
shows the format. Replace it with a real run once one exists.

```
$ guardian diagnose b6_enrich
Diagnosis of b6_enrich on r2 (advisory, model illustration)
root cause: code_bug   confidence: 0.85   status: accepted
b6_enrich's code changed between r1 and r2; half its rows now carry padded category labels while its
input and output schema are unchanged.
┏━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━┓
┃ # ┃ claim                                                                           ┃ evidence   ┃
┡━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━┩
│ 1 │ 222 of 443 rows fail region and order_size isin checks, with values like 'EU '  │ E1, E2, E3 │
│   │ and 'large '.                                                                   │            │
│ 2 │ The output has the same columns as the last good run.                           │ E5         │
│ 3 │ The function that ran differs from the one that produced r1.                    │ E17        │
│ 4 │ The input was a fresh, healthy b5_normalize snapshot.                           │ E19        │
└───┴─────────────────────────────────────────────────────────────────────────────────┴────────────┘
Evidence: .guardian/diagnoses/b6_enrich/r2/evidence.json
Diagnosis: .guardian/diagnoses/b6_enrich/r2/diagnosis.json
```

### Evaluation

`guardian eval diagnose` builds one labeled case for **every block × fault type**. It
runs the pipeline once cleanly, then, for each case, copies that state, injects the
fault into the block, re-runs it and builds the bundle:

| fault | what it does | label |
|---|---|---|
| `schema_drift` | renames a required column of the block's output | `schema_change` |
| `corrupt_rows` | writes invalid values into half the rows | `upstream_data_drift` |
| `null_burst` | nulls a non-nullable column in half the rows | `upstream_data_drift` |
| `code_bug` | swaps in a buggy rewrite of the block's function (new code, same input) | `code_bug` |

Columns are chosen from each block's clean output and declared schema, never by name.
Event timestamps and git history are left out of eval bundles, so the same case always
produces the same prompt.

#### Running it against a real model

Nothing calls a paid API unless `--real` is given. Without `--real`, the eval runs only
on recorded answers (`--provider fake --fake-responses FILE`), and it refuses to run when
`GUARDIAN_LLM_PROVIDER` names a real provider. Recommended order:

```bash
uv sync --extra agent
export GUARDIAN_LLM_MODEL=<model>               # never hardcoded
export ANTHROPIC_API_KEY=...                    # or name another variable in GUARDIAN_LLM_API_KEY_ENV
export GUARDIAN_LLM_PRICE_INPUT_PER_MTOK=...    # USD per million tokens, for cost figures
export GUARDIAN_LLM_PRICE_OUTPUT_PER_MTOK=...

uv run guardian eval diagnose --dry-run --repeats 3     # cases, tokens and cost; no calls
uv run guardian eval diagnose --real --repeats 3
uv run guardian eval propose --dry-run
uv run guardian eval propose --real
uv run guardian eval propose --new-data --real          # harder: nothing to restore
uv run guardian eval propose --new-data --data-set 1 --real   # only the set to improve on
uv run python bench/update_readme.py                    # fills the table below
```

Without the model or the key, `--real` stops with an error that names the missing
variables.

| option | what it does |
|---|---|
| `--real` | use the real model (the only way to make paid calls; `ollama` needs it too) |
| `--dry-run` | print the number of cases, the estimated input and output tokens (expected, and an upper bound with every possible retry, at `max_tokens`) and the estimated cost, then exit without calling anything. Prices come from `GUARDIAN_LLM_PRICE_*_PER_MTOK` or `--price-input` / `--price-output`; they are never hardcoded. Input tokens are estimated from the exact prompts at 3.5 characters per token; output from `--expected-output-tokens` (default 2000 per call, thinking included) |
| `--max-cases N`, `--roles R`, `--faults F`, `--block B` | narrow the cases. `--max-cases` keeps a sample drawn with `--seed` (default 0), and the seed also drives fault injection, so the same arguments always give the same cases |
| `--repeats K` | run every case K times and report agreement across repeats |
| `--no-cache`, `--cache-dir` | with `--real`, every answer is stored on disk (default `.guardian/llm-cache`, or `$GUARDIAN_LLM_CACHE_DIR`), keyed by model, prompt hash and repeat number. A re-run or an interrupted run resumed later pays only for calls it has not made yet, and `--dry-run` counts only those. `--no-cache` calls the model again (and stores the new answers) |
| `--record FILE` | also save the answers of the calls made, for replay with `--provider fake` |

`guardian eval diagnose` records, for every case and repeat:
- the predicted root cause and the stated confidence;
- whether the citations validated;
- the latency and the tokens.

It reports:
- accuracy overall, by DAG role and by fault type;
- a confusion matrix;
- calibration: accuracy by confidence bucket, over accepted answers, and the expected
  calibration error;
- the rate of answers rejected for bad citations;
- median latency, total tokens and cost (total, and paid in this run);
- with `--repeats`, the agreement across repeats.

`guardian eval propose` runs on `code_bug` cases, or with `--new-data` on data in a form
the pipeline has never seen, and always as a dry run: it never opens a pull request or
touches GitHub. It reports the fix-success rate (see [Fix success](#fix-success)), overall
and by role, with every failure reason.

Each command writes its own section of `bench/agent_eval.json`. The Markdown next to
it, `bench/agent_eval.md`, is rendered from that JSON and includes the model name, date,
git commit, case count and repeats, with a note that every number comes from synthetic
injected faults. Real-mode redaction works the same way as elsewhere: prompts are built
only from evidence bundles, whose redacted columns are masked (see "The evidence
bundle"). A test replays every fault type through the cache, for each block that
carries a redacted column (including blocks that do not declare it), and checks that
no redacted value appears in any cached diagnosis or fix prompt.

In pytest, the eval only ever runs against `FakeClient`, with no network. The tests
check:
- every case really fails, and its bundle carries the signal that separates its label
  (a schema diff, a code change, or neither). A correct diagnosis is possible from the
  evidence alone, and the fault's name never appears in it;
- the metrics, confusion matrix, calibration, agreement and rejection rate match an
  independent tally of scripted answers (right and wrong causes, bad citations, invalid
  JSON);
- the cache, the `--real` gate, dry-run counts and redaction.

**Real-model results.** Filled in by `bench/update_readme.py` from
`bench/agent_eval.json`. It refuses sections produced from recorded answers. "Before" is
the agent before the work on that kind of failure, from `bench/agent_eval_before.json`.

<!-- agent-eval:start -->
Diagnosis: model `qwen3.5:4b` (Ollama, thinking off), 2026-12-25, commit `655937a8d4`, 32 cases x 1 repeat(s). Fixes: model `qwen3.5:4b` (Ollama, thinking off), 2026-12-25, commit `655937a8d4`, 8 code_bug cases x 1 repeat(s), dry run. New data: model `qwen3.5:4b` (Ollama, thinking off), 2026-12-25, commit `655937a8d4`, 20 cases x 1 repeat(s), dry run. All numbers come from synthetic faults injected into the demo pipeline's generated data (one fault type per case, labeled by construction), not from real incidents.

| Measurement | Result |
|---|---|
| Diagnosis accuracy | **100.0% (32/32)**, before: 30/32 |
| The same cases by a rule on two measured facts, no model | 100.0% (32/32) |
| Accuracy on code_bug faults | 100.0% (8/8) |
| Accuracy on corrupt_rows faults | 100.0% (8/8) |
| Accuracy on null_burst faults | 100.0% (8/8) |
| Accuracy on schema_drift faults | 100.0% (8/8) |
| Answers rejected for citing nonexistent evidence | 0.0% (0/32) |
| Expected calibration error | 0.034 |
| Diagnosis: median latency per case | 302.3332 s |
| Diagnosis: tokens and cost | 358,196 in / 9,429 out, no API cost |
| Fix success (passes shadow promotion) | **100.0% (8/8)**, before: 6/8 |
| Fixes that give exactly the original code's output | 100.0% (8/8), before: 5/8 |
| Fixes: tokens and cost | 221,304 in / 4,598 out, no API cost |
| New formats fixed, with the exact output: set 2, kept for scoring | **87.5% (7/8)**, before: 0/8 |
| New formats fixed, with the exact output: set 1, which the agent was improved on | 100.0% (8/8), before: 1/8 |
| Lost data left alone | 100.0% (4/4), before: 4/4 |
| New data: failure reasons | a note instead of a fix: 1 |
| New data: tokens and cost | 686,403 in / 23,958 out, no API cost |
<!-- agent-eval:end -->

How to read these numbers:

- **Diagnosis is an easy test here.** Each synthetic fault leaves its own trace in two
  measured facts: did the code change, and did the output's structure? A rule on those two,
  with no model, is scored on the same cases in the table. What the model adds is the
  explanation and its evidence, not a better guess.
- **The code_bug fixes can mostly be copied.** The last good code is in the evidence, so
  restoring it is often the right fix, and undoing the change by hand would do as well.
- **New data is the harder test,** because there is no earlier code to copy.
- **Set 2 is the score to quote.** The agent was improved on the other cases: its failures
  there led to the second look, the second try and the measured differences. The model first
  answered set 2 when the agent was final. It answered each case once, and how the agent
  works was not changed afterwards. Set 2 had one earlier use: when the code that measures
  the differences was written, its output was checked on both sets.
- **The one miss in set 2** is dates such as `25.02.2024 01.25.08`. A fix read them but broke
  the older date formats, so it was refused. The model then blamed the source, which was
  wrong. Nothing was promoted.
- **Three of the seven fixes in set 2 are lists of words:** quantities in words, names of
  currencies and countries in German. They cover the words in the data. Any other word stays
  in quarantine.
- The sets are small, they were written along with the agent, and every case ran once.

## Self-healing loop

Diagnosis says *why* a block failed. `guardian propose <block> [--run <run_id>]
[--open-pr]` goes one step further: it proposes a fix, verifies it, and at most opens a
draft pull request. Humans decide everything after that. The full loop, for any block:

```mermaid
sequenceDiagram
    autonumber
    participant P as Pipeline run
    participant G as Guardian core
    participant A as Agent (advisory)
    participant W as Git worktree
    participant H as Human reviewer
    P->>G: block output
    G->>G: detect: validation fails (or crash) → ROLLBACK
    G->>P: contain: quarantine rows, dependents read fallback / last-good
    A->>G: diagnose: read-only evidence bundle → root cause + cited claims
    A->>W: propose: new branch guardian/fix/…, append fix as a NEW version
    W->>W: block's unit tests + shadow run on the failing run's inputs
    A-->>H: dry run: patch + PR body in .guardian/proposals/ (or a draft PR)
    H->>G: merge PR, then shadow: guardian shadow start BLOCK fixN
    P->>G: next runs: candidate runs in shadow on live inputs
    H->>G: approve: guardian shadow promote BLOCK --approve
    G->>G: promote: fixN becomes active
    G->>G: replay: quarantined rows re-run through fixN
    P->>G: next run: FRESH output downstream
```

### What `propose` does

The LLM (through the same `LLMClient` as diagnosis) answers with a fix plan that must
fit the diagnosed root cause:

| root cause | allowed fix |
|---|---|
| `code_bug` | `new_version`: a new function, added to the block's `versions` as `fix1`, `fix2`, … |
| `schema_change` | `new_version`, `schema_update` (a new schema object the block points to) or `adapter_update` (a new adapter on a fallback edge standing in for the block) |
| `upstream_data_drift` | `new_version`, `schema_update`, or `upstream_note`: a note for the upstream owner, no code |
| `unknown` | nothing: no fix is proposed |

When the code is not what broke, a `new_version` is for data that is valid but arrives in
a form the code cannot read yet, such as a new date format. It must leave every row the
live version already handled exactly as it was. For these, the request ends with what
Guardian measured (`guardian/agent/forms.py`): the values only the failing rows have, next to
what the working rows have in the same column, and any missing column with a new one that
looks like it. This compares and counts. It never guesses what a value means. It also says
which of the failing values the last good run had rejected already, and gives the model a
function to complete. That function only turns one text value into another: the code around
it applies it to the columns in question, skips missing values, and leaves the rest to the
live version. The small model in the test below managed that more often than code for a
whole column.

A value that was invalid yesterday is not a new format today. So a `new_version` for new data
also runs on the last good run's inputs, and is refused if it accepts rows that were rejected
then: turning `N/A` into `0` passes every rule of a schema, and is made up. This is strict on
purpose. If a new format had already started to trickle in before the failure, its first rows
count as invalid too, and a person has to write that fix. The check does not cover a block
that reads the source itself, because only today's data can be loaded again, or one that
merges rows.

The plan is checked like a diagnosis:

- Invalid JSON, a disallowed action, a citation of a nonexistent evidence ID, or code that
  doesn't parse or rebinds an existing name is retried once, then rejected.
- A function that reuses a name of the module is renamed first where that has one safe
  reading (`guardian/agent/names.py`), such as a second `parse` that wraps the live one. A
  forgotten `import re` is added for the same reason.

New code is only ever **appended** under a new name. The patch can't edit an existing
definition, and a new version never replaces the live one, so a fix still has to earn
promotion through shadow runs.

Then, in a temporary `git worktree` on a new `guardian/fix/<block>/<run>-<version>`
branch:

1. **Apply.** The definition is appended to the right module, and the spec is edited
   with comments kept. Every other block is verified to be unchanged.
2. **Unit tests.** The block's unit tests run against the worktree's code. Each block
   declares them in the spec (`tests:`). The demo points every block at
   `tests/demo/test_block_contracts.py`, which checks every version and fallback
   adapter on clean data, so a new version is covered automatically. A block without
   tests can't get a fix.
3. **Shadow run.** The candidate runs on the failing run's inputs: the snapshots the
   block actually read, or its reloaded source data. It must pass validation under
   the block's shadow policy. A schema fix re-validates the failing output; an adapter
   fix is validated against the block's schema.
4. **Record.** Only if both pass is the proposal `ready`, and `--open-pr` pushes the
   branch and opens a **draft** PR. The token comes from `GITHUB_TOKEN`, or the
   variable named by `GUARDIAN_GITHUB_TOKEN_ENV`; the repository comes from the
   `origin` remote or `GUARDIAN_GITHUB_REPO`. Otherwise the attempt is recorded as
   `failed` with its reasons. The default is `--dry-run`: GitHub is never touched.
5. **Try again.** A fix that fails goes back to the model with its code and the reasons,
   and the model can answer with another one. The reasons say which rows the fix broke that
   used to work, what it turned their values into, and which values it still cannot read. At most three fixes in all, and the same
   fix twice ends it. Error messages can quote data, so redacted columns are masked in
   them too, also when a printed table cut them short. The unit tests can quote rows of
   their own, so with redacted columns only the type of each of their errors is sent.

Everything lands in `.guardian/proposals/<block>/<run_id>/`: `proposal.json`,
`patch.diff`, `pr_body.md` (or `note.md`) and a copy of the patched file. Every attempt
is also appended to `.guardian/proposals/<block>/attempts.jsonl`, and a PROPOSAL event
is logged. The PR body holds:

- the diagnosis;
- the cited evidence, by ID;
- the fix's rationale and its own evidence;
- the checks and the shadow comparison table;
- the commands the reviewer runs after merging;
- the patch.

### Example: fixing the bad deploy of b6_enrich

Same failure as in [Automated diagnosis](#automated-diagnosis). Both LLM answers here
(the diagnosis and the fix plan) are recorded fakes; everything else is real output,
including the tests, the shadow run and the patch.

```
$ guardian propose b6_enrich
Proposal for b6_enrich on r2 (root cause code_bug): ready
action: new_version   The failures start with the code change in E17 while the schema (E5) and
inputs are unchanged; restore the last good enrich logic as a new version.
new version: fix1 -> demo.blocks:enrich_fixed
unit tests: passed (pytest -q -p no:cacheprovider
tests/demo/test_block_contracts.py::test_block_contract[b6_enrich])
                               Shadow run on the failing run's inputs
┏━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┓
┃ metric                 ┃ live `v1` on r2                    ┃ candidate `fix1` (same inputs)     ┃
┡━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┩
│ outcome                │ ROLLBACK (bad-row fraction 0.5011  │ PASS                               │
│                        │ exceeds threshold 0.1)             │                                    │
│ rows out               │ 443                                │ 443                                │
│ bad rows               │ 222                                │ 0                                  │
│ pass rate              │ 49.9%                              │ 100.0%                             │
│ min pass rate (policy) │                                    │ 90.00%                             │
│ vs last good (r1)      │                                    │ 0 added, 0 removed, 0 changed      │
│                        │                                    │ (0.0%)                             │
└────────────────────────┴────────────────────────────────────┴────────────────────────────────────┘
`b6_enrich` is DEGRADED, so its shadow runs are in absolute mode: promotion needs an explicit
approval (`guardian shadow promote --approve`).
Proposal: .guardian/proposals/b6_enrich/r2
Dry run: GitHub was not touched. Re-run with --open-pr to open a draft PR.
```

The patch appends the new function and one line to the spec:

```diff
+def enrich_fixed(*args, **kwargs):
+    return enrich(*args, **kwargs)
...
       v_bad: demo.blocks:enrich_bad
+      fix1: demo.blocks:enrich_fixed
     active: v1
```

Here the "fix" restores the committed implementation, because the fault was injected
at run time: exactly what reverting a bad deploy looks like. Scenario 10 runs this loop
for every DAG role: detect, contain, diagnose, propose (dry run), then, as the human
reviewer, shadow the proposed version while the bug is still live, check that
promotion is refused without approval and succeeds with it, and check that the next
run is FRESH downstream.

### Fix success

`guardian eval propose` (formerly `eval fix`, which still works) injects a `code_bug`
into every block and runs the whole loop for each case:
1. diagnose;
2. propose, always as a dry run;
3. shadow and promote with approval. This is the reviewer's part, which only the eval
   harness plays, on a scratch copy of the case for every repeat.

It reports the fraction of proposals whose new version passes shadow promotion,
overall and by DAG role, and how many of those then give exactly the output of the
original code: passing validation does not prove that the values are right. It also groups
failures by reason: misdiagnosed, diagnosis not trusted, no usable plan, unit tests failed,
shadow check failed, promotion refused, or no answer from the model. An outage never counts
as a good decision, and the command says when a result is incomplete.

These cases can be fixed by copying: the last good code is in the evidence. The harder set,
`guardian eval propose --new-data`, has nothing to copy. No code changes; the source starts
sending half its rows (or, for a renamed column, all of them) in a form the pipeline has
never seen, defined in `guardian/demo/new_data.py`:

- sixteen new formats, such as dates in milliseconds, `62.73 USD`, or `DEU` for Germany. A
  fix counts only if it is promoted **and** the block then gives exactly the output it gave
  for the same orders in the old form;
- four cases of lost data (such as `N/A`), where no code can bring the values back. There
  the agent does well by not having a fix ready.

They come in two sets of ten. The agent was improved after reading its failures on set 1, so
its score there is flattering. Set 2 is kept for scoring: it was written before any model had
run on it, and the reports never add the two up.

Both run against a real model only with `--real`, and never touch GitHub. Options, cost
control and the report file are described under "Running it against a real model" above. In
pytest they run against FakeClient only. The tests script broken fixes, a misdiagnosis and a
fix that guesses a value wrong, check the metric against an independent tally, and prove
with fixes written by hand that all sixteen new formats can be repaired exactly.

### What the agent is NOT allowed to do

Each limit below is enforced in code (`guardian/agent/safety.py`) and tested
(`tests/agent/test_safety.py`, `tests/unit/test_layering.py`):

- **Never promote, shadow, roll back, replay or change a block's status.** The agent
  only sees Guardian through `agent_view`, which raises on every state-changing method
  and on writes to the version, shadow, status, snapshot and quarantine stores.
  A static test also checks that no agent module calls them; the eval harness is the
  one documented exception.
- **Never merge.** Its GitHub client can create a draft pull request and nothing else.
  Every other API call, merge included, is refused before it is sent.
- **Never push to the default branch.** Its git wrapper only allows a list of
  subcommands, with no merge, rebase, pull, reset, checkout or cherry-pick. Commits are
  allowed only on its own `guardian/fix/*` branches. Pushes are allowed only for such a
  branch, to the same name, never forced, never to `main`, `master` or the remote's
  default branch.
- **Never edit existing code in place.** New definitions are appended under new names,
  and a patch that would remove or rebind anything is rejected. A code fix is a new
  version, so it has to pass shadow promotion like any other.
- **Never open a PR for an unverified fix.** Unit tests and the shadow run must both
  pass, and the default is a dry run.
- **Never act on an unknown diagnosis, or cite evidence that isn't there.**
- **Never see redacted data.** Everything it is sent comes from the minimized
  evidence bundle.

## Observability

Guardian can export what it does to standard tools. OpenLineage run events go to
lineage catalogs such as Marquez, and OpenTelemetry spans go to any tracing backend.
Both are **off by default**, are configured through environment variables, and work
in both modes: the CLI and the Dagster definitions install them.

```bash
uv sync --extra observability     # OpenTelemetry SDK + OTLP exporter (OpenLineage needs nothing)
```

| variable | effect |
|---|---|
| `GUARDIAN_OPENLINEAGE_URL` | POST run events to `<url>/api/v1/lineage` (Marquez) |
| `GUARDIAN_OPENLINEAGE_FILE` | or append them to a JSON-lines file |
| `GUARDIAN_OPENLINEAGE_CONSOLE=1` | or print them |
| `GUARDIAN_OPENLINEAGE_NAMESPACE` | job and dataset namespace (default `guardian`) |
| `GUARDIAN_OPENLINEAGE_API_KEY` | optional bearer token |
| `GUARDIAN_OTEL=otlp` / `console` | export spans over OTLP/HTTP, or print them |
| `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_SERVICE_NAME` | standard OpenTelemetry settings |

**How it hooks in.** Core only offers a generic hook: every event goes to registered
listeners before sampling. Sampling limits what Guardian *stores*, not what exporters
see. An exporter that raises is counted (`listener_errors`) and never fails a run.
Every block outcome, under either runner, also emits a `BLOCK_OUTCOME` event with the
decision, status, quality, row counts and input provenance. The exporters live in
`guardian/observability/`, which core never imports.

**OpenLineage.** Each block run is a run of job `<pipeline>.<block>`, a child (via the
`parent` facet) of the pipeline run's job `<pipeline>`. It emits START when Guardian
first reports on the block, then:

| Guardian outcome | OpenLineage event |
|---|---|
| PASS | COMPLETE |
| ROLLBACK, BLOCKED | FAIL (with `errorMessage`) |
| SKIPPED (block OUT) | ABORT |

Inputs are the snapshots **actually read**, with a `version` facet giving the run read.
A custom `guardian_input` facet says which upstream the input stands in for, how it was
read (FRESH / STALE / FALLBACK), through which adapter, and the upstream's status. A
promoted output carries `outputStatistics.rowCount` and `guardian_quality`, and the run
carries a `guardian_decision` facet. When b6 crashes, b8 reads b5 through the fallback
adapter:

```json
{
  "eventType": "COMPLETE",
  "job": "demo.b8_aggregate",
  "inputs": [{
    "name": "demo.b5_normalize",
    "facets": {
      "version": {"datasetVersion": "r2"},
      "guardian_input": {"upstream": "b6_enrich", "read": "FALLBACK", "fallback": true,
                         "stale": false, "source": "b5_normalize@r2",
                         "adapter": "demo.blocks:b5_to_b6_shape",
                         "upstream_status": "DEGRADED", "quality": "FALLBACK"}
    }
  }]
}
```

**OpenTelemetry.** One span per block run, `guardian.block <block>`, from Guardian's
first report on the block to its outcome. Attributes:

- `guardian.decision`, `guardian.status`, `guardian.quality`, `guardian.version`,
  `guardian.reason`;
- `guardian.rows.out`, `.promoted`, `.quarantined`;
- `guardian.inputs` (`upstream <- block@run (READ)`), `guardian.inputs.stale` and
  `.fallback` counts.

ROLLBACK and BLOCKED spans have status ERROR. Under the standalone runner, block spans
are children of a `guardian.run <pipeline>` span.

### Local viewing stack

[`observability/docker-compose.yml`](observability/docker-compose.yml) runs:

| service | image (pinned) | ports |
|---|---|---|
| Marquez API, and its UI | `marquezproject/marquez:0.51.1`, `marquezproject/marquez-web:0.51.1` | API :5000 (admin :5001), UI :3000 |
| Postgres for Marquez | `postgres:14.24` | internal |
| Tempo | `grafana/tempo:3.0.3` | OTLP/HTTP :4318, API :3200 |
| Grafana, Tempo preconfigured | `grafana/grafana:13.2.2` | :3001 |

Each tag is the latest release on Docker Hub as of 2026-09-27, except Postgres, which
stays on the 14 line that Marquez's own setup uses. Override a tag with
`POSTGRES_VERSION`, `MARQUEZ_VERSION`, `TEMPO_VERSION` or `GRAFANA_VERSION`.

One command brings it up, runs the demo against it (r1 clean, then r2 with the
fallback-protected block crashing), and prints the pages to open:

```bash
uv sync --extra observability
uv run python scripts/observability_demo.py          # leaves the stack running
uv run python scripts/observability_demo.py --down   # stop it and delete its data
```

It prints three links: the Marquez lineage graph of the fallback consumer
(`demo.b8_aggregate`), the Marquez overview of the demo's namespace, and a Grafana
Explore link that opens the r2 trace in Tempo.

To point your own runs at the stack:

```bash
export GUARDIAN_OPENLINEAGE_URL=http://localhost:5000
export GUARDIAN_OTEL=otlp OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318
```

> **Screenshot placeholder: Marquez lineage graph.** `demo.b8_aggregate` on r2 reading
> `demo.b5_normalize` through the fallback. Capture it with the script's first link.
>
> **Screenshot placeholder: Grafana / Tempo trace of run r2.** One `guardian.run demo`
> span with eight `guardian.block` children, `b6_enrich` in ERROR. Capture it with the
> script's third link.

**End-to-end test.** [`tests/docker/test_observability_stack.py`](tests/docker/test_observability_stack.py)
(`uv run pytest -m docker`) runs against the real stack. It brings the stack up under
its own compose project and waits for every service to be healthy, with a timeout. It
then runs the same demo and checks that:

- Marquez has the pipeline job and every block job;
- the fallback consumer's r2 run read the fallback source, and its stored OpenLineage
  event carries the FALLBACK input facet;
- Tempo returns the r2 trace with exactly one span per block and ERROR on the crashed
  block only.

The stack is always torn down, volumes included, even when a check fails. The nightly
workflow runs it on Ubuntu (`docker-stack` job) and keeps the services' logs as an
artifact.

**How it is tested.** The tests use in-memory exporters (`tests/observability/`):
- a memory transport and the OTel SDK's `InMemorySpanExporter`, run under both the
  standalone runner and the Dagster adapter;
- well-formed START/COMPLETE pairs with parent facets for every block;
- FALLBACK and STALE input facets picked by DAG role;
- FAIL, ABORT and BLOCKED mappings, and span attributes and parents;
- off-by-default configuration, the file transport through the CLI, and a failing
  exporter that doesn't fail the run.

## Design decisions

### Why the core is orchestrator-agnostic

The value of Guardian is in its repair semantics: when to promote, what to quarantine,
which snapshot a consumer reads. Those semantics should not depend on who schedules the
blocks. `guardian.core` is plain Python over pandas, Pandera, Parquet and DuckDB. It
never imports dagster, and a layering test (`tests/unit/test_layering.py`) enforces
that. Each adapter only maps its orchestrator's hooks onto the `Guardian` facade:

- The standalone executor calls `resolve_input`, `compute` and `handle_result` in
  topological order.
- The Dagster IO manager calls the same methods from `load_input` and `handle_output`.

This means a third orchestrator (Airflow, Prefect) needs a thin adapter, not a
reimplementation. It also makes the contract testable once for all modes: the scenario
suite is parametrized over a runner fixture, and every scenario, including the
no-silent-loss check, runs unchanged against both runners. When the Dagster adapter
needed crash handling, that logic went into core (`Guardian.compute` returns a
`BlockCrash` value), and the standalone runner now uses it too.

### Why rerouting happens at the data level in Dagster

Dagster's graph is static: the edge b6 → b8 exists whether b6 is healthy or not, and a
failed step makes Dagster skip everything downstream. Rerouting by rewriting the graph
(conditional branches, dynamic outputs, alternate jobs) would mean a different Dagster
job per failure combination. The degraded path would also look different from the
healthy one in the UI and in lineage.

Instead, Guardian leaves the asset graph as declared and reroutes where the data is read.
`GuardianIOManager.load_input` asks core which snapshot b8 should actually read: b6's
last-good, b5's snapshot through the adapter, or a stale copy. A failing block does not
fail its step. `Guardian.compute` catches the crash, the IO manager records the
rollback, and the step completes so that downstream assets still run. Fallback sources are
declared as extra `deps`, so they are always materialized before the consumer that might
need them.

The cost is that Dagster records a successful materialization for a block that Guardian
rolled back or skipped. The truth is carried by the `guardian_validation` asset check
(failed, severity ERROR, with outcome, reason, row counts and threshold) and by
`guardian_action` output metadata. This is a deliberate trade: the pipeline keeps flowing,
and the UI still shows exactly which block is degraded and why.

### The no-silent-loss invariant (exactly once)

> Every row handed to `on_output` ends up in exactly one place: the promoted snapshot for
> that run, or quarantine. After a replay, a `REPLAYED` row is held by the replay
> snapshot its record points at. So at any moment each input row is held exactly once,
> across promoted snapshots plus un-replayed quarantine.

Guardian can only be trusted to act automatically if it never makes data disappear. Two
design choices follow from the invariant:

- **Rejected batches quarantine every row.** On a rollback, the rows that were still
  valid are also quarantined (rule `rollback`). Otherwise they would be in neither place.
  Replay brings them back.
- **Quarantine is append-only.** Replay changes a record's status from `QUARANTINED` to
  `REPLAYED` and never deletes it, so every recovery can be audited.
- **Replay merges by key or not at all.** Appending recovered rows to a snapshot that
  may already hold an earlier version of the same row would satisfy "no loss" but break
  "exactly once". Upserting by `merge_key` satisfies both, and it also makes replay
  idempotent.

The invariant is tested at three levels:

- **Property tests** (`tests/unit/test_invariant.py`, hypothesis) generate random frames
  with random bad rows, NaNs, text that can't be converted, repeated index labels and
  missing columns, across thresholds.
  - The first test checks that the promoted plus quarantined row ids exactly equal the
    input ids.
  - The second then fixes the block and replays twice, with and without a `merge_key`,
    and with and without an earlier run to merge into. After every step, each input id
    of each run must be held exactly once. The second replay must not write anything.
- **Per-block check in every scenario:** for each block, rows handed over = promoted +
  quarantined. This is read back from the stored events, snapshots and quarantine, so it
  does not trust the runner's own report. A second check, by `merge_key`, confirms that
  no row is held twice, including rows that were replayed.
- **Chain checks in every scenario:** for row-wise blocks, the rows a block received
  equal the rows of the snapshot it read. End to end, every ingested row is either in
  the final snapshot or quarantined somewhere upstream.

### Testing by DAG role

Guardian's code never names a block: every behaviour comes from the spec. The tests follow
the same rule. `tests/helpers/roles.py` classifies every block of a spec by its role in
the DAG:

| Role | Meaning | Demo block used |
|---|---|---|
| `source` | no inputs | b1_ingest |
| `leaf` | no dependents | b7_customers (b8 also qualifies) |
| `fallback_protected` | a dependent has a fallback edge replacing it | b6_enrich |
| `unprotected` | has dependents, none with a fallback edge replacing it | b2_parse (b1–b5 qualify) |
| `fallback_source` | is the source of some fallback edge | b5_normalize |
| `multi_dependent` | two or more dependents | b5_normalize |

`representative(spec, role)` picks the block with the fewest other roles. The minor
corruption, heavy failure (corruption and schema drift), crash, taken-OUT and replay
scenarios each run once per role, under both runners. Expectations are derived from the
spec, not written per block:

- **All roles:** every other block passes on this run's data.
- **Dependents:** a dependent with a healthy fallback edge reads through the adapter;
  any other dependent reads `STALE` data.
- **Leaf:** nothing reroutes.
- **Replay:** faults corrupt only the columns a block derives itself. Replay recovers
  every row the fixed block can re-derive, recovers the rolled-back batch's collateral
  rows for every role, and leaves the rest quarantined.

The multi-failure rules (the fallback source is unhealthy too; no last-good anywhere)
have their own scenarios. The demo spec contains every role;
`tests/unit/test_roles.py` checks that.

## Results

The table below is filled in by `bench/update_readme.py` from `bench/results.json`, the
raw output of `bench/run_bench.py`; nothing between the markers is typed by hand. Full
details (IQRs, every sample, machine specs, the blocks used and the methodology) are in
[`bench/results.md`](bench/results.md).

<!-- bench-results:start -->
Measured 2026-12-24 at commit `63d9b59420` on Intel(R) Xeon(R) Processor @ 2.10GHz (4 cores / 4 threads, 15.7 GiB RAM), Linux-6.18.44-fc-v5705-x86_64-with-glibc2.39, CPython 3.13.18. Median of 5 repeats after 1 warm-up, fresh storage root per repeat; IQR = interquartile range.

| Measurement | 10k rows | 100k rows | 1M rows |
|---|---:|---:|---:|
| Bare run, no Guardian (a) | 0.34 s (IQR 0.10) | 2.91 s (IQR 0.49) | 27.9 s (IQR 3.81) |
| Guardian core only (b): added over (a) | **+82.8%** (0.61 s) | **+19.1%** (3.47 s) | **+13.3%** (31.6 s) |
| + provenance (c): added over (a) | **+102.8%** (0.68 s) | **+25.2%** (3.65 s) | **+33.2%** (37.2 s) |
| + observability exporters (d): added over (a) | **+115.3%** (0.72 s) | **+25.4%** (3.65 s) | **+23.9%** (34.6 s) |
| Throughput, clean run | 8,680 rows/s (IQR 991) | 23,159 rows/s (IQR 1,405) | 26,659 rows/s (IQR 585) |
| Throughput, fallback-protected block crashed | 9,361 rows/s (IQR 1,071), **108%** of clean | 23,509 rows/s (IQR 920), **102%** of clean | 27,532 rows/s (IQR 1,913), **103%** of clean |
| Throughput, unprotected block crashed | 10,845 rows/s (IQR 691), **125%** of clean | 24,497 rows/s (IQR 2,816), **106%** of clean | 30,927 rows/s (IQR 298), **116%** of clean |
| Recovery, 1% of rows quarantined | **1.26 s (IQR 0.08)** (100 rows) | **1.25 s (IQR 0.14)** (1,000 rows) | **1.74 s (IQR 0.05)** (10,000 rows) |
| Recovery, 10% of rows quarantined | **1.33 s (IQR 0.20)** (1,000 rows) | **1.24 s (IQR 0.09)** (10,000 rows) | **2.37 s (IQR 0.05)** (100,000 rows) |
| Recovery, 50% of rows quarantined | **1.26 s (IQR 0.24)** (5,000 rows) | **1.54 s (IQR 0.17)** (50,000 rows) | **5.55 s (IQR 0.13)** (500,000 rows) |
| Recovery floor: CLI start-up (`guardian status`) | 1.49 s (IQR 0.11) | 1.27 s (IQR 0.12) | 1.36 s (IQR 0.11) |
| Shadow cost: one block in shadow vs. none | **+6.7%** (+0.07 s) | **+9.8%** (+0.39 s) | **+11.1%** (+5.24 s) |
<!-- bench-results:end -->

**What the rows measure** (every block is chosen by DAG role, never by name):
- **Overhead** of one pipeline run on clean data over (a), the bare block functions
  in topological order. (b) is Guardian's core (validation, Parquet snapshots,
  quarantine, events sampled at 0.1) with provenance switched off. (c) adds provenance.
  (d) adds both exporters: OpenLineage to a file and OpenTelemetry to an in-memory
  exporter.
- **Throughput** in generated rows per second of pipeline wall time, on the demo's messy
  data. It compares a clean run with a run where the fallback-protected block crashes
  (its consumer reads the fallback source through the adapter) and a run where an
  unprotected block crashes (its dependents read its stale last-good snapshot).
- **Recovery** is the wall time of `guardian shadow promote <block> --approve`, run as its
  own process, until the block is HEALTHY on the candidate version with its quarantine
  replayed. It is measured with 1%, 10% and 50% of the block's rows quarantined. The
  floor row is the time `guardian status` takes on the same storage (process start and
  imports), which every CLI command pays.
- **Shadow cost** is one run with a block's candidate version in shadow vs. the same run
  with no shadow.

**How to read them:** the machine is a shared cloud VM and its speed changes from minute to
minute. At 1M rows the five repeats of the bare run, which has no Guardian in it, took
between 26.6 and 46.2 s. (b), (c) and (d) differ by less than that, so take them as one
figure at that size, roughly 13 to 33% here, and don't read an order into them. Recovery
repeats much better: the slowest repeat was at most 18% above the fastest. An outage run
can come out faster than the clean one because it does less work (the crashed block writes
nothing), so a figure above 100% doesn't mean that an outage helps.

`uv run python bench/run_bench.py --quick` (10k rows, 2 repeats, about 2 minutes) is a
sanity check. It writes `bench/results-quick.*`, which is not committed, and
`update_readme.py` refuses to use it. Other options: `--scales 10000 100000`,
`--repeats N`, `--only overhead throughput recovery shadow`.

## Development

```bash
uv sync --extra dagster --extra agent --extra observability   # everything the tests use
uv run ruff check . && uv run ruff format --check .           # lint and format
```

Tests are split by markers (declared in `pyproject.toml`):

| marker | what | in the default run? |
|---|---|---|
| `slow` | Dagster runner scenarios, every role and block beyond the representative one, full property-test example counts, the eval matrix, the benchmark smoke run | no |
| `dagster` | needs the `dagster` extra (every Dagster runner test is also `slow`) | no |
| `llm` | calls a real LLM API (network, API key, and `GUARDIAN_LLM_LIVE=1`) | no |
| `docker` | needs Docker (the local observability stack) | no |

| command | runs |
|---|---|
| `uv run pytest` | the default suite: `-m "not slow and not llm and not docker"` |
| `uv run pytest -n auto` | the same, in parallel (pytest-xdist) |
| `uv run pytest -m "not llm and not docker" -n auto` | the **full suite**: both runners, every DAG role and block, full property tests, eval matrix |
| `uv run pytest -m slow` | only the slow tests |
| `uv run pytest -m dagster` | only the Dagster tests |
| `GUARDIAN_LLM_LIVE=1 GUARDIAN_LLM_PROVIDER=anthropic GUARDIAN_LLM_MODEL=... ANTHROPIC_API_KEY=... uv run pytest -m llm` | the real-model contract test |
| `uv run pytest -m docker` | the observability stack end to end (`tests/docker/`; skips without a Docker daemon) |

A later `-m` replaces the default one.

**CI** ([`.github/workflows`](.github/workflows)):
- `ci.yml` runs on every push and pull request. It lints (`ruff check`,
  `ruff format --check`), then runs the default suite with `-n auto` on Ubuntu and
  Windows × Python 3.11 and 3.12, uploading a JUnit report per job.
- `nightly.yml` runs the full suite (`-m "not llm and not docker"`) on Ubuntu and
  Windows every night, and on demand, plus the `docker` tests on Ubuntu. When it fails,
  it lists the failing tests in the job summary.

`llm` tests never run in CI and no API key is used. The scheduled nightly run fires
only on the repository's default branch.

**Coverage in the default run.** Role- and block-parametrized tests keep one
representative there: the `fallback_protected` role, or its block. The other roles and
blocks run in the full suite. `tests/scenarios/test_smoke.py` runs a contain → replay
→ recover scenario for **every** DAG role, standalone, so the default run still
exercises every role. The Hypothesis property tests run with fewer examples by default
and with the full count in the full suite. Every test has its own storage root
(`tmp_path`), so `-n auto` is safe.

Timings on a 4-CPU container:

| suite | serial | `-n auto` |
|---|---|---|
| default (459 tests) | 4 min 48 s | 1 min 44 s |
| full (798 tests) | 30 min 17 s | 10 min 51 s |
| before this split (788 tests, all serial) | 41 min 04 s | n/a |

In the full suite, Dagster's in-process execution dominates: about 1.9 s per pipeline
run, against 0.5 s standalone. Details are in
[bench/test_timings_before.md](bench/test_timings_before.md) and
[bench/test_timings_after.md](bench/test_timings_after.md).

## Project layout

```
guardian/
  core/        models, validation, snapshots, quarantine, events, planner, versions,
               code (fingerprints), dag (roles), drift (profiles, PSI/z-score),
               shadow, provenance, guardian facade
  runner/      spec_loader, executor, cli
  adapters/dagster/  io_manager, checks, replay, definitions
  agent/       evidence bundles, LLM diagnosis (Anthropic + fake clients), fix
               proposals (propose), safety guards, eval, metering (LLM cache, tokens, cost)
  observability/  OpenLineage run events and OpenTelemetry spans (optional, via env)
  demo/        data_gen, schemas, blocks, faults, refactor (code_bug), pipeline.yaml
observability/  docker-compose with Marquez, Tempo and Grafana for local viewing
bench/
  run_bench.py  overhead / throughput / recovery / shadow benchmarks -> results.json, results.md
  run_failures.py  failure test: every step broken in every way -> failures.json, failures.md
  update_readme.py  README tables <- failures.json, results.json, agent_eval.json
  agent_eval.json / agent_eval.md  written by `guardian eval diagnose|propose --real` (manual)
  agent_eval_before.json  the same scores from before the agent was improved
  test_timings_before.md / test_timings_after.md  test suite profiling (Phase 13)
tests/
  helpers/     blocks_by_role (DAG roles) and block profiles, shared by the tests
  unit/        per-module core tests, invariant property test, layering test, role helper
  runner/      spec loader, executor, CLI
  demo/        demo blocks and fault injection
  adapters/    Dagster adapter wiring
  agent/       evidence, diagnosis validation and clients, eval (FakeClient only)
  observability/  OpenLineage and OpenTelemetry exporters (in-memory exporters)
  scenarios/   fault-injection suite, parametrized over DAG roles and both runners
  bench/       the benchmark and failure-test scripts (their full runs are slow)
```
