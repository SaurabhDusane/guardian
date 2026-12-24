"""The diagnosis eval: labeled cases for every block x fault type, scored against a
FakeClient with recorded (scripted) answers. No network."""

from __future__ import annotations

import json
from collections import Counter

import pytest
from typer.testing import CliRunner

from guardian.agent.diagnose import BAD_CITATION, INVALID_RESPONSE, ROOT_CAUSES, FakeClient
from guardian.agent.eval import EXPECTED, FAULT_TYPES, generate_cases, run_eval, run_fix_eval
from guardian.runner.cli import app

from ..helpers.project_repo import SPEC_REL, repo_state
from ..helpers.roles import representative, roles_of
from .helpers import ROLES, SPEC, answer, broken_fix, revert_fix


@pytest.fixture(scope="module")
def cases(tmp_path_factory):
    return generate_cases(SPEC, tmp_path_factory.mktemp("eval"))


@pytest.mark.slow  # every block x fault type
def test_a_case_for_every_block_and_fault_type(cases) -> None:
    assert [(c.block, c.fault) for c in cases] == [
        (b, f) for b in SPEC.block_names for f in FAULT_TYPES
    ]
    assert len({c.case_id for c in cases}) == len(cases)
    for c in cases:
        assert c.label == EXPECTED[c.fault]
        assert set(c.roles) == roles_of(SPEC, c.block)
        assert c.outcome == "ROLLBACK", c.case_id  # every fault makes its block fail
        assert c.bundle.block == c.block
    assert {r for c in cases for r in c.roles} == set(ROLES)
    assert EXPECTED == {
        "schema_drift": "schema_change",
        "corrupt_rows": "upstream_data_drift",
        "null_burst": "upstream_data_drift",
        "code_bug": "code_bug",
    }


@pytest.mark.slow  # every block x fault type
def test_every_case_carries_the_evidence_that_separates_its_label(cases) -> None:
    """A correct diagnosis is possible from the bundle alone: schema changes show in the
    schema diff, code bugs in the code fingerprint, data drift in neither."""
    for c in cases:
        schema = c.bundle.of_kind("schema_diff")[0].data
        code = c.bundle.of_kind("code_change")[0].data
        git = c.bundle.of_kind("git_history")[0].data
        assert bool(schema["missing_vs_last_good"]) is (c.label == "schema_change"), c.case_id
        assert code["changed"] is (c.label == "code_bug"), c.case_id
        assert git == {"available": False, "reason": "git lookup disabled"}
        assert c.fault not in c.bundle.to_json()  # the label is never spelled out


def _script(cases) -> dict[str, list[str]]:
    """Per case: a bad citation, a wrong cause, invalid JSON (twice), or the right cause."""
    responses = {}
    for i, c in enumerate(cases):
        wrong = ROOT_CAUSES[(ROOT_CAUSES.index(c.label) + 1) % 3]
        responses[c.case_id] = [
            [answer(c.label, ("E1", "E999"))],
            [answer(wrong, ("E1",))],
            ["{not json", "still not json"],
            [answer(c.label, ("E1", c.bundle.ids[-1]))],
            [answer(c.label, ("E2",))],
        ][i % 5]
    return responses


@pytest.mark.slow  # every block x fault type
def test_report_metrics_match_the_scripted_answers(cases) -> None:
    client = FakeClient(_script(cases), model="scripted")
    report = run_eval(cases, client)
    # Asked again: invalid JSON, and a wrong cause that goes against what was measured (a
    # code_bug without a code change does not: old code can still have a bug).
    doubted = {c.case_id for i, c in enumerate(cases) if i % 5 == 1 and c.label != "schema_change"}
    assert [call.key for call in client.calls if call.key] == [
        k
        for i, c in enumerate(cases)
        for k in [c.case_id] * (2 if i % 5 == 2 or c.case_id in doubted else 1)
    ]
    assert report.second_looks() == (len(doubted), 0)  # asked again, none changed
    # Every synthetic fault leaves its own trace in the measured facts, so a rule without a
    # model gets all of them right. The report must say so next to the model's accuracy.
    assert report.to_dict()["rule_correct"] == len(cases)
    assert "| a rule on two measured facts, no model | 100.0%" in report.to_markdown()

    # Independent expectation from the script.
    predicted = {}
    for i, c in enumerate(cases):
        kind = i % 5
        predicted[c.case_id] = (
            c.label
            if kind >= 3
            else "unknown"
            if kind in (0, 2)
            else ROOT_CAUSES[(ROOT_CAUSES.index(c.label) + 1) % 3]
        )
    correct = [c for c in cases if predicted[c.case_id] == c.label]
    assert [r.predicted for r in report.results] == [predicted[c.case_id] for c in cases]
    assert report.accuracy == pytest.approx(len(correct) / len(cases))
    assert report.rejected == sum(1 for i in range(len(cases)) if i % 5 == 0)
    assert report.rejected_rate == pytest.approx(report.rejected / len(cases))
    assert report.rejections() == {
        BAD_CITATION: report.rejected,
        INVALID_RESPONSE: sum(1 for i in range(len(cases)) if i % 5 == 2),
    }
    for fault, (c_ok, n) in report.by_fault().items():
        members = [c for c in cases if c.fault == fault]
        assert (c_ok, n) == (sum(c in correct for c in members), len(members))
    for role, (c_ok, n) in report.by_role().items():
        members = [c for c in cases if role in c.roles]
        assert (c_ok, n) == (sum(c in correct for c in members), len(members))
    assert set(report.by_role()) == set(ROLES)

    matrix = report.confusion()
    expected = Counter((c.label, predicted[c.case_id]) for c in cases)
    for label in ROOT_CAUSES:
        for pred in ROOT_CAUSES:
            assert matrix[label][pred] == expected[(label, pred)]
    assert sum(sum(row.values()) for row in matrix.values()) == len(cases)

    md = report.to_markdown()
    for heading in ("## By fault type", "## By DAG role", "## Confusion matrix", "## Cases"):
        assert heading in md
    assert f"({len(correct)}/{len(cases)})" in md
    data = report.to_dict()
    assert data["cases"] == len(cases) and len(data["results"]) == len(cases)
    json.dumps(data)


@pytest.mark.slow  # every block x fault type
def test_a_perfect_client_scores_one(cases) -> None:
    client = FakeClient({c.case_id: answer(c.label, ("E1",)) for c in cases})
    report = run_eval(cases, client)
    assert report.accuracy == 1.0 and report.rejected == 0
    assert all(c == n for c, n in report.by_role().values())
    matrix = report.confusion()
    assert all(matrix[a][b] == 0 for a in ROOT_CAUSES for b in ROOT_CAUSES if a != b)


def test_eval_cli_with_recorded_answers(tmp_path) -> None:
    block = representative(SPEC, "leaf")
    recordings = tmp_path / "recorded.json"
    recordings.write_text(
        json.dumps(
            {
                "model": "recorded-model",
                "responses": {f"{block}:{f}": answer(EXPECTED[f]) for f in FAULT_TYPES},
            }
        ),
        encoding="utf-8",
    )
    out = tmp_path / "bench" / "agent_eval.md"
    rerecorded = tmp_path / "again.json"
    result = CliRunner().invoke(
        app,
        [
            "eval",
            "diagnose",
            "demo/pipeline.yaml",
            "--provider",
            "fake",
            "--fake-responses",
            str(recordings),
            "--block",
            block,
            "--out",
            str(out),
            "--record",
            str(rerecorded),
        ],
        env={"COLUMNS": "200"},
    )
    assert result.exit_code == 0, result.output
    assert "accuracy 4/4 (100.0%)" in result.output
    assert "Model: `recorded-model`" in out.read_text(encoding="utf-8")
    saved = json.loads(out.with_suffix(".json").read_text(encoding="utf-8"))
    assert saved["diagnose"]["accuracy"] == 1.0  # each eval command has its own section
    assert set(json.loads(rerecorded.read_text(encoding="utf-8"))["responses"]) == {
        f"{block}:{f}" for f in FAULT_TYPES
    }

    bad = CliRunner().invoke(
        app,
        [
            "eval",
            "diagnose",
            "--provider",
            "fake",
            "--fake-responses",
            str(recordings),
            "--block",
            "no_such_block",
            "--out",
            str(out),
        ],
    )
    assert bad.exit_code == 2 and "no_such_block" in bad.output
    unconfigured = CliRunner().invoke(
        app, ["eval", "diagnose", "--out", str(out)], env={"GUARDIAN_LLM_PROVIDER": ""}
    )
    assert unconfigured.exit_code == 1 and "GUARDIAN_LLM_PROVIDER" in unconfigured.output


@pytest.mark.slow  # every block x fault type
def test_fix_success_rate_by_role(cases, project_repo) -> None:
    """Every block's code_bug case: diagnose -> propose (dry run) -> shadow -> promote.
    One block gets a fix that breaks it, one is misdiagnosed; the rest must succeed."""
    broken = representative(SPEC, "leaf")
    misdiagnosed = representative(SPEC, "source")
    responses = {}
    for c in cases:
        if c.fault != "code_bug":
            continue
        cause = "schema_change" if c.block == misdiagnosed else "code_bug"
        responses[c.case_id] = answer(cause, ("E1",))
        fix = broken_fix(SPEC, c.block) if c.block == broken else revert_fix(SPEC, c.block)
        responses[f"{c.case_id}:fix"] = fix
    before = repo_state(project_repo)
    report = run_fix_eval(
        cases, FakeClient(responses, model="scripted"), spec=SPEC, spec_path=project_repo / SPEC_REL
    )
    assert repo_state(project_repo) == before

    expected = {b: b not in (broken, misdiagnosed) for b in SPEC.block_names}
    assert {r.case.block: r.promoted for r in report.results} == expected
    status = {r.case.block: r.proposal for r in report.results}
    # The misdiagnosed block's fix works, but a wrong diagnosis still counts as a failure.
    assert status[broken] == "failed" and status[misdiagnosed] == "ready"
    assert report.success_rate == pytest.approx(sum(expected.values()) / len(expected))
    for role, (ok, n) in report.by_role().items():
        members = [b for b in SPEC.block_names if role in roles_of(SPEC, b)]
        assert (ok, n) == (sum(expected[b] for b in members), len(members))
    assert set(report.by_role()) == set(ROLES)
    md = report.to_markdown()
    assert "| fix success |" in md and "## By DAG role" in md
    json.dumps(report.to_dict())
