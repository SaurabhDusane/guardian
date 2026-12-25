"""Fixes for data in a form the pipeline has never seen, scored against the truth.

The scripted fixes below are correct by hand, so they also prove that every case the eval
calls fixable can be fixed, through the same checks the agent's fixes go through."""

from __future__ import annotations

import json

import pytest
from typer.testing import CliRunner

from guardian.agent import eval as agent_eval
from guardian.agent.diagnose import FakeClient
from guardian.agent.metering import MeteredClient, Prices, ResponseCache
from guardian.demo.new_data import (
    CHANGES,
    FIXABLE,
    WRONG_DATA,
    ChangedOrdersLoader,
    changes_by_name,
    with_source_change,
)
from guardian.runner.cli import app

from ..helpers.project_repo import SPEC_REL, repo_state
from .helpers import SPEC, answer, fix_answer, with_block

NAMES = [name for name in CHANGES if name in FIXABLE]


def _wrap(old: str, column: str, change: str) -> str:
    """A new version that rewrites ``column`` to the old form, then runs the old code."""
    return (
        "def fixed(df):\n    df = df.copy()\n"
        f"    text = df[{column!r}].astype('string')\n"
        f"    df[{column!r}] = ({change}).astype(object)\n"
        f"    return {old}(df)\n"
    )


FIXES = {
    "prefixed_order_ids": _wrap("ingest", "order_id", "text.str.removeprefix('ORD-')"),
    "renamed_column": (
        "def fixed(df):\n    return ingest(df.rename(columns={'cust_id': 'customer_id'}))\n"
    ),
    "epoch_dates": (
        "def fixed(df):\n    out = parse(df)\n    text = _text(df['order_ts'])\n"
        "    ms = pd.to_numeric(text.where(text.str.fullmatch(r'\\d{13}')), errors='coerce')\n"
        "    times = pd.to_datetime(ms, unit='ms', utc=True)\n"
        "    out['order_time'] = out['order_time'].fillna(times)\n    return out\n"
    ),
    "amounts_with_currency": _wrap("parse", "amount", "text.str.removesuffix(' USD')"),
    "quantities_with_unit": _wrap("parse", "quantity", "text.str.removesuffix(' pcs')"),
    "three_letter_countries": _wrap(
        "standardize", "country", "text.replace({'DEU': 'DE', 'GBR': 'GB', 'FRA': 'FR'})"
    ),
    "currency_symbols": _wrap(
        "standardize", "currency", "text.replace({'$': 'USD', '€': 'EUR', '£': 'GBP'})"
    ),
    "long_customer_ids": _wrap("customers", "customer_id", "text.str.replace('CUST-', 'C')"),
    "order_ids_with_year": _wrap("ingest", "order_id", "text.str.removesuffix('/2024')"),
    "renamed_amount": (
        "def fixed(df):\n    return ingest(df.rename(columns={'order_amount': 'amount'}))\n"
    ),
    "dotted_dates": (
        "def fixed(df):\n    out = parse(df)\n"
        "    times = pd.to_datetime(\n        _text(df['order_ts']), "
        "format='%d.%m.%Y %H.%M.%S', utc=True, errors='coerce'\n    )\n"
        "    out['order_time'] = out['order_time'].fillna(times)\n    return out\n"
    ),
    "currency_before_amounts": _wrap("parse", "amount", "text.str.removeprefix('USD ')"),
    "quantities_in_words": _wrap(
        "parse", "quantity", "text.replace({'one': '1', 'two': '2', 'three': '3', 'four': '4'})"
    ),
    "currency_names": _wrap(
        "standardize",
        "currency",
        "text.replace({'US Dollar': 'USD', 'Euro': 'EUR', 'Pound Sterling': 'GBP'})",
    ),
    "german_countries": _wrap(
        "standardize",
        "country",
        "text.replace({'Vereinigte Staaten': 'US', 'Deutschland': 'DE', "
        "'Vereinigtes Königreich': 'GB', 'Frankreich': 'FR'})",
    ),
    "bare_customer_numbers": _wrap(
        "customers",
        "customer_id",
        "text.where(~text.str.fullmatch(r'\\d+'), 'C' + text.str.zfill(4))",
    ),
}


@pytest.fixture(scope="module")
def cases(tmp_path_factory):
    return {
        c.change: c
        for c in agent_eval.generate_new_data_cases(SPEC, tmp_path_factory.mktemp("new-data"))
    }


def _score(case, fixes, repo, workdir, cause="upstream_data_drift"):
    client = FakeClient({case.case_id: answer(cause), f"{case.case_id}:fix": fixes})
    before = repo_state(repo)
    report = agent_eval.run_fix_eval(
        [case], client, spec=SPEC, spec_path=repo / SPEC_REL, workdir=workdir
    )
    assert repo_state(repo) == before
    return report


def test_every_change_breaks_one_block_and_hides_its_name(cases) -> None:
    assert list(cases) == list(CHANGES)
    assert len({c.case_id for c in cases.values()}) == len(cases)
    for name, case in cases.items():
        assert case.outcome == "ROLLBACK" and case.fixable is (name in NAMES)
        code = case.bundle.of_kind("code_change")[0].data
        assert code["changed"] is False
        text = case.bundle.to_json()
        assert name not in text and "new_data" not in text and "ChangedOrders" not in text


def test_a_change_touches_only_its_column() -> None:
    rows = SPEC.block(SPEC.block_names[0]).params["rows"]
    clean = ChangedOrdersLoader(NAMES[0], rows=rows).orders.load()
    for change in CHANGES.values():
        df = ChangedOrdersLoader(change.name, rows=rows).load()
        assert len(df) == len(clean)
        others = [c for c in clean.columns if c != change.column]
        assert df[others].equals(clean[others])
        if change.rename:
            assert df[change.rename].equals(clean[change.column])
            continue
        changed = (df[change.column] != clean[change.column]) & clean[change.column].notna()
        assert 0.3 < changed.mean() <= 0.5, change.name
    with pytest.raises(ValueError, match="unknown source change"):
        changes_by_name(["no_such_change"])
    with pytest.raises(ValueError, match="loads the demo's orders"):
        with_source_change(with_block(SPEC, SPEC.block_names[0], params={}), NAMES[0])


@pytest.mark.slow
@pytest.mark.parametrize("name", NAMES)
def test_a_correct_fix_restores_the_exact_output(name, cases, project_repo, tmp_path) -> None:
    fix = fix_answer("new_version", "fixed", FIXES[name])
    report = _score(cases[name], fix, project_repo, tmp_path)
    (result,) = report.results
    assert result.promoted and result.exact and result.ok, (result.failure, result.reason)
    assert report.to_dict()["fixed"] == [1, 1] and report.to_dict()["left_alone"] == [0, 0]


def test_a_fix_that_guesses_wrong_is_promoted_but_not_counted(
    cases, project_repo, tmp_path
) -> None:
    """Every pound read as dollars: valid by the schema, wrong by the truth."""
    fix = _wrap("standardize", "currency", "text.replace({'$': 'USD', '€': 'EUR', '£': 'USD'})")
    report = _score(
        cases["currency_symbols"], fix_answer("new_version", "fixed", fix), project_repo, tmp_path
    )
    (result,) = report.results
    assert result.promoted and result.exact is False and not result.ok
    assert result.failure == agent_eval.OTHER_VALUES
    assert "| new formats fixed, with the exact output | 0.0% (0/1) |" in report.to_markdown()


def test_lost_data_is_best_left_alone(cases, project_repo, tmp_path) -> None:
    case = cases[WRONG_DATA[0].name]
    note = fix_answer("upstream_note", note="Half the amounts arrive as N/A; please resend them.")
    (left,) = _score(case, note, project_repo, tmp_path / "note").results
    assert left.ok and left.proposal == "note" and not left.promoted
    invented = (
        "def fixed(df):\n    out = parse(df)\n"
        "    out['amount_value'] = out['amount_value'].fillna(1.0)\n    return out\n"
    )
    made_up = fix_answer("new_version", "fixed", invented)
    report = _score(case, made_up, project_repo, tmp_path / "invented")
    (result,) = report.results
    assert not result.ok and result.failure == agent_eval.MADE_UP
    assert report.to_dict()["left_alone"] == [0, 1] and "(leave)" in report.to_markdown()


@pytest.mark.parametrize("answers_diagnosis", [False, True])
def test_an_outage_is_not_a_good_decision(cases, project_repo, tmp_path, answers_diagnosis) -> None:
    """No fix because the model was down must not count as leaving lost data alone."""
    case = cases[WRONG_DATA[0].name]
    recorded = {case.case_id: answer("upstream_data_drift")} if answers_diagnosis else {}
    report = agent_eval.run_fix_eval(
        [case],
        FakeClient(recorded),  # an unrecorded request raises LLMError
        spec=SPEC,
        spec_path=project_repo / SPEC_REL,
        workdir=tmp_path,
    )
    (result,) = report.results
    assert not result.ok and result.failure == agent_eval.NO_ANSWER
    assert report.to_dict()["left_alone"] == [0, 1]


def test_a_dry_run_knows_which_answers_are_saved(cases, project_repo, tmp_path) -> None:
    case = cases["amounts_with_currency"]
    cache = ResponseCache(tmp_path / "cache")
    spec_path = project_repo / SPEC_REL

    def calls() -> tuple[int, int]:
        estimate = agent_eval.estimate_propose(
            [case], spec_path=spec_path, repo=project_repo, model="m", repeats=1, cache=cache,
            read_cache=True, expected_output=1000, max_tokens=4096, prices=Prices(None, None),
        )  # fmt: skip
        return estimate.calls, estimate.cached_calls

    assert calls() == (2, 0)  # the diagnosis and the first fix
    client = FakeClient(
        {
            case.case_id: answer("upstream_data_drift"),
            f"{case.case_id}:fix": fix_answer(
                "new_version", "fixed", FIXES["amounts_with_currency"]
            ),
        },
        model="m",
    )
    agent_eval.run_fix_eval(
        [case],
        MeteredClient(client, cache=cache),
        spec=SPEC,
        spec_path=spec_path,
        repo=project_repo,
        workdir=tmp_path / "work",
    )
    assert calls() == (0, 2)


def test_cli_scores_new_data_in_its_own_section(tmp_path, cases, project_repo) -> None:
    case = cases["prefixed_order_ids"]
    recordings = tmp_path / "answers.json"
    recordings.write_text(
        json.dumps({"model": "scripted", "default": json.loads(json.dumps("not json"))}),
        encoding="utf-8",
    )
    out = tmp_path / "agent_eval.md"
    args = ["eval", "propose", str(project_repo / SPEC_REL), "--new-data", "--block", case.block]
    args += ["--provider", "fake", "--fake-responses", str(recordings), "--out", str(out)]
    done = CliRunner().invoke(app, args)
    assert done.exit_code == 0, done.output
    report = json.loads(out.with_suffix(".json").read_text(encoding="utf-8"))
    data = report["propose_new_data"]
    assert data["fixed"] == [0, 4] and data["by_set"]["2"]["fixed"] == [0, 2]
    text = out.read_text(encoding="utf-8")
    assert "set 2, kept for scoring | 0/2 new formats fixed" in text
    combined = "new formats fixed, with the exact output"  # the sets are never added up
    assert f"| {combined} |" not in text and f"{combined}: " not in done.output
    assert data["meta"]["filters"]["faults"] == ["new_data"]
    assert "# Fix proposals: new data" in text
    dry_args = [*args[:6], "--dry-run", "--model", "m"]
    dry = CliRunner().invoke(app, dry_args)
    assert dry.exit_code == 0 and "Cases: 4 x 1" in dry.output, dry.output
    one_set = CliRunner().invoke(app, [*dry_args, "--data-set", "2"])
    assert one_set.exit_code == 0 and "Cases: 2 x 1" in one_set.output, one_set.output
    assert CliRunner().invoke(app, [*dry_args, "--data-set", "3"]).exit_code == 2
    none = CliRunner().invoke(app, [*args, "--roles", "leaf"])
    assert none.exit_code == 2 and "No cases match" in none.output
