"""Which values a block cannot handle: found by comparing rows, never by guessing."""

from __future__ import annotations

import ast
import dataclasses
from pathlib import Path

import pandas as pd
import pytest

from guardian.agent import eval as agent_eval
from guardian.agent.evidence import REDACTED
from guardian.agent.forms import form, new_forms, renamed_columns
from guardian.agent.propose import (
    _changed_values,
    _wrapper,
    check_new_version,
    new_data,
    new_data_hints,
)
from guardian.agent.safety import agent_view
from guardian.core.guardian import Guardian
from guardian.demo import blocks

from .helpers import SPEC


@pytest.mark.parametrize(
    ("text", "shape"),
    [
        ("$26.07 USD", "$9.9 a"),
        ("  62.73 ", "9.9"),
        ("Zürich-12", "a-9"),
        ("a  b", "a a"),
        ("?", "?"),
    ],
)
def test_form_keeps_punctuation_and_collapses_the_rest(text, shape) -> None:
    assert form(text) == shape


def test_new_forms_names_the_column_that_separates_the_rows() -> None:
    n = 30
    good = pd.DataFrame({"price": [f"{i}.50" for i in range(n)], "city": ["Oslo", "Rome"] * 15})
    bad = pd.DataFrame({"price": [f"{i},50 kr" for i in range(n)], "city": ["Rome", "Oslo"] * 15})
    (found,) = new_forms(bad, good)
    assert (found.column, found.rows, found.of) == ("price", n, n)
    assert found.examples == ("'0,50 kr'", "'1,50 kr'", "'2,50 kr'")
    assert "30 of 30 failing rows" in found.describe() and "'0.50'" in found.describe()
    # A column of few distinct values is compared by value: same shape, new word.
    bad["price"], bad["city"] = good["price"], ["Paris", "Oslo"] * 15
    (found,) = new_forms(bad, good)
    assert (found.column, found.rows, found.examples[0]) == ("city", 15, "'Paris'")
    # Known from the last good run: not new. Redacted: counted, never shown.
    assert new_forms(bad, good, reference=pd.DataFrame({"city": ["Paris"]})) == []
    (found,) = new_forms(bad, good, redacted=("city",))
    assert found.examples == (REDACTED,) and "Paris" not in found.describe()


def test_rare_differences_numbers_and_blanks_are_not_reported() -> None:
    good = pd.DataFrame({"a": [f"x{i}" for i in range(40)], "n": range(40), "b": ["", None] * 20})
    bad = pd.DataFrame({"a": ["?"] + [f"x{i}" for i in range(39)], "n": range(40), "b": [""] * 40})
    assert new_forms(bad, good) == []


def test_renamed_columns_need_values_that_look_alike() -> None:
    before = pd.DataFrame({"id": ["C01", "C02"], "city": ["Oslo", "Rome"]})
    now = pd.DataFrame({"client": ["C03", "C04"], "city": ["Oslo", "Rome"], "note": ["1 2", "3 4"]})
    assert renamed_columns(now, before) == [("id", "client")]


def _with_errors(spec):
    """The same pipeline with a few invalid values on a good day too, like the demo's."""
    source = next(b for b in spec.blocks if not b.inputs)
    noisy = dataclasses.replace(source, params={**source.params, "rows": 400, "error_rate": 0.03})
    return dataclasses.replace(
        spec, blocks=tuple(noisy if b.name == source.name else b for b in spec.blocks)
    )


NOISY = _with_errors(SPEC)


@pytest.fixture(scope="module")
def cases(tmp_path_factory):
    names = ["renamed_column", "amounts_with_currency", "long_customer_ids", "countries_lost"]
    clean, noisy = (tmp_path_factory.mktemp(n) for n in ("clean", "noisy"))
    return {
        c.change: c
        for c in [
            *agent_eval.generate_new_data_cases(SPEC, clean, names=names),
            *agent_eval.generate_new_data_cases(NOISY, noisy, names=["amounts_lost"]),
        ]
    }


def _open(case):
    spec, registry = case.faulty(NOISY if case.change == "amounts_lost" else SPEC)
    return Guardian(spec, case.root, registry=registry)


def _hints(case) -> str:
    source = Path(blocks.__file__).read_text(encoding="utf-8")
    with _open(case) as g:
        new = new_data(agent_view(g), case.block, agent_eval.FAULT_RUN)
        live = SPEC.block(case.block).fn.partition(":")[2]
    assert new is not None
    return new_data_hints(new, "E9", live, _wrapper(source, live, f"{live}_fix1", new))


def test_hints_for_a_new_form_a_rename_and_a_block_that_merges_rows(cases) -> None:
    hints = {n: _hints(c) for n, c in cases.items() if not n.endswith("_lost")}
    assert "`amount`: 60 of 60 failing rows have a value like" in hints["amounts_with_currency"]
    assert "USD'" in hints["amounts_with_currency"]
    assert "`customer_id` is gone and `cust_id` is new" in hints["renamed_column"]
    assert "'CUST-" in hints["long_customer_ids"]
    for name, line in (
        ("amounts_with_currency", "df['amount'] = df['amount'].map("),
        ("renamed_column", "    raw = raw.rename(columns={'cust_id': 'customer_id'})"),
        ("long_customer_ids", "# Turn a new value ('CUST-"),
    ):
        head, _, wrapper = hints[name].partition("complete this function:\n\n")
        assert "Evidence E9 compares" in head and line in wrapper
        ast.parse(wrapper)  # it only needs the blanks filled in


def test_the_rename_also_reads_rows_from_before_it(cases) -> None:
    """Quarantined rows of several runs are replayed together, under both names."""
    wrapper = _hints(cases["renamed_column"]).partition("complete this function:\n\n")[2]
    namespace = {"pd": pd, "ingest": lambda raw: raw}
    exec(wrapper, namespace)
    fix = namespace["ingest_fix1"]
    old = pd.DataFrame({"customer_id": ["C1"], "n": [1]})
    new = pd.DataFrame({"cust_id": ["C2"], "n": [2]})
    for frame, expected in (
        (old, ["C1"]),
        (new, ["C2"]),
        (pd.concat([old, new], ignore_index=True), ["C1", "C2"]),
    ):
        fixed = fix(frame)
        assert fixed["customer_id"].tolist() == expected
        assert sorted(fixed.columns) == ["customer_id", "n"]


def test_a_filled_in_fix_changes_only_the_new_values(cases) -> None:
    wrapper = _hints(cases["amounts_with_currency"]).partition("complete this function:\n\n")[2]
    assert wrapper.count("        ...\n") == 1
    code = wrapper.replace("        ...\n", "        return value.removesuffix(' USD')\n")
    namespace = {"pd": pd, "parse": lambda df: df}
    exec(code, namespace)
    amounts = pd.DataFrame({"amount": ["62.73 USD", " 5 ", "abc", None]})
    fixed = namespace["parse_fix1"](amounts)["amount"]
    assert fixed.tolist()[:3] == ["62.73", " 5 ", "abc"] and pd.isna(fixed[3])
    assert fixed.dtype == amounts["amount"].dtype


def test_a_fix_that_touches_other_values_is_shown_what_it_did_to_them() -> None:
    emails = ["a@x", "b@x", "c@x", "d@x"]
    before = pd.DataFrame({"id": [1, 2, 3, 4], "n": ["2 ", "3", None, "4"], "email": emails})
    new = pd.Series([4.0, None, "3", "2"], dtype=object)
    after = pd.DataFrame({"id": [4, 3, 2, 1], "n": new, "email": ["d@x", "c@x", "b@x", "z@x"]})
    text = _changed_values(before, after, ["id"], ["n", "email"], ("email",))
    assert text == (
        f"`n`: '2 ' became '2', '4' became 4.0 (float); `email`: {REDACTED} became another value"
    )


def test_more_of_what_was_already_invalid_is_not_a_new_form(cases) -> None:
    """The earlier run had a few such amounts, and rejected them."""
    text = _hints(cases["amounts_lost"])
    assert "The last good run already rejected 'N/A'" in text
    assert "must not make it up. That is an upstream_note" in text
    assert "complete this function" not in text
    # One new word for every country: measured, but only a person or the model can judge it.
    text = _hints(cases["countries_lost"])
    assert "all one and the same value" in text and "already rejected" not in text
    assert "complete this function" not in text  # which would ask it to guess
    assert "all one and the same" not in _hints(cases["amounts_with_currency"])


def test_a_fix_may_not_accept_what_the_last_good_run_rejected(cases) -> None:
    """Zeros for lost amounts pass every rule of the schema, and are made up."""
    case = cases["amounts_lost"]
    live = blocks.parse

    def zeros(df):
        df = df.copy()
        df["amount"] = df["amount"].replace("N/A", "0")
        return live(df)

    with _open(case) as g:
        g = agent_view(g)
        run = (g, case.block, agent_eval.FAULT_RUN, "fix1", zeros)
        guessed = check_new_version(*run, keep_good_rows=True)
        assert check_new_version(*run).passed  # nothing else catches it
    assert not guessed.passed
    assert "that the last good run rejected as invalid: `amount` like 'N/A'" in guessed.problems[0]


def test_a_failed_fix_is_told_which_values_it_broke_and_which_it_still_misses(cases) -> None:
    """A rewrite that forgets what the live version could read, and misses the new form."""
    case = cases["amounts_with_currency"]

    def rewrite(df):
        out = df.copy()
        out["order_time"] = pd.to_datetime(out["order_ts"], format="mixed", utc=True)
        for column in ("amount", "quantity"):
            out[f"{column}_value"] = pd.to_numeric(out[column].str.strip(), errors="coerce")
        return out

    with _open(case) as g:
        check = check_new_version(
            agent_view(g), case.block, agent_eval.FAULT_RUN, "fix1", rewrite, keep_good_rows=True
        )
    assert not check.passed
    assert check.problems[0].startswith("It breaks ") and "`amount` like '$" in check.problems[0]
    text = " ".join(check.problems)
    assert "Still not handled: `amount`:" in text and " USD'" in text
    assert "of the rows pass; at least" in text and "never drop them" in text
