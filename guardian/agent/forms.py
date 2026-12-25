"""Which values a block cannot handle, told apart by their form.

A failing row's reason names the output (``amount_value is null``), not the input that
caused it. This module compares the failing rows with the ones that work, column by
column, and finds the forms only failing rows have: ``"62.73 USD"`` next to ``"62.73"``.
It counts and compares and never guesses what a value means.

The form of a value keeps its punctuation and collapses the rest: every run of digits
becomes ``9`` and every run of letters ``a``. A column with few distinct values (codes,
names) is compared by value instead, because there a new word matters, not a new shape.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

import pandas as pd

from guardian.agent.evidence import REDACTED

MAX_LEVELS = 20  # a column with at most this many distinct values is compared by value
MIN_SHARE = 0.2  # of the failing rows: rarer differences are noise
MAX_COLUMNS = 3
MAX_SHOWN = 6
MIN_SHOWN = 3
MIN_SAME = 10  # rows: fewer equal values can be chance
MAX_VALUE = 60

_DIGITS = re.compile(r"\d+")
_LETTERS = re.compile(r"[^\W\d_]+")
_SPACES = re.compile(r"\s+")


@dataclass(frozen=True)
class NewForm:
    """What the failing rows have in ``column`` that no working row has."""

    column: str
    rows: int  # failing rows with such a value
    of: int  # all failing rows
    examples: tuple[str, ...]
    working: tuple[str, ...]  # what the rows that work have there
    rows_invalid_before: int = 0  # of ``rows``, how many have a value of a kind that ...
    invalid_before: tuple[str, ...] = ()  # ... the last good run rejected, with examples
    all_the_same: bool = False  # one value, where the working rows have several

    def describe(self, failing: str = "failing rows", working: str = "Rows that work") -> str:
        return (
            f"`{self.column}`: {self.rows} of {self.of} {failing} have a value like "
            f"{', '.join(self.examples)}. {working} have {', '.join(self.working) or 'none'}."
            + (
                " The new ones are all one and the same value. If it stands for all of the "
                "others, it no longer says which."
                if self.all_the_same
                else ""
            )
            + (
                f" The last good run already rejected {', '.join(self.invalid_before)}: not new."
                if self.invalid_before
                else ""
            )
        )


def form(text: str) -> str:
    """The shape of a value: ``form("$26.07 USD") == "$9.9 a"``."""
    return _SPACES.sub(" ", _LETTERS.sub("a", _DIGITS.sub("9", text.strip())))


def _texts(frame: pd.DataFrame, column: str) -> pd.Series:
    """The column's non-blank text values (empty when it holds something else)."""
    empty = pd.Series([], dtype="string")
    if column not in frame.columns:
        return empty
    series = frame[column]
    if not (pd.api.types.is_string_dtype(series) or pd.api.types.is_object_dtype(series)):
        return empty
    series = series.dropna()
    text = series[series.map(lambda v: isinstance(v, str))].astype("string")
    return text[text.str.strip() != ""]


def _shown(texts: pd.Series, kinds: pd.Series, at_least: int = MIN_SHOWN) -> tuple[str, ...]:
    """The first value of each kind, the most common kinds first; when there are few
    kinds, some more values of them."""
    first = texts.groupby(kinds, sort=False).first()
    order = kinds.value_counts(sort=True)
    ranked = sorted(first.index, key=lambda k: (-int(order[k]), str(k)))[:MAX_SHOWN]
    shown = list(dict.fromkeys(str(first[k]) for k in ranked))
    more = (v for v in texts.unique()[: 10 * MIN_SHOWN] if v not in shown)
    shown += list(more)[: max(0, at_least - len(shown))]
    return tuple(repr(v[:MAX_VALUE]) for v in shown)


def _kinds(*columns: pd.Series) -> list[pd.Series]:
    """What each value counts as: itself in a column of few distinct values, else its form."""
    by_value = [s.str.strip().str.lower() for s in columns]
    if len(set().union(*(set(k) for k in by_value))) > MAX_LEVELS:
        return [s.map(form) for s in columns]
    return by_value


def rejected_before(
    values: pd.Series, column: str, failing: pd.DataFrame, working: pd.DataFrame
) -> pd.Series:
    """Which of ``values`` are of a kind that only the failing rows of an earlier run had:
    invalid data then, so not a new form now."""
    bad, good = _texts(failing, column), _texts(working, column)
    if bad.empty or good.empty:
        return pd.Series(False, index=values.index)
    kinds, bad_kind, good_kind = _kinds(values, bad, good)
    return kinds.isin(set(bad_kind) - set(good_kind))


def new_forms(
    failing: pd.DataFrame,
    working: pd.DataFrame,
    *,
    reference: pd.DataFrame | None = None,
    redacted: tuple[str, ...] = (),
    earlier: tuple[pd.DataFrame, pd.DataFrame] | None = None,
) -> list[NewForm]:
    """The columns whose failing rows have values in a form no working row has, the one
    that covers the most failing rows first. ``reference``: more rows known to be good,
    such as the last good run's. ``earlier``: the failing and the working rows of the last
    good run, to tell which values were invalid already."""
    found = []
    for column in failing.columns:
        bad = _texts(failing, column)
        good = _texts(working, column)
        if reference is not None:
            good = pd.concat([good, _texts(reference, column)], ignore_index=True)
        if bad.empty or good.empty:
            continue
        bad_kind, good_kind = _kinds(bad, good)
        new = ~bad_kind.isin(set(good_kind))
        rows = int(new.sum())
        if rows < MIN_SHARE * len(failing):
            continue
        hidden = column in redacted
        old: tuple[str, ...] = ()
        old_rows = 0
        if earlier is not None:
            was = rejected_before(bad[new], column, *earlier)
            old_rows = int(was.sum())
            if old_rows:
                shown = _shown(bad[new][was], bad_kind[new][was], at_least=1)
                old = (REDACTED,) if hidden else shown
        fresh = bad[new].str.strip().str.lower()
        if old_rows:
            fresh = fresh[~was]
        same = len(fresh) >= MIN_SAME and fresh.nunique() == 1 and good_kind.nunique() > 1
        found.append(
            NewForm(
                column,
                rows,
                len(failing),
                (REDACTED,) if hidden else _shown(bad[new], bad_kind[new]),
                (REDACTED,) if hidden else _shown(good, good_kind),
                old_rows,
                old,
                same,
            )
        )
    return sorted(found, key=lambda f: (-f.rows, f.column))[:MAX_COLUMNS]


def renamed_columns(now: pd.DataFrame, before: pd.DataFrame) -> list[tuple[str, str]]:
    """Pairs (old, new) of a missing column and an added one whose values look alike:
    at least 90% of the new column's values have a form the old column had."""
    missing = [c for c in before.columns if c not in now.columns]
    added = [c for c in now.columns if c not in before.columns]
    pairs = []
    for old in missing:
        known = set(_texts(before, old).map(form))
        for new in added:
            texts = _texts(now, new)
            if known and len(texts) and texts.map(form).isin(known).mean() >= 0.9:
                pairs.append((old, new))
    return pairs
