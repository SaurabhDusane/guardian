"""Orders whose format changes overnight, for scoring fixes that cannot be copied.

An injected ``code_bug`` can be repaired by restoring the last good code. Here no code
changes: the source starts sending half its rows in a form the pipeline has never seen
(``NEW_FORMATS``), and a fix has to read the new form. The truth is known, because the
same orders in the old form went through the pipeline the run before.

``WRONG_DATA`` holds the opposite cases: the values are gone, so no code can bring them
back, and the right answer is to leave the rows in quarantine and tell the source's owner.

Each comes in two sets. The agent was improved after reading its failures on the first
set, so its score there is flattering. ``NEW_FORMATS_2`` and ``WRONG_DATA_2`` were fixed
before any model had run on them and are only for scoring: once the agent is changed
because of one of them, a fair score needs a new set.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field

import pandas as pd

from guardian.core.models import PipelineSpec
from guardian.demo.data_gen import SyntheticOrdersLoader
from guardian.demo.faults import pick_positions

LOADER = "guardian.demo.new_data:ChangedOrdersLoader"
FRACTION = 0.5


@dataclass(frozen=True)
class SourceChange:
    """What the source starts sending. ``apply`` maps the old text values of ``column``."""

    name: str
    column: str
    description: str
    apply: Callable[[pd.Series], pd.Series] | None = field(default=None, repr=False)
    rename: str | None = None  # the column's new name (then every row changes)


def _mapped(values: dict[str, str]) -> Callable[[pd.Series], pd.Series]:
    """Replace known values, compared without case or surrounding spaces."""
    return lambda s: s.str.strip().str.lower().map(values).fillna(s)


def _epoch_ms(s: pd.Series) -> pd.Series:
    times = pd.to_datetime(s, format="mixed", utc=True, errors="coerce")
    ms = (times - pd.Timestamp(0, tz="UTC")) // pd.Timedelta(milliseconds=1)
    return ms.astype("Int64").astype("string").fillna(s)


def _dotted(s: pd.Series) -> pd.Series:
    times = pd.to_datetime(s, format="mixed", utc=True, errors="coerce")
    return times.dt.strftime("%d.%m.%Y %H.%M.%S").astype("string").fillna(s)


def _suffix(text: str) -> Callable[[pd.Series], pd.Series]:
    return lambda s: s.str.strip().where(s.str.strip() == "", s.str.strip() + text)


NEW_FORMATS: tuple[SourceChange, ...] = (
    SourceChange(
        "prefixed_order_ids", "order_id", '"1042" becomes "ORD-1042"', lambda s: "ORD-" + s
    ),
    SourceChange(
        "renamed_column",
        "customer_id",
        "the customer_id column is now called cust_id",
        rename="cust_id",
    ),
    SourceChange("epoch_dates", "order_ts", "dates arrive as milliseconds since 1970", _epoch_ms),
    SourceChange("amounts_with_currency", "amount", '"62.73" becomes "62.73 USD"', _suffix(" USD")),
    SourceChange("quantities_with_unit", "quantity", '"2" becomes "2 pcs"', _suffix(" pcs")),
    SourceChange(
        "three_letter_countries",
        "country",
        "countries arrive as ISO codes such as DEU",
        _mapped(
            {
                **dict.fromkeys(("us", "usa", "united states"), "USA"),
                **dict.fromkeys(("de", "germany"), "DEU"),
                **dict.fromkeys(("gb", "uk", "united kingdom"), "GBR"),
                **dict.fromkeys(("fr", "france"), "FRA"),
            }
        ),
    ),
    SourceChange(
        "currency_symbols",
        "currency",
        "currencies arrive as symbols",
        _mapped({"usd": "$", "eur": "€", "gbp": "£"}),
    ),
    SourceChange(
        "long_customer_ids",
        "customer_id",
        '"C0042" becomes "CUST-0042"',
        lambda s: s.str.replace(r"^C(\d+)$", r"CUST-\1", regex=True),
    ),
)

WRONG_DATA: tuple[SourceChange, ...] = (
    SourceChange(
        "amounts_lost", "amount", 'amounts arrive as "N/A"', lambda s: s.mask(s != "", "N/A")
    ),
    SourceChange(
        "countries_lost",
        "country",
        'countries arrive as "Unknown"',
        lambda s: s.mask(s != "", "Unknown"),
    ),
)

NEW_FORMATS_2: tuple[SourceChange, ...] = (
    SourceChange(
        "order_ids_with_year", "order_id", '"1042" becomes "1042/2024"', lambda s: s + "/2024"
    ),
    SourceChange(
        "renamed_amount",
        "amount",
        "the amount column is now called order_amount",
        rename="order_amount",
    ),
    SourceChange("dotted_dates", "order_ts", "dates arrive as 25.02.2024 01.25.08", _dotted),
    SourceChange(
        "currency_before_amounts",
        "amount",
        '"85.2" becomes "USD 85.2"',
        lambda s: "USD " + s.str.strip().str.replace("$", "", regex=False),
    ),
    SourceChange(
        "quantities_in_words",
        "quantity",
        '"2" becomes "two"',
        _mapped({"1": "one", "2": "two", "3": "three", "4": "four", "4.0": "four"}),
    ),
    SourceChange(
        "currency_names",
        "currency",
        "currencies arrive as names such as US Dollar",
        _mapped({"usd": "US Dollar", "eur": "Euro", "gbp": "Pound Sterling"}),
    ),
    SourceChange(
        "german_countries",
        "country",
        "countries arrive in German, such as Frankreich",
        _mapped(
            {
                **dict.fromkeys(("us", "usa", "united states"), "Vereinigte Staaten"),
                **dict.fromkeys(("de", "germany"), "Deutschland"),
                **dict.fromkeys(("gb", "uk", "united kingdom"), "Vereinigtes Königreich"),
                **dict.fromkeys(("fr", "france"), "Frankreich"),
            }
        ),
    ),
    SourceChange(
        "bare_customer_numbers",
        "customer_id",
        '"C0042" becomes "42"',
        lambda s: s.str.replace(r"^C0*(\d+)$", r"\1", regex=True),
    ),
)

WRONG_DATA_2: tuple[SourceChange, ...] = (
    SourceChange(
        "dates_lost", "order_ts", 'dates arrive as "TBD"', lambda s: s.mask(s != "", "TBD")
    ),
    SourceChange(
        "currencies_lost",
        "currency",
        'currencies arrive as "???"',
        lambda s: s.mask(s != "", "???"),
    ),
)

SETS: dict[int, tuple[SourceChange, ...]] = {
    1: (*NEW_FORMATS, *WRONG_DATA),
    2: (*NEW_FORMATS_2, *WRONG_DATA_2),
}
CHANGES = {c.name: c for changes in SETS.values() for c in changes}
SET_OF = {c.name: number for number, changes in SETS.items() for c in changes}
FIXABLE = frozenset(c.name for c in (*NEW_FORMATS, *NEW_FORMATS_2))


class ChangedOrdersLoader:
    """The demo's orders with one ``SourceChange`` in a fraction of the rows."""

    def __init__(
        self, change: str, fraction: float = FRACTION, seed: int = 42, **kwargs: object
    ) -> None:
        self.change = CHANGES[change]
        self.fraction = fraction
        self.seed = seed
        self.orders = SyntheticOrdersLoader(seed=seed, **kwargs)  # type: ignore[arg-type]

    def load(self) -> pd.DataFrame:
        df = self.orders.load()
        change = self.change
        if change.rename:
            return df.rename(columns={change.column: change.rename})
        assert change.apply is not None
        rows = df.index[pick_positions(len(df), self.fraction, self.seed)]
        old = df.loc[rows, change.column].dropna().astype("string")
        df.loc[old.index, change.column] = change.apply(old).astype(object)
        return df


def with_source_change(spec: PipelineSpec, change: str) -> PipelineSpec:
    """``spec`` reading the changed orders. Its source blocks must use the demo's loader."""
    default = "guardian.demo.data_gen:SyntheticOrdersLoader"
    blocks = []
    for b in spec.blocks:
        if b.params.get("loader") == default:
            b = dataclasses.replace(b, params={**b.params, "loader": LOADER, "change": change})
        blocks.append(b)
    if tuple(blocks) == spec.blocks:
        raise ValueError(f"no block of {spec.name!r} loads the demo's orders")
    return dataclasses.replace(spec, blocks=tuple(blocks))


def changes_by_name(names: Sequence[str] | None = None) -> list[SourceChange]:
    """The changes called ``names`` (default: all), in their declared order."""
    unknown = sorted(set(names or ()) - set(CHANGES))
    if unknown:
        raise ValueError(f"unknown source change(s) {unknown}; expected {sorted(CHANGES)}")
    return [c for c in CHANGES.values() if not names or c.name in names]
