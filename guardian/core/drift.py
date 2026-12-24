"""Statistical drift detection: soft failures that pass schema validation.

A block with a ``drift`` policy gets a profile learned from its last N promoted
snapshots (the runs it PASSed): per column, the null rate, and either the mean, std and
quantile bins (numeric) or the category frequencies (categorical). For dates and for text
with too many different values, such as emails, only the null rate is kept
(``presence``). Each new output is scored against it:

- PSI (population stability index) for every tracked column. Categorical columns
  compare category frequencies; numeric columns compare the share of rows in each of
  the profile's quantile bins. Nulls are a bin of their own, so a burst of nulls
  moves the PSI too.
- A z-score of the mean shift for numeric columns: ``|mean_now - mean_ref| /
  (std_ref / sqrt(n_now))``.
- A z-score of the change in null rate for every column (two-proportion test). It only
  counts when the rate moved by at least two percentage points (``NULL_SHIFT``), so a tiny
  change in millions of rows is not an alarm.

Small outputs move around by chance. A PSI only counts once it is also above what random
sampling alone can produce for that many rows and bins (``psi_noise``), so a block with
a few hundred rows can use the same thresholds as one with millions.

A column the profile knows that is missing from an output scores as all nulls, which
catches a renamed or dropped column that the schema does not mention.

Reaching a ``warn`` threshold logs a DRIFT event; reaching a ``fail`` threshold makes
the output a ROLLBACK, like a validation failure. Every check is written to
``<root>/drift/<block>/<run_id>.json``, and the agent's evidence bundle includes it.
"""

from __future__ import annotations

import json
import math
from collections.abc import Sequence
from dataclasses import asdict, dataclass, field, replace
from enum import StrEnum
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from guardian.core.models import BlockSpec, DriftPolicy, DriftThresholds, validate_name
from guardian.core.provenance import QUALITY_COL

DRIFT_DIR = "drift"
DRIFT_RULE = "drift"
NULL = "__null__"
OTHER = "__other__"
PRESENT = "present"
EPSILON = 1e-4  # floor for bin shares, so PSI stays finite for empty bins
NOISE_Z = 4.75  # normal quantile behind psi_noise: about 1 in a million
NULL_SHIFT = 0.02  # smallest change in a null rate that can count
Z_CAP = 1e6  # a shift with zero reference spread; kept finite for JSON


class DriftLevel(StrEnum):
    OK = "OK"
    WARN = "WARN"
    FAIL = "FAIL"
    NO_BASELINE = "NO_BASELINE"  # fewer than min_history promoted snapshots

    @property
    def rank(self) -> int:
        return {"NO_BASELINE": 0, "OK": 0, "WARN": 1, "FAIL": 2}[self.value]


# ------------------------------------------------------------------ profile


@dataclass(frozen=True)
class ColumnProfile:
    column: str
    kind: str  # "numeric" | "categorical" | "presence" (null rate only)
    rows: int
    null_rate: float
    mean: float | None = None
    std: float | None = None
    edges: tuple[float, ...] = ()  # numeric: inner bin edges (reference quantiles)
    shares: dict[str, float] = field(default_factory=dict)  # bin or category -> share


def _is_numeric(series: pd.Series) -> bool:
    return pd.api.types.is_numeric_dtype(series) and not pd.api.types.is_bool_dtype(series)


def _label(value: object) -> str:
    if value is None or (not isinstance(value, str) and pd.isna(value)):
        return NULL
    return str(value)


def _as_labels(series: pd.Series) -> pd.Series:
    """Values as the text they are counted by; text columns are returned as they are."""
    if pd.api.types.infer_dtype(series, skipna=True) == "string":
        return series
    # Counting raw values would merge ones that are equal but read differently (1, True).
    return series.map(_label)


def _is_wide_text(series: pd.Series, limit: int) -> bool:
    """Text with more than ``limit`` different values: emails, ids, free text."""
    if _is_numeric(series) or pd.api.types.is_datetime64_any_dtype(series):
        return False
    return _as_labels(series) is series and series.nunique() > limit


def _category_shares(labels: pd.Series) -> dict[str, float]:
    """Share of rows per category (nulls are a category of their own)."""
    n = len(labels)
    if not n:
        return {}
    counts: dict[str, int] = {}
    for value, count in labels.value_counts(dropna=False).items():
        label = _label(value)
        counts[label] = counts.get(label, 0) + int(count)
    return {label: count / n for label, count in counts.items()}


def _numeric_shares(values: pd.Series, edges: Sequence[float]) -> dict[str, float]:
    """Share of rows per quantile bin (nulls are a bin of their own)."""
    if not len(values):
        return {}
    present = values.dropna().to_numpy(dtype=float)
    counts = np.bincount(np.searchsorted(np.asarray(edges, dtype=float), present, "right"))
    out = {f"bin{i}": int(c) / len(values) for i, c in enumerate(counts) if c}
    if len(present) < len(values):
        out[NULL] = (len(values) - len(present)) / len(values)
    return out


def psi(reference: dict[str, float], current: dict[str, float]) -> float:
    """Population stability index between two share tables (same bin names)."""
    total = 0.0
    for key in set(reference) | set(current):
        r = max(reference.get(key, 0.0), EPSILON)
        c = max(current.get(key, 0.0), EPSILON)
        total += (c - r) * math.log(c / r)
    return total


def _presence_shares(null_rate: float) -> dict[str, float]:
    return {k: v for k, v in ((PRESENT, 1 - null_rate), (NULL, null_rate)) if v}


def _null_z(profile: ColumnProfile, null_now: float, n: int) -> float:
    """Two-proportion z-score of a null rate against the profile's."""
    diff = abs(null_now - profile.null_rate)
    if not n or not profile.rows or not diff:
        return 0.0
    pooled = (null_now * n + profile.null_rate * profile.rows) / (n + profile.rows)
    return diff / math.sqrt(pooled * (1 - pooled) * (1 / n + 1 / profile.rows))


def psi_noise(bins: int, now: int, reference: int) -> float:
    """The PSI that sampling alone stays under (about 1 in a million), given the row counts.

    With no real change, PSI follows ``(1/now + 1/reference)`` times a chi-squared
    distribution with ``bins - 1`` degrees of freedom. This is its upper quantile, by the
    Wilson-Hilferty approximation.
    """
    if bins < 2 or now < 1 or reference < 1:
        return 0.0
    df = bins - 1
    spread = 2 / (9 * df)
    quantile = df * (1 - spread + NOISE_Z * math.sqrt(spread)) ** 3
    return (1 / now + 1 / reference) * quantile


@dataclass(frozen=True)
class DriftProfile:
    """What a block's output normally looks like, learned from promoted snapshots."""

    reference_runs: tuple[str, ...]
    columns: tuple[ColumnProfile, ...]
    skipped: dict[str, str] = field(default_factory=dict)  # column -> why it is not tracked

    @classmethod
    def learn(
        cls,
        frames: Sequence[tuple[str, pd.DataFrame]],
        policy: DriftPolicy,
        merge_key: Sequence[str] = (),
    ) -> DriftProfile:
        runs = tuple(run for run, _ in frames)
        profiles, skipped = [], {}

        def presence(column: str, values: Sequence[pd.Series]) -> ColumnProfile:
            n = sum(len(v) for v in values)
            rate = float(sum(v.isna().sum() for v in values)) / n if n else 0.0
            return ColumnProfile(column, "presence", n, rate, shares=_presence_shares(rate))

        for column in dict.fromkeys(c for _, df in frames for c in df.columns):
            if column == QUALITY_COL:
                continue
            if policy.columns is not None and column not in policy.columns:
                continue
            if column in policy.exclude:
                skipped[column] = "excluded"
                continue
            if policy.columns is None and column in merge_key:
                skipped[column] = "merge key (row identity, not a distribution)"
                continue
            # A run without the column says nothing about its values: it is left out, not
            # read as a run of nulls, so one bad run cannot redefine what is normal.
            having = [df[column] for _, df in frames if column in df.columns]
            if len(having) < min(policy.min_history, len(frames)):
                skipped[column] = f"in only {len(having)} of the last {len(frames)} runs"
                continue
            if policy.columns is None and _is_wide_text(having[-1], policy.max_categories):
                # Too many values in one run is too many in all of them: no need to join.
                profiles.append(presence(column, having))
                continue
            series = pd.concat(having, ignore_index=True)
            n = len(series)
            null_rate = float(series.isna().mean()) if n else 0.0
            if pd.api.types.is_datetime64_any_dtype(series):
                profiles.append(presence(column, having))
                continue
            if _is_numeric(series):
                numbers = pd.to_numeric(series, errors="coerce")
                values = numbers.dropna().astype(float)
                if values.empty:
                    skipped[column] = "no values"
                    continue
                quantiles = np.quantile(values, np.linspace(0, 1, policy.bins + 1)[1:-1])
                edges = tuple(float(q) for q in np.unique(quantiles))
                profiles.append(
                    ColumnProfile(
                        column,
                        "numeric",
                        n,
                        null_rate,
                        mean=float(values.mean()),
                        std=float(values.std(ddof=0)),
                        edges=edges,
                        shares=_numeric_shares(numbers, edges),
                    )
                )
                continue
            labels = _as_labels(series)
            distinct = labels[labels != NULL].nunique()
            if distinct > policy.max_categories and policy.columns is None:
                profiles.append(presence(column, having))
                continue
            shares = _category_shares(labels)
            profiles.append(ColumnProfile(column, "categorical", n, null_rate, shares=shares))
        return cls(runs, tuple(profiles), skipped)

    def to_dict(self) -> dict[str, Any]:
        return {
            "reference_runs": list(self.reference_runs),
            "columns": [asdict(c) | {"edges": list(c.edges)} for c in self.columns],
            "skipped": self.skipped,
        }


# ------------------------------------------------------------------ scoring


@dataclass(frozen=True)
class ColumnDrift:
    column: str
    kind: str
    level: DriftLevel
    psi: float
    psi_noise: float  # what sampling alone can reach here; a PSI below it never counts
    z: float | None
    null_z: float
    null_rate_ref: float
    null_rate_now: float
    mean_ref: float | None = None
    mean_now: float | None = None
    std_ref: float | None = None
    top_ref: tuple[tuple[str, float], ...] = ()
    top_now: tuple[tuple[str, float], ...] = ()
    why: str = ""

    def to_dict(self) -> dict[str, Any]:
        out = asdict(self)
        out["level"] = self.level.value
        out["top_ref"] = [list(t) for t in self.top_ref]
        out["top_now"] = [list(t) for t in self.top_now]
        return out


def _reached(
    t: DriftThresholds, psi_value: float, noise: float, z: float | None, null_z: float
) -> list[str]:
    hits = []
    if t.psi is not None and psi_value >= max(t.psi, noise):
        hits.append(f"PSI {psi_value:.3f} >= {t.psi}")
    if t.z is not None and z is not None and z >= t.z:
        hits.append(f"z {z:.2f} >= {t.z}")
    if t.z is not None and null_z >= t.z:
        hits.append(f"nulls z {null_z:.2f} >= {t.z}")
    return hits


def _top(shares: dict[str, float], k: int = 5) -> tuple[tuple[str, float], ...]:
    ranked = sorted(shares.items(), key=lambda kv: (-kv[1], kv[0]))[:k]
    return tuple((name, round(share, 4)) for name, share in ranked)


def score_column(profile: ColumnProfile, series: pd.Series, policy: DriftPolicy) -> ColumnDrift:
    n = len(series)
    null_now = float(series.isna().mean()) if n else 0.0
    if profile.kind == "numeric":
        numbers = pd.to_numeric(series, errors="coerce")
        shares = _numeric_shares(numbers, profile.edges)
        values = numbers.dropna().astype(float)
        mean_now = float(values.mean()) if len(values) else None
        z: float | None = None
        if mean_now is not None and profile.mean is not None:
            diff = abs(mean_now - profile.mean)
            se = (profile.std or 0.0) / math.sqrt(len(values))
            z = min(diff / se, Z_CAP) if se > 0 else (0.0 if diff < 1e-12 else Z_CAP)
    elif profile.kind == "presence":
        shares, mean_now, z = _presence_shares(null_now), None, None
    else:
        shares = {}
        for label, share in _category_shares(_as_labels(series)).items():
            name = label if label in profile.shares or label == NULL else OTHER
            shares[name] = shares.get(name, 0.0) + share
        mean_now, z = None, None
    value = psi(profile.shares, shares)
    noise = psi_noise(len(set(profile.shares) | set(shares)), n, profile.rows)
    null_z = _null_z(profile, null_now, n)
    counted = null_z if abs(null_now - profile.null_rate) >= NULL_SHIFT else 0.0
    fail = _reached(policy.fail, value, noise, z, counted)
    warn = _reached(policy.warn, value, noise, z, counted)
    level = DriftLevel.FAIL if fail else DriftLevel.WARN if warn else DriftLevel.OK
    return ColumnDrift(
        column=profile.column,
        kind=profile.kind,
        level=level,
        psi=round(value, 6),
        psi_noise=round(noise, 6),
        z=None if z is None else round(z, 4),
        null_z=round(null_z, 4),
        null_rate_ref=round(profile.null_rate, 4),
        null_rate_now=round(null_now, 4),
        mean_ref=None if profile.mean is None else round(profile.mean, 6),
        mean_now=None if mean_now is None else round(mean_now, 6),
        std_ref=None if profile.std is None else round(profile.std, 6),
        top_ref=_top(profile.shares),
        top_now=_top(shares),
        why="; ".join(fail or warn),
    )


@dataclass(frozen=True)
class DriftReport:
    block: str
    run_id: str
    level: DriftLevel
    rows: int
    reference_runs: tuple[str, ...]
    columns: tuple[ColumnDrift, ...] = ()
    skipped: dict[str, str] = field(default_factory=dict)
    policy: dict[str, Any] = field(default_factory=dict)

    @property
    def drifted(self) -> list[ColumnDrift]:
        """Columns at WARN or FAIL, worst first."""
        hits = [c for c in self.columns if c.level in (DriftLevel.WARN, DriftLevel.FAIL)]
        return sorted(hits, key=lambda c: (-c.level.rank, -c.psi, c.column))

    @property
    def reason(self) -> str:
        if self.level is DriftLevel.NO_BASELINE:
            return f"no drift baseline yet ({len(self.reference_runs)} promoted snapshot(s))"
        if not self.drifted:
            return "no drift"
        parts = [f"{c.column} ({c.why})" for c in self.drifted[:3]]
        more = len(self.drifted) - 3
        return f"distribution drift: {', '.join(parts)}" + (f" and {more} more" if more > 0 else "")

    def to_dict(self) -> dict[str, Any]:
        return {
            "block": self.block,
            "run_id": self.run_id,
            "level": self.level.value,
            "reason": self.reason,
            "rows": self.rows,
            "reference_runs": list(self.reference_runs),
            "columns": [c.to_dict() for c in self.columns],
            "skipped": self.skipped,
            "policy": self.policy,
        }


def check(
    spec: BlockSpec,
    run_id: str,
    output: pd.DataFrame,
    reference: Sequence[tuple[str, pd.DataFrame]],
    *,
    enforce: bool = True,
) -> DriftReport:
    """Score ``output`` of ``spec``'s block against its reference snapshots.

    With ``enforce=False`` nothing scores above WARN.
    """
    policy = spec.drift
    assert policy is not None
    reference = list(reference)[-policy.window :]
    runs = tuple(run for run, _ in reference)
    if len(runs) < policy.min_history:
        return no_baseline(spec, run_id, len(output), runs)
    profile = DriftProfile.learn(reference, policy, spec.merge_key or ())
    output = output.drop(columns=[QUALITY_COL], errors="ignore")
    columns = []
    skipped = dict(profile.skipped)
    for column in profile.columns:
        if column.column in output.columns:
            columns.append(score_column(column, output[column.column], policy))
            continue
        # The schema may not mention a column that dependents need. Losing it is drift too:
        # it is scored as if every value were null.
        gone = pd.Series([None] * len(output), dtype=object)
        scored = score_column(column, gone, policy)
        why = f"missing from this output; {scored.why}" if scored.why else ""
        columns.append(replace(scored, why=why))
    if not enforce:
        columns = [
            replace(c, level=DriftLevel.WARN) if c.level is DriftLevel.FAIL else c for c in columns
        ]
    level = max((c.level for c in columns), key=lambda lv: lv.rank, default=DriftLevel.OK)
    return DriftReport(
        spec.name,
        run_id,
        level,
        len(output),
        runs,
        tuple(columns),
        skipped,
        _policy_dict(policy),
    )


def no_baseline(spec: BlockSpec, run_id: str, rows: int, runs: Sequence[str]) -> DriftReport:
    """The report for a block with too few promoted snapshots to say what is normal."""
    assert spec.drift is not None
    return DriftReport(
        spec.name,
        run_id,
        DriftLevel.NO_BASELINE,
        rows,
        tuple(runs),
        policy=_policy_dict(spec.drift),
    )


def _policy_dict(policy: DriftPolicy) -> dict[str, Any]:
    out = asdict(policy)
    out["columns"] = list(policy.columns) if policy.columns is not None else None
    out["exclude"] = list(policy.exclude)
    return out


# ------------------------------------------------------------------ storage


class DriftStore:
    """Drift reports as ``<root>/drift/<block>/<run_id>.json``."""

    def __init__(self, root: Path | str) -> None:
        self.dir = Path(root) / DRIFT_DIR

    def path(self, block: str, run_id: str) -> Path:
        return (
            self.dir
            / validate_name(block, "block name")
            / f"{validate_name(run_id, 'run_id')}.json"
        )

    def write(self, report: DriftReport) -> Path:
        path = self.path(report.block, report.run_id)
        path.parent.mkdir(parents=True, exist_ok=True)
        text = json.dumps(report.to_dict(), indent=2, sort_keys=True)
        path.write_text(text + "\n", encoding="utf-8", newline="\n")
        return path

    def get(self, block: str, run_id: str) -> dict[str, Any] | None:
        path = self.path(block, run_id)
        return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None
