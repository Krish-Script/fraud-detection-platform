#!/usr/bin/env python3
"""Deterministically generate golden parity vectors from the Python reference engine.

Expected outputs come ONLY from reference.feature_reference_engine; this script
contains no feature logic of its own. It adds two safety nets against "the engine
agrees with itself" circularity:
  * HAND CHECKS: literal expected values derived by hand from the C++ source for
    the adversarial boundaries (asserted before anything is written).
  * COVERAGE CHECK: every required adversarial category must be tagged by a scenario.

Determinism: no clock, no randomness, no environment input. Output is written
with fixed formatting and '\\n' newlines, so repeated runs are byte-identical
given the same engine.

Usage (from anywhere):
    python experiments/amount_zscore/generate_parity_vectors.py [--output PATH]
Default output: <repo>/tests/parity/golden_vectors.json
"""
from __future__ import annotations

import argparse
import json
import math
import sys
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

_REPO_ROOT = Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from reference.feature_reference_engine import (  # noqa: E402
    ADDR1_NULL_PLACEHOLDER,
    ADDR2_NULL_PLACEHOLDER,
    CARD2_NULL_PLACEHOLDER,
    CARD3_NULL_PLACEHOLDER,
    CARD5_NULL_PLACEHOLDER,
    K_HIST,
    MAX_RETAINED_WINDOW_SECONDS,
    WINDOW_1H_SECONDS,
    WINDOW_24H_SECONDS,
    FeatureVector,
    FieldFrequencyTable,
    FrequencyTable,
    Transaction,
    compute_amount_zscore_from_priors,
    run_sequence,
)

SCHEMA_VERSION = "1.0"
DEFAULT_OUTPUT = _REPO_ROOT / "tests" / "parity" / "golden_vectors.json"

T0 = 1_000_000
TABLE_A_ID = "freq_table_A"
TABLE_B_ID = "freq_table_B"
TABLE_C_ID = "freq_table_C"

ADDR2_PLACEHOLDER_COUNT_C = 100  # table C: count of addr2 == -5

# k_hist_rollover scenario shape (see _scenario_k_hist_rollover)
_KH_EXTRA_DISTINCT = 5   # distinct-dt transactions beyond K_HIST
_KH_TIE_RUN = 6          # same-dt transactions after them
_KH_TAIL = 3             # distinct-dt transactions after the tie run

FEATURE_FIELD_KINDS: Dict[str, str] = {
    "transaction_id": "string",
    "transaction_dt": "int",
    "entity_key_has_missing_component": "bool",
    "txn_count_1h": "int",
    "txn_count_24h": "int",
    "entity_has_prior_txn": "bool",
    "time_since_entity_last_txn_seconds": "int",
    "frequency_table_version": "string",
    "freq_card1": "float",
    "freq_card2": "float",
    "freq_card3": "float",
    "freq_card5": "float",
    "freq_addr1": "float",
    "freq_addr2": "float",
    "amount_zscore_vs_entity_history": "float",
    "entity_amount_history_sufficient": "bool",
}

REQUIRED_COVERAGE = (
    "first_transaction",
    "normal_prior_transaction",
    "exact_1h_boundary",
    "exact_24h_boundary",
    "older_than_24h",
    "same_timestamp",
    "different_entities",
    "null_entity_key_components",
    "zero_variance",
    "insufficient_amount_history",
    "k_hist_rollover",
    "unseen_frequency_values",
    "missing_addr2",
)


# ----------------------------------------------------------------------------
# Frequency tables (inline in the JSON so the consumer builds identical providers)
# ----------------------------------------------------------------------------
def _field(counts: Dict[int, int]) -> FieldFrequencyTable:
    return FieldFrequencyTable(k=len(counts), counts=dict(counts))


def _make_table_a() -> FrequencyTable:
    # Includes locked-placeholder counts for card2 (-1), card5 (-3), addr1 (-4);
    # deliberately has NO count for card3's placeholder (-2) -> null card3 is "unseen".
    return FrequencyTable(
        frequency_table_version="freq_parity_A_v1",
        n_train_rows=1000,
        alpha=1.0,
        card1=_field({1000: 400, 1001: 300, 1002: 200, 1003: 90, 1004: 10}),
        card2=_field({100: 500, 101: 300, 102: 150, -1: 50}),
        card3=_field({150: 900, 185: 99, 144: 1}),
        card5=_field({226: 700, 224: 200, 166: 90, -3: 10}),
        addr1=_field({300: 400, 310: 300, 320: 200, -4: 100}),
        addr2=_field({87: 950, 60: 30, 96: 20}),
    )


def _make_table_b() -> FrequencyTable:
    # addr2 counts include -1..-4 ("placeholder trap"): a null addr2 must look up
    # ONLY its own placeholder (-5), never another field's (-1..-4). -5 is absent
    # here, so a null addr2 counts 0; a real addr2 of -1/-4 is looked up as-is.
    # No placeholder counts for the nullable key fields, and alpha != 1.
    return FrequencyTable(
        frequency_table_version="freq_parity_B_v1",
        n_train_rows=2000,
        alpha=0.5,
        card1=_field({1000: 1000, 1001: 600, 1002: 400}),
        card2=_field({100: 1200, 101: 500, 102: 300}),
        card3=_field({150: 1800, 185: 200}),
        card5=_field({226: 1500, 224: 500}),
        addr1=_field({300: 1000, 310: 700, 320: 300}),
        addr2=_field({87: 1700, 60: 100, -1: 70, -2: 60, -3: 40, -4: 30}),
    )


def _make_table_c() -> FrequencyTable:
    # addr2 table CONTAINS the contract placeholder -5 (count 100) plus a -4 trap
    # (count 20): null addr2 must resolve to the -5 entry, not to 0 and not to -4.
    # Every nullable field's placeholder is present too. alpha == 1.0, N == 1000;
    # each field's counts sum to N.
    return FrequencyTable(
        frequency_table_version="freq_parity_C_v1",
        n_train_rows=1000,
        alpha=1.0,
        card1=_field({1000: 500, 1001: 300, 1002: 200}),
        card2=_field({100: 500, 101: 400, -1: 100}),
        card3=_field({150: 900, 185: 90, -2: 10}),
        card5=_field({226: 800, 224: 150, -3: 50}),
        addr1=_field({300: 600, 310: 300, -4: 100}),
        addr2=_field({87: 800, 60: 80, -5: ADDR2_PLACEHOLDER_COUNT_C, -4: 20}),
    )


def build_frequency_tables() -> Dict[str, FrequencyTable]:
    return {TABLE_A_ID: _make_table_a(), TABLE_B_ID: _make_table_b(), TABLE_C_ID: _make_table_c()}


# ----------------------------------------------------------------------------
# Scenario construction
# ----------------------------------------------------------------------------
@dataclass(frozen=True)
class Scenario:
    name: str
    description: str
    covers: Tuple[str, ...]
    frequency_table_id: str
    transactions: Tuple[Transaction, ...]


_DEFAULT_ENTITY: Dict[str, Optional[int]] = {
    "card1": 1000,
    "card2": 100,
    "card3": 150,
    "card5": 226,
    "addr1": 300,
    "addr2": 87,
}


class _ScenarioBuilder:
    def __init__(self, name: str, description: str, covers: Sequence[str], table_id: str) -> None:
        self.name = name
        self.description = description
        self.covers = tuple(covers)
        self.table_id = table_id
        self._txns: List[Transaction] = []

    def add(self, dt: int, amount: float, **overrides: Optional[int]) -> None:
        unknown = set(overrides) - set(_DEFAULT_ENTITY)
        if unknown:
            raise KeyError(f"unknown entity override(s): {sorted(unknown)}")
        fields: Dict[str, Optional[int]] = dict(_DEFAULT_ENTITY)
        fields.update(overrides)  # an explicit None means "null"
        tid = f"{self.name}-{len(self._txns) + 1:04d}"
        self._txns.append(
            Transaction(transaction_id=tid, transaction_dt=dt, transaction_amt=float(amount), **fields) # type: ignore
        )

    def build(self) -> Scenario:
        return Scenario(self.name, self.description, self.covers, self.table_id, tuple(self._txns))


def _scenario_first_transaction() -> Scenario:
    b = _ScenarioBuilder(
        "first_transaction",
        "Single transaction for a never-seen entity.",
        ["first_transaction", "insufficient_amount_history"],
        TABLE_A_ID,
    )
    b.add(T0, 100.0)
    return b.build()


def _scenario_normal_prior_transaction() -> Scenario:
    b = _ScenarioBuilder(
        "normal_prior_transaction",
        "Same entity, spaced transactions inside the 24h window; z-score becomes sufficient at the 3rd.",
        ["normal_prior_transaction", "insufficient_amount_history"],
        TABLE_A_ID,
    )
    b.add(T0, 50.0)
    b.add(T0 + 600, 60.0)
    b.add(T0 + 1500, 55.0)
    b.add(T0 + 5200, 70.0)  # 3700s after the previous one: outside 1h, inside 24h
    return b.build()


def _scenario_boundary_1h() -> Scenario:
    b = _ScenarioBuilder(
        "boundary_1h",
        "Gaps of exactly 3600, 3601 and 3599 seconds against the inclusive 1h boundary.",
        ["exact_1h_boundary"],
        TABLE_A_ID,
    )
    b.add(T0, 10.0)
    b.add(T0 + 3600, 11.0)          # prior gap == 3600 -> included
    b.add(T0 + 7201, 12.0)          # gaps 3601 / 7201 -> excluded from 1h
    b.add(T0 + 10801, 13.0)         # gap to previous == 3600 -> included
    b.add(T0 + 14400, 14.0)         # gap to previous == 3599 -> included
    return b.build()


def _scenario_boundary_24h() -> Scenario:
    b = _ScenarioBuilder(
        "boundary_24h",
        "Gaps of exactly 86400, 86401 and 86399 seconds; a tie sitting on the 24h boundary; "
        "exercises retention pruning at exactly 86400.",
        ["exact_24h_boundary", "same_timestamp"],
        TABLE_A_ID,
    )
    b.add(T0, 20.0)
    b.add(T0 + 86400, 21.0)             # gap == 86400 -> included
    b.add(T0 + 86400, 22.0)             # tie with previous; first txn still exactly 86400 back
    b.add(T0 + 172801, 23.0)            # 86401 back -> excluded from 24h count
    b.add(T0 + 259200, 24.0)            # 86399 back from previous -> included
    return b.build()


def _scenario_older_than_24h() -> Scenario:
    b = _ScenarioBuilder(
        "older_than_24h",
        "Previous transaction older than 24h: counts drop to 0 but time-since stays unbounded.",
        ["older_than_24h"],
        TABLE_A_ID,
    )
    b.add(T0, 30.0)
    b.add(T0 + 86401, 31.0)
    b.add(T0 + 86401 + 604800, 32.0)
    return b.build()


def _scenario_same_timestamp() -> Scenario:
    b = _ScenarioBuilder(
        "same_timestamp",
        "Runs of equal transaction_dt for one entity: ties are never strict priors of each other; "
        "time-since falls back to the last strictly earlier dt.",
        ["same_timestamp", "insufficient_amount_history"],
        TABLE_A_ID,
    )
    for amount in (100.0, 110.0, 120.0):
        b.add(T0, amount)
    for amount in (130.0, 140.0, 150.0):
        b.add(T0 + 10, amount)
    b.add(T0 + 20, 160.0)
    return b.build()


def _scenario_different_entities() -> Scenario:
    b = _ScenarioBuilder(
        "different_entities",
        "Varying each key component (card1, card2, card3, card5, addr1) yields a fresh entity; "
        "varying addr2 (not part of the key) does not.",
        ["different_entities"],
        TABLE_A_ID,
    )
    b.add(T0 + 0, 10.0)
    b.add(T0 + 1, 20.0, card1=1001)
    b.add(T0 + 2, 21.0, card2=101)
    b.add(T0 + 3, 22.0, card3=185)
    b.add(T0 + 4, 23.0, card5=224)
    b.add(T0 + 5, 24.0, addr1=310)
    b.add(T0 + 6, 12.0, addr2=60)    # same entity as the first transaction
    b.add(T0 + 7, 14.0)              # same entity again
    return b.build()


def _scenario_null_entity_key_components() -> Scenario:
    b = _ScenarioBuilder(
        "null_entity_key_components",
        "Null key components map to locked placeholders (-1,-2,-3,-4) and set the missing flag; "
        "a REAL value equal to a placeholder collides with the null form but does not set the flag.",
        ["null_entity_key_components"],
        TABLE_A_ID,
    )
    b.add(T0 + 0, 10.0, card2=None)
    b.add(T0 + 10, 12.0, card2=CARD2_NULL_PLACEHOLDER)      # real -1: same key, flag False
    b.add(T0 + 20, 14.0, card2=None)
    b.add(T0 + 30, 15.0, card3=None)
    b.add(T0 + 40, 16.0, card3=None)
    b.add(T0 + 50, 17.0, card5=None)
    b.add(T0 + 60, 18.0, addr1=None)
    b.add(T0 + 70, 19.0, card2=None, card3=None, card5=None, addr1=None)
    b.add(T0 + 80, 20.0, card2=None, card3=None, card5=None, addr1=None)
    b.add(
        T0 + 90,
        21.0,
        card2=CARD2_NULL_PLACEHOLDER,
        card3=CARD3_NULL_PLACEHOLDER,
        card5=CARD5_NULL_PLACEHOLDER,
        addr1=ADDR1_NULL_PLACEHOLDER,
    )  # all four real placeholder values: same key as the all-null form, flag False
    return b.build()


def _scenario_zero_variance_simple() -> Scenario:
    b = _ScenarioBuilder(
        "zero_variance_simple",
        "Identical prior amounts -> fallback even with n >= 2; variance returns once a different amount enters.",
        ["zero_variance", "insufficient_amount_history"],
        TABLE_A_ID,
    )
    for i, amount in enumerate((100.0, 100.0, 100.0, 150.0, 100.0)):
        b.add(T0 + 10 * i, amount)
    return b.build()


def _scenario_zero_variance_non_representable() -> Scenario:
    b = _ScenarioBuilder(
        "zero_variance_non_representable",
        "Repeated 0.1 (not exactly representable): sum/n differs from 0.1 by an ulp, so only the exact "
        "min == max test yields the fallback instead of a spurious huge z.",
        ["zero_variance"],
        TABLE_A_ID,
    )
    for i, amount in enumerate((0.1, 0.1, 0.1, 0.1, 0.1, 0.7, 0.1)):
        b.add(T0 + 10 * i, amount)
    return b.build()


def _scenario_insufficient_amount_history() -> Scenario:
    b = _ScenarioBuilder(
        "insufficient_amount_history",
        "n=0, n=1, n=2 priors; plus an entity whose only candidate priors are timestamp ties (n=0) "
        "until a later dt arrives.",
        ["insufficient_amount_history", "same_timestamp"],
        TABLE_A_ID,
    )
    b.add(T0 + 0, 5.0)
    b.add(T0 + 1, 7.0)
    b.add(T0 + 2, 9.0)
    b.add(T0 + 3, 1.0, card1=1002)
    b.add(T0 + 3, 2.0, card1=1002)
    b.add(T0 + 3, 3.0, card1=1002)
    b.add(T0 + 4, 4.0, card1=1002)
    return b.build()


def _rollover_amount(index: int) -> float:
    """Deterministic, non-binary-representable amounts (integer arithmetic then /100.0)."""
    return (1000 + (index * 7919) % 9973) / 100.0


def _scenario_k_hist_rollover() -> Scenario:
    b = _ScenarioBuilder(
        "k_hist_rollover",
        f"One entity: K_HIST={K_HIST} distinct-dt priors fill the window, then older amounts roll off; "
        f"then a run of {_KH_TIE_RUN} equal-dt transactions (retention keeps K_HIST + tie run); then "
        f"{_KH_TAIL} later transactions.",
        ["k_hist_rollover", "same_timestamp"],
        TABLE_A_ID,
    )
    index = 0
    n_distinct = K_HIST + _KH_EXTRA_DISTINCT
    for i in range(n_distinct):
        b.add(T0 + 60 * i, _rollover_amount(index))
        index += 1
    tie_dt = T0 + 60 * n_distinct
    for _ in range(_KH_TIE_RUN):
        b.add(tie_dt, _rollover_amount(index))
        index += 1
    for j in range(1, _KH_TAIL + 1):
        b.add(tie_dt + 60 * j, _rollover_amount(index))
        index += 1
    return b.build()


def _scenario_frequency_edge_cases() -> Scenario:
    b = _ScenarioBuilder(
        "frequency_edge_cases",
        "Table A: all-seen, all-unseen, null addr2 (placeholder -5 absent from the table -> count 0), "
        "and each nullable field's placeholder routing (present vs absent in the table).",
        ["unseen_frequency_values", "missing_addr2", "null_entity_key_components"],
        TABLE_A_ID,
    )
    b.add(T0 + 0, 10.0)
    b.add(T0 + 10, 11.0, card1=9999, card2=9998, card3=9997, card5=9996, addr1=9995, addr2=9994)
    b.add(T0 + 20, 12.0, addr2=None)
    b.add(T0 + 30, 13.0, card2=None)
    b.add(T0 + 40, 14.0, card3=None)
    b.add(T0 + 50, 15.0, card5=None)
    b.add(T0 + 60, 16.0, addr1=None)
    b.add(T0 + 70, 17.0, card2=None, card3=None, card5=None, addr1=None, addr2=None)
    return b.build()


def _scenario_frequency_addr2_placeholder_trap() -> Scenario:
    b = _ScenarioBuilder(
        "frequency_addr2_placeholder_trap",
        "Table B (alpha=0.5, addr2 table contains -1..-4 but not -5): null addr2 must give count 0 (its "
        "placeholder -5 is absent; it must NOT fall back to -1..-4); a real addr2 of -1 or -4 is looked "
        "up as-is; null key fields hit absent placeholders.",
        ["missing_addr2", "unseen_frequency_values", "null_entity_key_components"],
        TABLE_B_ID,
    )
    b.add(T0 + 0, 10.0, addr2=None)
    b.add(T0 + 10, 11.0, addr2=-1)
    b.add(T0 + 20, 12.0, addr2=-4)
    b.add(T0 + 30, 13.0, card2=None, card3=None, card5=None, addr1=None)
    b.add(T0 + 40, 14.0, addr2=60)
    return b.build()


def _scenario_frequency_addr2_null_placeholder_lookup() -> Scenario:
    b = _ScenarioBuilder(
        "frequency_addr2_null_placeholder_lookup",
        "Table C (alpha=1.0, addr2 table contains the contract placeholder -5 with count 100, plus a -4 "
        "trap with count 20): a null addr2 is looked up as -5 and therefore equals a real addr2 of -5; "
        "a real -4 is looked up as-is; a normal value is unaffected; all four nullable key fields null "
        "(present placeholders) together with a null addr2. (feature_contract.md Section C, Revision 1.8)",
        ["missing_addr2", "null_entity_key_components"],
        TABLE_C_ID,
    )
    b.add(T0 + 0, 10.0, addr2=None)
    b.add(T0 + 10, 11.0, addr2=-5)
    b.add(T0 + 20, 12.0, addr2=-4)
    b.add(T0 + 30, 13.0)
    b.add(T0 + 40, 14.0, card2=None, card3=None, card5=None, addr1=None, addr2=None)
    return b.build()


def build_scenarios() -> List[Scenario]:
    return [
        _scenario_first_transaction(),
        _scenario_normal_prior_transaction(),
        _scenario_boundary_1h(),
        _scenario_boundary_24h(),
        _scenario_older_than_24h(),
        _scenario_same_timestamp(),
        _scenario_different_entities(),
        _scenario_null_entity_key_components(),
        _scenario_zero_variance_simple(),
        _scenario_zero_variance_non_representable(),
        _scenario_insufficient_amount_history(),
        _scenario_k_hist_rollover(),
        _scenario_frequency_edge_cases(),
        _scenario_frequency_addr2_placeholder_trap(),
        _scenario_frequency_addr2_null_placeholder_lookup(),
    ]


# ----------------------------------------------------------------------------
# Hand-derived expectations (literal values derived from the C++ source; these
# are NOT produced by the engine). Key: (scenario name, 1-based sequence number).
# ----------------------------------------------------------------------------
def _freq(count: int, n: int, alpha: float, k: int) -> float:
    return (count + alpha) / (n + alpha * k)


def _fa(count: int, k: int) -> float:  # table A: N=1000, alpha=1.0
    return _freq(count, 1000, 1.0, k)


def _fb(count: int, k: int) -> float:  # table B: N=2000, alpha=0.5
    return _freq(count, 2000, 0.5, k)


def _fc(count: int, k: int) -> float:  # table C: N=1000, alpha=1.0
    return _freq(count, 1000, 1.0, k)


_NO_PRIOR: Dict[str, Any] = {
    "txn_count_1h": 0,
    "txn_count_24h": 0,
    "entity_has_prior_txn": False,
    "time_since_entity_last_txn_seconds": -1,
}
_FALLBACK_Z: Dict[str, Any] = {
    "amount_zscore_vs_entity_history": 0.0,
    "entity_amount_history_sufficient": False,
}


def _static_hand_checks() -> Dict[Tuple[str, int], Dict[str, Any]]:
    h: Dict[Tuple[str, int], Dict[str, Any]] = {}

    def put(scenario: str, seq: int, **expected: Any) -> None:
        h[(scenario, seq)] = expected

    def prior(c1h: int, c24h: int, ts: int) -> Dict[str, Any]:
        return {
            "txn_count_1h": c1h,
            "txn_count_24h": c24h,
            "entity_has_prior_txn": True,
            "time_since_entity_last_txn_seconds": ts,
        }

    # first_transaction
    put("first_transaction", 1, entity_key_has_missing_component=False, **_NO_PRIOR, **_FALLBACK_Z)

    # normal_prior_transaction
    put("normal_prior_transaction", 1, **_NO_PRIOR, **_FALLBACK_Z)
    put("normal_prior_transaction", 2, **prior(1, 1, 600), **_FALLBACK_Z)
    put("normal_prior_transaction", 3, **prior(2, 2, 900),
        amount_zscore_vs_entity_history=0.0, entity_amount_history_sufficient=True)
    put("normal_prior_transaction", 4, **prior(0, 3, 3700),
        amount_zscore_vs_entity_history=15.0 / math.sqrt(50.0 / 3.0),
        entity_amount_history_sufficient=True)

    # boundary_1h
    put("boundary_1h", 1, **_NO_PRIOR)
    put("boundary_1h", 2, **prior(1, 1, 3600))
    put("boundary_1h", 3, **prior(0, 2, 3601))
    put("boundary_1h", 4, **prior(1, 3, 3600))
    put("boundary_1h", 5, **prior(1, 4, 3599))

    # boundary_24h
    put("boundary_24h", 1, **_NO_PRIOR)
    put("boundary_24h", 2, **prior(0, 1, 86400), **_FALLBACK_Z)
    put("boundary_24h", 3, **prior(0, 1, 86400), **_FALLBACK_Z)  # tie excluded: only 1 prior amount
    put("boundary_24h", 4, **prior(0, 0, 86401),
        amount_zscore_vs_entity_history=2.0 / math.sqrt(2.0 / 3.0),
        entity_amount_history_sufficient=True)
    put("boundary_24h", 5, **prior(0, 1, 86399))

    # older_than_24h
    put("older_than_24h", 1, **_NO_PRIOR)
    put("older_than_24h", 2, **prior(0, 0, 86401))
    put("older_than_24h", 3, **prior(0, 0, 604800))

    # same_timestamp
    put("same_timestamp", 1, **_NO_PRIOR, **_FALLBACK_Z)
    put("same_timestamp", 2, **_NO_PRIOR, **_FALLBACK_Z)
    put("same_timestamp", 3, **_NO_PRIOR, **_FALLBACK_Z)
    sd3 = math.sqrt(200.0 / 3.0)
    put("same_timestamp", 4, **prior(3, 3, 10),
        amount_zscore_vs_entity_history=20.0 / sd3, entity_amount_history_sufficient=True)
    put("same_timestamp", 5, **prior(3, 3, 10),
        amount_zscore_vs_entity_history=30.0 / sd3, entity_amount_history_sufficient=True)
    put("same_timestamp", 6, **prior(3, 3, 10),
        amount_zscore_vs_entity_history=40.0 / sd3, entity_amount_history_sufficient=True)
    put("same_timestamp", 7, **prior(6, 6, 10),
        amount_zscore_vs_entity_history=35.0 / math.sqrt(1750.0 / 6.0),
        entity_amount_history_sufficient=True)

    # different_entities
    put("different_entities", 1, **_NO_PRIOR)
    for seq in (2, 3, 4, 5, 6):
        put("different_entities", seq, **_NO_PRIOR, **_FALLBACK_Z)
    put("different_entities", 7, entity_key_has_missing_component=False,
        **prior(1, 1, 6), **_FALLBACK_Z)  # addr2 is not in the key
    put("different_entities", 8, **prior(2, 2, 1),
        amount_zscore_vs_entity_history=3.0, entity_amount_history_sufficient=True)

    # null_entity_key_components
    s = "null_entity_key_components"
    put(s, 1, entity_key_has_missing_component=True, **_NO_PRIOR)
    put(s, 2, entity_key_has_missing_component=False, **prior(1, 1, 10), **_FALLBACK_Z)
    put(s, 3, entity_key_has_missing_component=True, **prior(2, 2, 10),
        amount_zscore_vs_entity_history=3.0, entity_amount_history_sufficient=True)
    put(s, 4, entity_key_has_missing_component=True, **_NO_PRIOR)
    put(s, 5, entity_key_has_missing_component=True, **prior(1, 1, 10))
    put(s, 6, entity_key_has_missing_component=True, **_NO_PRIOR)
    put(s, 7, entity_key_has_missing_component=True, **_NO_PRIOR)
    put(s, 8, entity_key_has_missing_component=True, **_NO_PRIOR)
    put(s, 9, entity_key_has_missing_component=True, **prior(1, 1, 10))
    put(s, 10, entity_key_has_missing_component=False, **prior(2, 2, 10),
        amount_zscore_vs_entity_history=3.0, entity_amount_history_sufficient=True)

    # zero_variance_simple
    s = "zero_variance_simple"
    put(s, 1, **_FALLBACK_Z)
    put(s, 2, **_FALLBACK_Z)
    put(s, 3, **_FALLBACK_Z)  # [100, 100]: n=2 but min == max
    put(s, 4, **_FALLBACK_Z)  # [100, 100, 100]
    put(s, 5, amount_zscore_vs_entity_history=-12.5 / math.sqrt(468.75),
        entity_amount_history_sufficient=True)

    # zero_variance_non_representable
    s = "zero_variance_non_representable"
    for seq in (1, 2, 3, 4, 5, 6):
        put(s, seq, **_FALLBACK_Z)
    put(s, 7, entity_amount_history_sufficient=True)

    # insufficient_amount_history
    s = "insufficient_amount_history"
    put(s, 1, **_FALLBACK_Z)
    put(s, 2, **_FALLBACK_Z)
    put(s, 3, amount_zscore_vs_entity_history=3.0, entity_amount_history_sufficient=True)
    put(s, 4, **_NO_PRIOR, **_FALLBACK_Z)
    put(s, 5, **_NO_PRIOR, **_FALLBACK_Z)  # tie with seq 4
    put(s, 6, **_NO_PRIOR, **_FALLBACK_Z)  # tie run
    put(s, 7, **prior(3, 3, 1),
        amount_zscore_vs_entity_history=2.0 / math.sqrt(2.0 / 3.0),
        entity_amount_history_sufficient=True)

    # frequency_edge_cases (table A)
    s = "frequency_edge_cases"
    put(s, 1, frequency_table_version="freq_parity_A_v1",
        freq_card1=_fa(400, 5), freq_card2=_fa(500, 4), freq_card3=_fa(900, 3),
        freq_card5=_fa(700, 4), freq_addr1=_fa(400, 4), freq_addr2=_fa(950, 3))
    put(s, 2, freq_card1=_fa(0, 5), freq_card2=_fa(0, 4), freq_card3=_fa(0, 3),
        freq_card5=_fa(0, 4), freq_addr1=_fa(0, 4), freq_addr2=_fa(0, 3))
    put(s, 3, entity_key_has_missing_component=False,
        freq_card1=_fa(400, 5), freq_addr2=_fa(0, 3))
    put(s, 4, entity_key_has_missing_component=True, freq_card2=_fa(50, 4))
    put(s, 5, entity_key_has_missing_component=True, freq_card3=_fa(0, 3))
    put(s, 6, entity_key_has_missing_component=True, freq_card5=_fa(10, 4))
    put(s, 7, entity_key_has_missing_component=True, freq_addr1=_fa(100, 4))
    put(s, 8, entity_key_has_missing_component=True,
        freq_card1=_fa(400, 5), freq_card2=_fa(50, 4), freq_card3=_fa(0, 3),
        freq_card5=_fa(10, 4), freq_addr1=_fa(100, 4), freq_addr2=_fa(0, 3))

    # frequency_addr2_placeholder_trap (table B)
    s = "frequency_addr2_placeholder_trap"
    put(s, 1, freq_addr2=_fb(0, 6))
    put(s, 2, freq_addr2=_fb(70, 6))
    put(s, 3, freq_addr2=_fb(30, 6))
    put(s, 4, entity_key_has_missing_component=True, freq_card2=_fb(0, 3),
        freq_card3=_fb(0, 2), freq_card5=_fb(0, 2), freq_addr1=_fb(0, 3))
    put(s, 5, frequency_table_version="freq_parity_B_v1", freq_addr2=_fb(100, 6))

    # frequency_addr2_null_placeholder_lookup (table C: N=1000, alpha=1.0; K=3 except addr2 K=4)
    # value = (count + 1) / (1000 + K), derived by hand from the table literals in _make_table_c.
    s = "frequency_addr2_null_placeholder_lookup"
    put(s, 1, frequency_table_version="freq_parity_C_v1",
        freq_card1=_fc(500, 3), freq_card2=_fc(500, 3), freq_card3=_fc(900, 3),
        freq_card5=_fc(800, 3), freq_addr1=_fc(600, 3),
        freq_addr2=101.0 / 1004.0)            # null addr2 -> count(-5) = 100
    put(s, 2, freq_addr2=101.0 / 1004.0)      # real -5: same entry, same value
    put(s, 3, freq_addr2=21.0 / 1004.0)       # real -4: count 20 (null must not have used this)
    put(s, 4, freq_addr2=801.0 / 1004.0)      # real 87: count 800
    put(s, 5, entity_key_has_missing_component=True,
        freq_card2=101.0 / 1003.0, freq_card3=11.0 / 1003.0, freq_card5=51.0 / 1003.0,
        freq_addr1=101.0 / 1003.0, freq_addr2=101.0 / 1004.0)
    return h


def _k_hist_hand_checks(scenario: Scenario) -> Dict[Tuple[str, int], Dict[str, Any]]:
    """Window selection for the rollover scenario, derived from the stated C++ rules
    (priors = last K_HIST strictly earlier amounts) via plain list slicing."""
    amounts = [t.transaction_amt for t in scenario.transactions]
    n_distinct = K_HIST + _KH_EXTRA_DISTINCT
    tie_end = n_distinct + _KH_TIE_RUN
    probes = [
        K_HIST - 1, K_HIST, K_HIST + 1,                 # window filling / first roll-off
        n_distinct - 1, n_distinct, n_distinct + 3,     # last distinct, first tie, mid tie run
        tie_end - 1,                                     # last tie
        tie_end, tie_end + 1, tie_end + 2,               # after the tie run
    ]
    out: Dict[Tuple[str, int], Dict[str, Any]] = {}
    for idx in probes:
        prior_end = n_distinct if n_distinct <= idx < tie_end else idx
        lo = max(0, prior_end - K_HIST)
        z = compute_amount_zscore_from_priors(amounts[lo:prior_end], amounts[idx])
        out[(scenario.name, idx + 1)] = {
            "entity_has_prior_txn": True,
            "time_since_entity_last_txn_seconds": 60,
            "txn_count_24h": prior_end,   # whole scenario spans < 24h
            "entity_amount_history_sufficient": z.history_sufficient,
            "amount_zscore_vs_entity_history": z.zscore,
        }
    out[(scenario.name, K_HIST + 1)]["txn_count_1h"] = 60  # 60s spacing -> 60 priors in 3600s
    return out


def build_hand_checks(scenarios: Sequence[Scenario]) -> Dict[Tuple[str, int], Dict[str, Any]]:
    checks = _static_hand_checks()
    for scenario in scenarios:
        if scenario.name == "k_hist_rollover":
            checks.update(_k_hist_hand_checks(scenario))
    return checks


def _matches(actual: Any, expected: Any) -> bool:
    if isinstance(expected, bool):
        return isinstance(actual, bool) and actual == expected
    if isinstance(expected, float):
        if not isinstance(actual, float):
            return False
        if expected == 0.0:
            return actual == 0.0
        return math.isclose(actual, expected, rel_tol=1e-12, abs_tol=1e-15)
    return type(actual) is type(expected) and actual == expected


def verify_hand_checks(
    checks: Dict[Tuple[str, int], Dict[str, Any]],
    results: Dict[str, List[Dict[str, Any]]],
) -> None:
    failures: List[str] = []
    for (scenario, seq), expected in sorted(checks.items()):
        vectors = results.get(scenario)
        if vectors is None or not (1 <= seq <= len(vectors)):
            failures.append(f"{scenario}#{seq}: no such transaction")
            continue
        actual_vec = vectors[seq - 1]
        for name, want in expected.items():
            got = actual_vec[name]
            if not _matches(got, want):
                failures.append(f"{scenario}#{seq}.{name}: engine={got!r} hand-derived={want!r}")
    if failures:
        raise AssertionError(
            "Hand-derived check(s) disagree with the Python reference engine "
            "(engine bug OR mistaken hand derivation -- investigate before using any vectors):\n  "
            + "\n  ".join(failures)
        )


# ----------------------------------------------------------------------------
# Validation, document assembly, output
# ----------------------------------------------------------------------------
def validate_scenarios(scenarios: Sequence[Scenario], tables: Dict[str, FrequencyTable]) -> None:
    names = [s.name for s in scenarios]
    if len(set(names)) != len(names):
        raise ValueError("duplicate scenario names")
    covered = set()
    for s in scenarios:
        if s.frequency_table_id not in tables:
            raise ValueError(f"{s.name}: unknown frequency table {s.frequency_table_id}")
        ids = [t.transaction_id for t in s.transactions]
        if len(set(ids)) != len(ids):
            raise ValueError(f"{s.name}: duplicate transaction ids")
        # V1 assumption: transaction_dt nondecreasing across the WHOLE scenario.
        dts = [t.transaction_dt for t in s.transactions]
        if any(b < a for a, b in zip(dts, dts[1:])):
            raise ValueError(f"{s.name}: transaction_dt is not globally nondecreasing")
        covered.update(s.covers)
    missing = [tag for tag in REQUIRED_COVERAGE if tag not in covered]
    if missing:
        raise ValueError(f"required adversarial categories not covered: {missing}")


def build_document() -> Dict[str, Any]:
    tables = build_frequency_tables()
    scenarios = build_scenarios()
    validate_scenarios(scenarios, tables)

    results: Dict[str, List[Dict[str, Any]]] = {}
    scenario_docs: List[Dict[str, Any]] = []
    for s in scenarios:
        vectors: List[FeatureVector] = run_sequence(tables[s.frequency_table_id], s.transactions)
        expected_dicts = [v.as_dict() for v in vectors]
        for d in expected_dicts:
            if set(d) != set(FEATURE_FIELD_KINDS):
                raise AssertionError("FeatureVector fields drifted from FEATURE_FIELD_KINDS")
        results[s.name] = expected_dicts
        scenario_docs.append(
            {
                "name": s.name,
                "description": s.description,
                "covers": list(s.covers),
                "frequency_table_id": s.frequency_table_id,
                "transactions": [
                    {"input": asdict(t), "expected": e}
                    for t, e in zip(s.transactions, expected_dicts)
                ],
            }
        )

    verify_hand_checks(build_hand_checks(scenarios), results)

    return {
        "schema_version": SCHEMA_VERSION,
        "generated_by": "experiments/amount_zscore/generate_parity_vectors.py",
        "expected_values_source": "reference.feature_reference_engine (Python reference engine)",
        "processing_rule": (
            "Each scenario starts with empty history. Transactions are processed in listed order; "
            "for each one all features are computed first, then the transaction is recorded into "
            "both history stores exactly once."
        ),
        "contract_constants": {
            "k_hist": K_HIST,
            "max_retained_window_seconds": MAX_RETAINED_WINDOW_SECONDS,
            "window_1h_seconds": WINDOW_1H_SECONDS,
            "window_24h_seconds": WINDOW_24H_SECONDS,
            "null_placeholders": {
                "card2": CARD2_NULL_PLACEHOLDER,
                "card3": CARD3_NULL_PLACEHOLDER,
                "card5": CARD5_NULL_PLACEHOLDER,
                "addr1": ADDR1_NULL_PLACEHOLDER,
            },
        },
        "feature_field_kinds": FEATURE_FIELD_KINDS,
        "frequency_tables": {tid: t.as_dict() for tid, t in tables.items()},
        "scenarios": scenario_docs,
    }


def write_document(document: Dict[str, Any], output: Path) -> None:
    payload = json.dumps(document, indent=2, allow_nan=False) + "\n"  # NaN/inf would raise
    output.parent.mkdir(parents=True, exist_ok=True)
    with open(output, "w", encoding="utf-8", newline="\n") as handle:
        handle.write(payload)


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0]) # type: ignore
    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_OUTPUT,
        help=f"output JSON path (default: {DEFAULT_OUTPUT})",
    )
    args = parser.parse_args(argv)

    document = build_document()
    write_document(document, args.output)

    n_scenarios = len(document["scenarios"])
    n_txns = sum(len(s["transactions"]) for s in document["scenarios"])
    print(f"wrote {args.output} ({n_scenarios} scenarios, {n_txns} transactions)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())