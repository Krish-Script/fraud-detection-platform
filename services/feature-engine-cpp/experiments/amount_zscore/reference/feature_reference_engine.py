"""Python reference engine mirroring the authoritative C++ behavioral feature engine.

Source of truth: the C++ snapshot (proxy_entity_key, entity_history_manager,
entity_amount_history, txn_count_recent_window, time_since_entity_last_txn,
amount_zscore_vs_entity_history, frequency_encoding, frequency_table_provider,
feature_vector). Nothing here is "improved"; where C++ only assert()s
(debug-only; undefined/silently wrong under NDEBUG), this module raises
ValueError/TypeError instead so a bad input can never yield a golden vector.
Such inputs are outside the V1 contract and never appear in generated vectors.

Standard library only. Float arithmetic uses explicit sequential loops on
purpose: sum() is NOT used, because Python >= 3.12 sum() applies compensated
summation to floats, which would diverge from the C++ plain sequential sum.

Public API (deterministic, no I/O, no clock, no randomness):
    Transaction, FeatureVector, FrequencyTable, FieldFrequencyTable,
    FeatureReferenceEngine (compute_features / record_transaction /
    process_transaction), run_sequence, plus the building blocks that mirror
    the C++ classes one-to-one.
"""
from __future__ import annotations

import bisect
import math
from collections import deque
from dataclasses import asdict, dataclass, field
from enum import Enum
from typing import Deque, Dict, List, Mapping, NamedTuple, Optional, Sequence

__all__ = [
    "ADDR1_NULL_PLACEHOLDER",
    "ADDR2_NULL_PLACEHOLDER",
    "CARD2_NULL_PLACEHOLDER",
    "CARD3_NULL_PLACEHOLDER",
    "CARD5_NULL_PLACEHOLDER",
    "K_HIST",
    "MAX_RETAINED_WINDOW_SECONDS",
    "WINDOW_1H_SECONDS",
    "WINDOW_24H_SECONDS",
    "AmountZscoreResult",
    "EntityAmountHistory",
    "EntityHistoryManager",
    "FeatureReferenceEngine",
    "FeatureVector",
    "FieldFrequencyTable",
    "FrequencyEncodingFeature",
    "FrequencyField",
    "FrequencyTable",
    "PriorTransactionInfo",
    "ProxyEntityKey",
    "ProxyEntityKeyResult",
    "TimeSinceEntityLastTxnFeature",
    "TimeSinceResult",
    "Transaction",
    "TxnCountRecentWindowFeature",
    "build_proxy_entity_key",
    "compute_amount_zscore_from_priors",
    "compute_amount_zscore_vs_entity_history",
    "run_sequence",
]

# ----------------------------------------------------------------------------
# Constants (C++: proxy_entity_key.hpp, entity_history_manager.hpp,
# entity_amount_history.hpp)
# ----------------------------------------------------------------------------
CARD2_NULL_PLACEHOLDER = -1
CARD3_NULL_PLACEHOLDER = -2
CARD5_NULL_PLACEHOLDER = -3
ADDR1_NULL_PLACEHOLDER = -4
# addr2 placeholder: frequency encoding ONLY (feature_contract.md Section C, Revision 1.8).
# It is not part of the composite entity key (build_proxy_entity_key never uses it).
ADDR2_NULL_PLACEHOLDER = -5

MAX_RETAINED_WINDOW_SECONDS = 86400  # EntityHistoryManager::kMaxRetainedWindowSeconds
K_HIST = 500                         # EntityAmountHistory::kHist
# 1h / 24h windows: values stated in the TxnCountRecentWindowFeature header comment.
WINDOW_1H_SECONDS = 3600
WINDOW_24H_SECONDS = 86400

_INT32_MIN = -(2 ** 31)
_INT32_MAX = 2 ** 31 - 1
_INT64_MIN = -(2 ** 63)
_INT64_MAX = 2 ** 63 - 1


def _check_int(name: str, value: object, lo: int, hi: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an int, got {type(value).__name__}")
    if not (lo <= value <= hi):
        raise ValueError(f"{name}={value} outside [{lo}, {hi}]")
    return value


def _check_finite_number(name: str, value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{name} must be a real number, got {type(value).__name__}")
    out = float(value)
    if not math.isfinite(out):
        raise ValueError(f"{name} must be finite, got {value!r}")
    return out


# ----------------------------------------------------------------------------
# ProxyEntityKey (C++: proxy_entity_key.hpp/.cpp)
# ----------------------------------------------------------------------------
class ProxyEntityKey(NamedTuple):
    """Hashable; equality is component-wise (mirrors operator==)."""

    card1: int
    card2: int  # real value or CARD2_NULL_PLACEHOLDER
    card3: int  # real value or CARD3_NULL_PLACEHOLDER
    card5: int  # real value or CARD5_NULL_PLACEHOLDER
    addr1: int  # real value or ADDR1_NULL_PLACEHOLDER


class ProxyEntityKeyResult(NamedTuple):
    key: ProxyEntityKey
    has_missing_component: bool


def build_proxy_entity_key(
    card1: int,
    card2: Optional[int],
    card3: Optional[int],
    card5: Optional[int],
    addr1: Optional[int],
) -> ProxyEntityKeyResult:
    """card1 is required. Null (None) nullable components are replaced by their
    locked placeholder (std::optional::value_or semantics: ONLY None is replaced;
    a real value equal to a placeholder, or 0, is kept as-is and therefore
    collides with the null form of that field -- mirrored, not fixed).
    has_missing_component is True iff any of the four nullable components is None.
    addr2 is not part of the key."""
    _check_int("card1", card1, _INT32_MIN, _INT32_MAX)
    for name, value in (("card2", card2), ("card3", card3), ("card5", card5), ("addr1", addr1)):
        if value is not None:
            _check_int(name, value, _INT32_MIN, _INT32_MAX)
    key = ProxyEntityKey(
        card1,
        CARD2_NULL_PLACEHOLDER if card2 is None else card2,
        CARD3_NULL_PLACEHOLDER if card3 is None else card3,
        CARD5_NULL_PLACEHOLDER if card5 is None else card5,
        ADDR1_NULL_PLACEHOLDER if addr1 is None else addr1,
    )
    has_missing = card2 is None or card3 is None or card5 is None or addr1 is None
    return ProxyEntityKeyResult(key, has_missing)


# ----------------------------------------------------------------------------
# EntityHistoryManager (C++: entity_history_manager.hpp/.cpp) -- time-based store
# ----------------------------------------------------------------------------
class PriorTransactionInfo(NamedTuple):
    has_prior: bool = False
    time_since_seconds: int = -1


@dataclass
class _EntityHistory:
    # Ascending; pruned so that (latest recorded dt - front) <= 86400.
    recent_window: Deque[int] = field(default_factory=deque)
    # Unpruned O(1) state backing mostRecentPrior.
    latest_dt: Optional[int] = None
    second_latest_distinct_dt: Optional[int] = None


class EntityHistoryManager:
    def __init__(self) -> None:
        self._history: Dict[ProxyEntityKey, _EntityHistory] = {}

    def count_within_window(
        self, key: ProxyEntityKey, transaction_dt: int, window_seconds: int
    ) -> int:
        """Count of same-entity entries with prior_dt < transaction_dt (strict) and
        transaction_dt - prior_dt <= window_seconds (inclusive boundary).
        C++ assert: 0 < window_seconds <= 86400 (raised here)."""
        if not (0 < window_seconds <= MAX_RETAINED_WINDOW_SECONDS):
            raise ValueError(
                f"window_seconds must be in (0, {MAX_RETAINED_WINDOW_SECONDS}], got {window_seconds}"
            )
        hist = self._history.get(key)
        if hist is None:
            return 0
        recent = hist.recent_window
        upper = bisect.bisect_left(recent, transaction_dt)  # first entry >= T (excludes ties)
        threshold = transaction_dt - window_seconds
        lower = bisect.bisect_left(recent, threshold, 0, upper)  # first entry >= T - window
        return upper - lower

    def most_recent_prior(self, key: ProxyEntityKey, transaction_dt: int) -> PriorTransactionInfo:
        """Single most recent strictly-prior same-entity transaction, NO window bound."""
        hist = self._history.get(key)
        if hist is None or hist.latest_dt is None:
            return PriorTransactionInfo()
        if hist.latest_dt < transaction_dt:
            return PriorTransactionInfo(True, transaction_dt - hist.latest_dt)
        if hist.latest_dt == transaction_dt and hist.second_latest_distinct_dt is not None:
            # latest ties the query: skip the tie run, use the last strictly-earlier dt.
            return PriorTransactionInfo(True, transaction_dt - hist.second_latest_distinct_dt)
        # latest_dt > transaction_dt (out of order) or tie with no earlier distinct dt.
        return PriorTransactionInfo()

    def record_transaction(self, key: ProxyEntityKey, transaction_dt: int) -> None:
        """C++ assert: transaction_dt >= latest_dt for this entity (raised here,
        before any mutation)."""
        _check_int("transaction_dt", transaction_dt, _INT64_MIN, _INT64_MAX)
        existing = self._history.get(key)
        if (
            existing is not None
            and existing.latest_dt is not None
            and transaction_dt < existing.latest_dt
        ):
            raise ValueError(
                f"V1 requires nondecreasing transaction_dt per entity: "
                f"{transaction_dt} < latest {existing.latest_dt} for {key}"
            )
        hist = self._history.setdefault(key, _EntityHistory())
        if hist.latest_dt is not None and hist.latest_dt < transaction_dt:
            hist.second_latest_distinct_dt = hist.latest_dt
        hist.latest_dt = transaction_dt
        hist.recent_window.append(transaction_dt)
        while (
            hist.recent_window
            and (transaction_dt - hist.recent_window[0]) > MAX_RETAINED_WINDOW_SECONDS
        ):
            hist.recent_window.popleft()


# ----------------------------------------------------------------------------
# EntityAmountHistory (C++: entity_amount_history.hpp/.cpp) -- count-based store
# ----------------------------------------------------------------------------
class _Entry(NamedTuple):
    dt: int
    amount: float


@dataclass
class _EntityAmounts:
    entries: Deque[_Entry] = field(default_factory=deque)
    trailing_tie_count: int = 0


class EntityAmountHistory:
    def __init__(self) -> None:
        self._history: Dict[ProxyEntityKey, _EntityAmounts] = {}

    def prior_amounts(self, key: ProxyEntityKey, transaction_dt: int) -> List[float]:
        """Amounts of same-entity entries with dt < transaction_dt (strict), capped
        to the K_HIST most recently recorded of them, OLDEST FIRST."""
        hist = self._history.get(key)
        if hist is None:
            return []
        entries = hist.entries
        end = len(entries)
        while end > 0 and entries[end - 1].dt >= transaction_dt:  # skip ties / later
            end -= 1
        n = min(end, K_HIST)
        return [entries[i].amount for i in range(end - n, end)]

    def record_transaction(self, key: ProxyEntityKey, transaction_dt: int, amount: float) -> None:
        """C++ asserts: amount finite; transaction_dt >= back().dt (raised here,
        before any mutation)."""
        _check_int("transaction_dt", transaction_dt, _INT64_MIN, _INT64_MAX)
        amount = _check_finite_number("amount", amount)
        existing = self._history.get(key)
        if existing is not None and existing.entries and transaction_dt < existing.entries[-1].dt:
            raise ValueError(
                f"V1 requires nondecreasing transaction_dt per entity: "
                f"{transaction_dt} < latest {existing.entries[-1].dt} for {key}"
            )
        h = self._history.setdefault(key, _EntityAmounts())
        if h.entries and h.entries[-1].dt == transaction_dt:
            h.trailing_tie_count += 1
        else:
            h.trailing_tie_count = 1
        h.entries.append(_Entry(transaction_dt, amount))
        # Retain K_HIST entries PLUS the trailing equal-dt run.
        while len(h.entries) > K_HIST + h.trailing_tie_count:
            h.entries.popleft()


# ----------------------------------------------------------------------------
# txn_count_1h / txn_count_24h and time-since features
# (C++: txn_count_recent_window, time_since_entity_last_txn)
# ----------------------------------------------------------------------------
class TxnCountRecentWindowFeature:
    def __init__(self, window_seconds: int) -> None:
        self._window_seconds = window_seconds

    @property
    def window_seconds(self) -> int:
        return self._window_seconds

    def compute(
        self, history: EntityHistoryManager, key: ProxyEntityKey, transaction_dt: int
    ) -> int:
        return history.count_within_window(key, transaction_dt, self._window_seconds)


class TimeSinceResult(NamedTuple):
    entity_has_prior_txn: bool = False
    time_since_entity_last_txn_seconds: int = -1


class TimeSinceEntityLastTxnFeature:
    def compute(
        self, history: EntityHistoryManager, key: ProxyEntityKey, transaction_dt: int
    ) -> TimeSinceResult:
        info = history.most_recent_prior(key, transaction_dt)
        return TimeSinceResult(info.has_prior, info.time_since_seconds)


# ----------------------------------------------------------------------------
# amount_zscore_vs_entity_history (C++: amount_zscore_vs_entity_history.cpp)
# ----------------------------------------------------------------------------
class AmountZscoreResult(NamedTuple):
    zscore: float = 0.0
    history_sufficient: bool = False


def compute_amount_zscore_from_priors(
    prior_amounts: Sequence[float], current_amount: float
) -> AmountZscoreResult:
    """Population std (ddof=0), sequential two-pass IEEE-754 arithmetic.
    Fallback (0.0, False): fewer than 2 priors; exact min == max (no epsilon);
    or computed std not strictly positive (underflow-only guard)."""
    current_amount = _check_finite_number("current_amount", current_amount)
    if len(prior_amounts) > K_HIST:
        raise ValueError("caller must pass the capped prior set (<= K_HIST values)")

    n = len(prior_amounts)
    if n < 2:
        return AmountZscoreResult()

    min_v = prior_amounts[0]
    max_v = prior_amounts[0]
    for x in prior_amounts:
        _check_finite_number("prior amount", x)
        if x < min_v:
            min_v = x
        if x > max_v:
            max_v = x
    if min_v == max_v:
        return AmountZscoreResult()  # exact zero-variance test

    count = float(n)
    total = 0.0
    for x in prior_amounts:  # explicit loop: do not use sum() (see module docstring)
        total += x
    mean = total / count

    squared_dev = 0.0
    for x in prior_amounts:
        d = x - mean
        squared_dev += d * d
    pop_std = math.sqrt(squared_dev / count)  # ddof = 0

    if not (pop_std > 0.0):
        return AmountZscoreResult()

    return AmountZscoreResult((current_amount - mean) / pop_std, True)


def compute_amount_zscore_vs_entity_history(
    history: EntityAmountHistory,
    key: ProxyEntityKey,
    transaction_dt: int,
    current_amount: float,
) -> AmountZscoreResult:
    return compute_amount_zscore_from_priors(
        history.prior_amounts(key, transaction_dt), current_amount
    )


# ----------------------------------------------------------------------------
# Frequency encoding (C++: frequency_table_provider, frequency_encoding)
# ----------------------------------------------------------------------------
class FrequencyField(Enum):
    CARD1 = "card1"
    CARD2 = "card2"
    CARD3 = "card3"
    CARD5 = "card5"
    ADDR1 = "addr1"
    ADDR2 = "addr2"


@dataclass(frozen=True)
class FieldFrequencyTable:
    k: int                      # distinct levels observed in TRAIN (supplied, not derived)
    counts: Mapping[int, int]   # value -> TRAIN count

    def __post_init__(self) -> None:
        _check_int("k", self.k, _INT32_MIN, _INT32_MAX)
        for value, count in self.counts.items():
            _check_int("frequency value", value, _INT32_MIN, _INT32_MAX)
            _check_int("frequency count", count, _INT64_MIN, _INT64_MAX)


class FrequencyTable:
    """Mirrors FrequencyTableProvider: pure in-memory store, no loading logic."""

    def __init__(
        self,
        *,
        frequency_table_version: str,
        n_train_rows: int,
        alpha: float,
        card1: FieldFrequencyTable,
        card2: FieldFrequencyTable,
        card3: FieldFrequencyTable,
        card5: FieldFrequencyTable,
        addr1: FieldFrequencyTable,
        addr2: FieldFrequencyTable,
    ) -> None:
        if not isinstance(frequency_table_version, str):
            raise TypeError("frequency_table_version must be a str")
        self._version = frequency_table_version
        self._n = _check_int("n_train_rows", n_train_rows, _INT64_MIN, _INT64_MAX)
        self._alpha = _check_finite_number("alpha", alpha)
        self._tables: Dict[FrequencyField, FieldFrequencyTable] = {
            FrequencyField.CARD1: card1,
            FrequencyField.CARD2: card2,
            FrequencyField.CARD3: card3,
            FrequencyField.CARD5: card5,
            FrequencyField.ADDR1: addr1,
            FrequencyField.ADDR2: addr2,
        }

    @property
    def frequency_table_version(self) -> str:
        return self._version

    @property
    def n(self) -> int:
        return self._n

    @property
    def alpha(self) -> float:
        return self._alpha

    def k(self, field_: FrequencyField) -> int:
        return self._tables[field_].k

    def count(self, field_: FrequencyField, value: int) -> int:
        """0 if value is unseen (including a placeholder with zero TRAIN occurrences)."""
        return self._tables[field_].counts.get(value, 0)

    def as_dict(self) -> Dict[str, object]:
        """Deterministic, JSON-ready view (counts as sorted [value, count] pairs)."""
        return {
            "frequency_table_version": self._version,
            "n_train_rows": self._n,
            "alpha": self._alpha,
            "fields": {
                f.value: {
                    "k": t.k,
                    "counts": [[v, c] for v, c in sorted(t.counts.items())],
                }
                for f, t in self._tables.items()
            },
        }


def _null_placeholder_for(field_: FrequencyField) -> Optional[int]:
    if field_ is FrequencyField.CARD2:
        return CARD2_NULL_PLACEHOLDER
    if field_ is FrequencyField.CARD3:
        return CARD3_NULL_PLACEHOLDER
    if field_ is FrequencyField.CARD5:
        return CARD5_NULL_PLACEHOLDER
    if field_ is FrequencyField.ADDR1:
        return ADDR1_NULL_PLACEHOLDER
    if field_ is FrequencyField.ADDR2:
        return ADDR2_NULL_PLACEHOLDER
    return None  # CARD1 only: required/non-null, no placeholder


class FrequencyEncodingFeature:
    """(count(v) + alpha) / (N + alpha * K). A None value routes to the field's
    locked placeholder (card2 -1, card3 -2, card5 -3, addr1 -4, addr2 -5) and the
    count is looked up like any other vocabulary entry (count 0 if the table has no
    such entry). card1 has no placeholder, so None means count = 0 without a lookup."""

    def __init__(self, field_: FrequencyField) -> None:
        self._field = field_

    @property
    def field(self) -> FrequencyField:
        return self._field

    def compute(self, table: FrequencyTable, value: Optional[int]) -> float:
        observed_count = 0
        if value is not None:
            _check_int("frequency value", value, _INT32_MIN, _INT32_MAX)
            observed_count = table.count(self._field, value)
        else:
            placeholder = _null_placeholder_for(self._field)
            if placeholder is not None:
                observed_count = table.count(self._field, placeholder)
        n = float(table.n)
        alpha = table.alpha
        k = float(table.k(self._field))
        denominator = n + alpha * k
        if denominator == 0.0:
            raise ValueError("frequency denominator (N + alpha*K) is zero")
        return (float(observed_count) + alpha) / denominator


# ----------------------------------------------------------------------------
# DTOs (C++: feature_vector.hpp) and the composing engine
# ----------------------------------------------------------------------------
@dataclass(frozen=True)
class Transaction:
    transaction_id: str
    transaction_dt: int
    transaction_amt: float
    card1: int
    card2: Optional[int] = None
    card3: Optional[int] = None
    card5: Optional[int] = None
    addr1: Optional[int] = None
    addr2: Optional[int] = None


@dataclass(frozen=True)
class FeatureVector:
    """Field order mirrors C++ FeatureVector."""

    transaction_id: str
    transaction_dt: int
    entity_key_has_missing_component: bool
    txn_count_1h: int
    txn_count_24h: int
    entity_has_prior_txn: bool
    time_since_entity_last_txn_seconds: int
    frequency_table_version: str
    freq_card1: float
    freq_card2: float
    freq_card3: float
    freq_card5: float
    freq_addr1: float
    freq_addr2: float
    amount_zscore_vs_entity_history: float
    entity_amount_history_sufficient: bool

    def as_dict(self) -> Dict[str, object]:
        return asdict(self)


def _validate_transaction(txn: Transaction) -> None:
    if not isinstance(txn.transaction_id, str):
        raise TypeError("transaction_id must be a str")
    _check_int("transaction_dt", txn.transaction_dt, _INT64_MIN, _INT64_MAX)
    _check_finite_number("transaction_amt", txn.transaction_amt)
    if txn.addr2 is not None:
        _check_int("addr2", txn.addr2, _INT32_MIN, _INT32_MAX)
    # card1/card2/card3/card5/addr1 are validated by build_proxy_entity_key.


class FeatureReferenceEngine:
    """One engine instance == one fresh set of history stores.

    Per-transaction contract (C++ header caller contract): compute every feature
    (pure reads) FIRST, then record into BOTH stores exactly once. process_transaction
    does exactly that."""

    def __init__(self, frequency_table: FrequencyTable) -> None:
        self._table = frequency_table
        self._history = EntityHistoryManager()
        self._amount_history = EntityAmountHistory()
        self._count_1h = TxnCountRecentWindowFeature(WINDOW_1H_SECONDS)
        self._count_24h = TxnCountRecentWindowFeature(WINDOW_24H_SECONDS)
        self._time_since = TimeSinceEntityLastTxnFeature()
        self._freq = {f: FrequencyEncodingFeature(f) for f in FrequencyField}

    def compute_features(self, txn: Transaction) -> FeatureVector:
        """Pure read: never mutates engine state."""
        _validate_transaction(txn)
        key_result = build_proxy_entity_key(txn.card1, txn.card2, txn.card3, txn.card5, txn.addr1)
        key = key_result.key
        dt = txn.transaction_dt
        since = self._time_since.compute(self._history, key, dt)
        z = compute_amount_zscore_vs_entity_history(
            self._amount_history, key, dt, txn.transaction_amt
        )
        t = self._table
        f = self._freq
        return FeatureVector(
            transaction_id=txn.transaction_id,
            transaction_dt=dt,
            entity_key_has_missing_component=key_result.has_missing_component,
            txn_count_1h=self._count_1h.compute(self._history, key, dt),
            txn_count_24h=self._count_24h.compute(self._history, key, dt),
            entity_has_prior_txn=since.entity_has_prior_txn,
            time_since_entity_last_txn_seconds=since.time_since_entity_last_txn_seconds,
            frequency_table_version=t.frequency_table_version,
            freq_card1=f[FrequencyField.CARD1].compute(t, txn.card1),
            freq_card2=f[FrequencyField.CARD2].compute(t, txn.card2),
            freq_card3=f[FrequencyField.CARD3].compute(t, txn.card3),
            freq_card5=f[FrequencyField.CARD5].compute(t, txn.card5),
            freq_addr1=f[FrequencyField.ADDR1].compute(t, txn.addr1),
            freq_addr2=f[FrequencyField.ADDR2].compute(t, txn.addr2),
            amount_zscore_vs_entity_history=z.zscore,
            entity_amount_history_sufficient=z.history_sufficient,
        )

    def record_transaction(self, txn: Transaction) -> None:
        """Record into both stores. Call only after compute_features for this txn."""
        _validate_transaction(txn)
        key = build_proxy_entity_key(txn.card1, txn.card2, txn.card3, txn.card5, txn.addr1).key
        self._history.record_transaction(key, txn.transaction_dt)
        self._amount_history.record_transaction(key, txn.transaction_dt, txn.transaction_amt)

    def process_transaction(self, txn: Transaction) -> FeatureVector:
        vector = self.compute_features(txn)
        self.record_transaction(txn)
        return vector


def run_sequence(
    frequency_table: FrequencyTable, transactions: Sequence[Transaction]
) -> List[FeatureVector]:
    """Fresh engine, transactions processed strictly in the given order."""
    engine = FeatureReferenceEngine(frequency_table)
    return [engine.process_transaction(txn) for txn in transactions]