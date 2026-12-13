"""Offline feature builder for TRAIN + VALIDATION (Milestone 6).

Implements feature_contract.md Revision 1.9 (serving ``feature_contract_version`` "1.8"):

* Section C: TRAIN rows use the point-in-time EXPANDING COUNT (strictly earlier TransactionDT only; the
  row itself and all rows sharing its TransactionDT are excluded). ``N_r = 0`` gives NaN for all six
  frequency features (provisional, offline-only rule). VALIDATION rows use the FROZEN table.
* Section D: D.1-D.3 with arithmetic profile P (section E): binary64, sequential sums, population std,
  correctly rounded sqrt, no FMA, no reassociation. Cold-start values are never NaN.
* The processing order is an explicit parameter (see csv_loader.order_rows); it only matters for D.1 at the
  K_HIST cap boundary. Those rows are reported (decision register DEC-3).

This builder never reads labels. It is written independently of the committed Python mirror ``M``
(feature_reference_engine.py); tests require it to be bit-identical to ``M`` on shared cases.
"""
from __future__ import annotations

import hashlib
import json
import math
from bisect import bisect_left, bisect_right
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

import numpy as np

from .csv_loader import TRAIN, VALIDATION, Row

FEATURE_CONTRACT_VERSION = "1.8"
FEATURE_CONTRACT_DOCUMENT_COMMIT = "22d76b71ff0bde7cfe375d56c080b9ed089a6947"
K_HIST = 500  # DRAFT default (feature_contract.md section D.1)
WINDOW_1H = 3600
WINDOW_24H = 86400

FREQ_FIELDS = ("card1", "card2", "card3", "card5", "addr1", "addr2")
# Locked missing-value placeholders (card1 has none: a missing card1 is an error upstream).
PLACEHOLDERS: Mapping[str, int] = {"card2": -1, "card3": -2, "card5": -3, "addr1": -4, "addr2": -5}
KEY_FIELDS = ("card1", "card2", "card3", "card5", "addr1")  # addr2 is not part of the entity key


# ----------------------------------------------------------------------------------------------
# Frozen frequency table (serving reference for VALIDATION)
# ----------------------------------------------------------------------------------------------
@dataclass(frozen=True)
class FrozenTable:
    version: str
    n_train_rows: int
    alpha: float
    k: Mapping[str, int]
    counts: Mapping[str, Mapping[int, int]]

    @staticmethod
    def from_counts(version: str, n_train_rows: int, alpha: float,
                    counts: Mapping[str, Mapping[int, int]]) -> "FrozenTable":
        return FrozenTable(version, n_train_rows, alpha,
                           {f: len(counts[f]) for f in FREQ_FIELDS},
                           {f: dict(counts[f]) for f in FREQ_FIELDS})


def _no_dup_keys(pairs):
    seen = set()
    for key, _ in pairs:
        if key in seen:
            raise ValueError(f"duplicate JSON key {key!r}")
        seen.add(key)
    return dict(pairs)


def load_frozen_table(path: Path, *, expected_sha256: str) -> FrozenTable:
    """Load the frequency-table artifact. The SHA-256 pin is mandatory (reproducibility, lock 11)."""
    data = Path(path).read_bytes()
    digest = hashlib.sha256(data).hexdigest()
    if digest != expected_sha256.lower():
        raise ValueError(f"frequency table SHA-256 {digest} != pinned {expected_sha256}")
    doc = json.loads(data.decode("ascii"), object_pairs_hook=_no_dup_keys)
    top = {"artifact_schema_version", "feature_contract_version", "frequency_table_version",
           "n_train_rows", "alpha", "fields"}
    if set(doc) != top:
        raise ValueError(f"unexpected artifact keys: {sorted(doc)}")
    if doc["feature_contract_version"] != FEATURE_CONTRACT_VERSION:
        raise ValueError(f"artifact feature_contract_version {doc['feature_contract_version']!r} "
                         f"!= {FEATURE_CONTRACT_VERSION!r}")
    if set(doc["fields"]) != set(FREQ_FIELDS):
        raise ValueError("artifact fields differ from the six frequency fields")
    n = doc["n_train_rows"]
    counts: Dict[str, Dict[int, int]] = {}
    for f in FREQ_FIELDS:
        body = doc["fields"][f]
        c = {int(key): val for key, val in body["counts"].items()}
        if body["k"] != len(c):
            raise ValueError(f"{f}: k != len(counts)")
        if sum(c.values()) != n:
            raise ValueError(f"{f}: counts do not sum to n_train_rows")
        counts[f] = c
    return FrozenTable.from_counts(doc["frequency_table_version"], n, float(doc["alpha"]), counts)


# ----------------------------------------------------------------------------------------------
# Arithmetic profile P for D.1
# ----------------------------------------------------------------------------------------------
def zscore_profile_p(priors: Sequence[float], x: float) -> Tuple[float, bool]:
    """Population-std z-score under profile P. Fallback (+0.0, False) as the contract specifies."""
    n = len(priors)
    if n < 2:
        return 0.0, False
    if min(priors) == max(priors):
        return 0.0, False
    fn = float(n)
    total = 0.0
    for v in priors:  # sequential, oldest -> newest; never sum()
        total += v
    mean = total / fn
    q = 0.0
    for v in priors:
        d = v - mean
        q += d * d
    pop_std = math.sqrt(q / fn)
    if not (pop_std > 0.0):
        return 0.0, False
    return (x - mean) / pop_std, True


def _freq(count: int, n: int, k: int, alpha: float) -> float:
    # Same single expression, same operand types, as the C++ engine / mirror M.
    return (float(count) + alpha) / (float(n) + alpha * float(k))


# ----------------------------------------------------------------------------------------------
# Output
# ----------------------------------------------------------------------------------------------
COLUMN_ORDER: Tuple[Tuple[str, str], ...] = (
    ("transaction_id", "int64"), ("transaction_dt", "int64"), ("split_is_validation", "bool"),
    ("freq_card1", "float64"), ("freq_card2", "float64"), ("freq_card3", "float64"),
    ("freq_card5", "float64"), ("freq_addr1", "float64"), ("freq_addr2", "float64"),
    ("transaction_amt", "float64"), ("card4", "object"), ("identity_info_present", "bool"),
    ("entity_key_has_missing_component", "bool"),
    ("amount_zscore_vs_entity_history", "float64"), ("entity_amount_history_sufficient", "bool"),
    ("txn_count_1h", "int64"), ("txn_count_24h", "int64"),
    ("entity_has_prior_txn", "bool"), ("time_since_entity_last_txn_seconds", "int64"),
)


@dataclass
class CapBoundaryRow:
    transaction_id: str
    split: str
    value_sensitive: bool


@dataclass
class FeatureMatrix:
    columns: Dict[str, np.ndarray]
    diagnostics: Dict[str, object] = field(default_factory=dict)

    def __len__(self) -> int:
        return len(self.columns["transaction_id"])

    def sha256(self) -> str:
        h = hashlib.sha256()
        for name, dtype in COLUMN_ORDER:
            arr = self.columns[name]
            h.update(name.encode() + b"\x00" + dtype.encode() + b"\x00" + len(arr).to_bytes(8, "little"))
            if dtype == "object":
                for v in arr:
                    if v is None:
                        h.update(b"\x00")
                    else:
                        b = v.encode("utf-8")
                        h.update(b"\x01" + len(b).to_bytes(4, "little") + b)
            elif dtype == "float64":
                a = np.ascontiguousarray(arr, dtype="<f8").copy()
                a[np.isnan(a)] = np.float64("nan")  # one canonical NaN bit pattern
                h.update(a.tobytes())
            else:
                h.update(np.ascontiguousarray(arr, dtype=np.dtype(dtype).newbyteorder("<")).tobytes())
        return h.hexdigest()

    def save_npz(self, path: Path) -> None:
        out = {}
        for name, dtype in COLUMN_ORDER:
            arr = self.columns[name]
            if dtype == "object":
                out["card4_null"] = np.array([v is None for v in arr], dtype=bool)
                out["card4_value"] = np.array(["" if v is None else v for v in arr], dtype=str)
            else:
                out[name] = arr
        np.savez(path, **out)


def float_bits(x: float) -> int:
    return int(np.float64(x).view(np.uint64))


# ----------------------------------------------------------------------------------------------
# Builder
# ----------------------------------------------------------------------------------------------
def build_features(ordered_rows: Sequence[Row], table: FrozenTable, *, k_hist: int = K_HIST) -> FeatureMatrix:
    """Build features for rows already in processing order (see csv_loader.order_rows).

    Per-entity history includes TRAIN and earlier VALIDATION rows (one PIT rule at every stage).
    """
    alpha = table.alpha
    n = len(ordered_rows)
    cols = {name: (np.empty(n, dtype=object) if dt == "object" else np.empty(n, dtype=dt))
            for name, dt in COLUMN_ORDER}

    # entity history: key -> (dts, amounts) in processing order, dts non-decreasing
    hist: Dict[Tuple[int, int, int, int, int], Tuple[List[int], List[float]]] = {}
    # TRAIN expanding counts, committed after each equal-dt group
    exp_counts: Dict[str, Dict[int, int]] = {f: {} for f in FREQ_FIELDS}
    exp_n = 0
    zero_prior_rows = 0
    cap_rows: List[CapBoundaryRow] = []

    i = 0
    last_dt = None
    while i < n:
        dt = ordered_rows[i].transaction_dt
        if last_dt is not None and dt < last_dt:
            raise ValueError("rows are not in non-decreasing TransactionDT order")
        last_dt = dt
        j = i
        while j < n and ordered_rows[j].transaction_dt == dt:
            j += 1
        group = ordered_rows[i:j]
        pending_train: List[Row] = []
        for off, r in enumerate(group):
            p = i + off
            values = {f: getattr(r, f) for f in FREQ_FIELDS}
            mapped = {f: (PLACEHOLDERS[f] if values[f] is None else values[f]) for f in FREQ_FIELDS}
            key = (r.card1,
                   PLACEHOLDERS["card2"] if r.card2 is None else r.card2,
                   PLACEHOLDERS["card3"] if r.card3 is None else r.card3,
                   PLACEHOLDERS["card5"] if r.card5 is None else r.card5,
                   PLACEHOLDERS["addr1"] if r.addr1 is None else r.addr1)
            has_missing = r.card2 is None or r.card3 is None or r.card5 is None or r.addr1 is None

            # --- frequency features
            if r.split == TRAIN:
                if exp_n == 0:
                    freqs = [float("nan")] * 6
                    zero_prior_rows += 1
                else:
                    freqs = [_freq(exp_counts[f].get(mapped[f], 0), exp_n, len(exp_counts[f]), alpha)
                             for f in FREQ_FIELDS]
                pending_train.append(r)
            else:
                freqs = [_freq(table.counts[f].get(mapped[f], 0), table.n_train_rows, table.k[f], alpha)
                         for f in FREQ_FIELDS]

            # --- behavioral features (strictly earlier dt only)
            dts, amts = hist.get(key, ([], []))
            m = bisect_left(dts, dt)  # strict priors = entries [0, m)
            z, sufficient = zscore_profile_p(amts[max(0, m - k_hist):m], r.transaction_amt)
            upper = m
            lo1 = bisect_left(dts, dt - WINDOW_1H, 0, upper)
            lo24 = bisect_left(dts, dt - WINDOW_24H, 0, upper)
            c1, c24 = upper - lo1, upper - lo24
            has_prior = m > 0
            since = dt - dts[m - 1] if has_prior else -1

            if m > k_hist and dts[m - k_hist - 1] == dts[m - k_hist]:
                d = dts[m - k_hist]
                g = amts[bisect_left(dts, d):bisect_right(dts, d)]
                cap_rows.append(CapBoundaryRow(r.transaction_id, r.split, min(g) != max(g)))

            for name, v in zip(("freq_card1", "freq_card2", "freq_card3", "freq_card5", "freq_addr1",
                                "freq_addr2"), freqs):
                cols[name][p] = v
            cols["transaction_id"][p] = int(r.transaction_id)
            cols["transaction_dt"][p] = dt
            cols["split_is_validation"][p] = r.split == VALIDATION
            cols["transaction_amt"][p] = r.transaction_amt
            cols["card4"][p] = r.card4
            cols["identity_info_present"][p] = r.identity_info_present
            cols["entity_key_has_missing_component"][p] = has_missing
            cols["amount_zscore_vs_entity_history"][p] = z
            cols["entity_amount_history_sufficient"][p] = sufficient
            cols["txn_count_1h"][p] = c1
            cols["txn_count_24h"][p] = c24
            cols["entity_has_prior_txn"][p] = has_prior
            cols["time_since_entity_last_txn_seconds"][p] = since

            # record (behavioral history); ties are excluded from priors by bisect_left above
            if key in hist:
                hist[key][0].append(dt)
                hist[key][1].append(r.transaction_amt)
            else:
                hist[key] = ([dt], [r.transaction_amt])

        # commit the whole equal-dt group to the TRAIN expanding counts AFTER every member was computed
        for r in pending_train:
            for f in FREQ_FIELDS:
                v = getattr(r, f)
                v = PLACEHOLDERS[f] if v is None else v
                exp_counts[f][v] = exp_counts[f].get(v, 0) + 1
            exp_n += 1
        i = j

    def split_count(rows, split):
        return sum(1 for c in rows if c.split == split)

    diag = {
        "n_rows": n,
        "n_train": sum(1 for r in ordered_rows if r.split == TRAIN),
        "n_validation": sum(1 for r in ordered_rows if r.split == VALIDATION),
        "zero_prior_train_rows_nan_freq": zero_prior_rows,
        "k_hist": k_hist,
        "alpha": alpha,
        "cap_boundary_rows_total": len(cap_rows),
        "cap_boundary_rows_train": split_count(cap_rows, TRAIN),
        "cap_boundary_rows_validation": split_count(cap_rows, VALIDATION),
        "cap_boundary_value_sensitive_total": sum(1 for c in cap_rows if c.value_sensitive),
        "cap_boundary_value_sensitive_train": sum(1 for c in cap_rows if c.value_sensitive and c.split == TRAIN),
        "cap_boundary_value_sensitive_validation":
            sum(1 for c in cap_rows if c.value_sensitive and c.split == VALIDATION),
        "cap_boundary_rows": [{"transaction_id": c.transaction_id, "split": c.split,
                               "value_sensitive": c.value_sensitive} for c in cap_rows],
    }
    return FeatureMatrix(cols, diag)
