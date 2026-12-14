"""Load a feature matrix written by ``FeatureMatrix.save_npz`` and prove it is the one that was built.

The caller must supply the expected ``matrix_sha256`` (from the builder report). The loader recomputes the hash
from the loaded arrays; a mismatch is an error. A matrix with any row beyond the VALIDATION window is refused.
"""
from __future__ import annotations

from pathlib import Path

import numpy as np

from .csv_loader import VALIDATION_DT_MAX
from .offline_builder import COLUMN_ORDER, FeatureMatrix


def load_matrix_npz(path: Path, *, expected_matrix_sha256: str) -> FeatureMatrix:
    if len(expected_matrix_sha256) != 64:
        raise ValueError("expected_matrix_sha256 must be 64 hex characters")
    columns = {}
    with np.load(path, allow_pickle=False) as z:
        for name, dtype in COLUMN_ORDER:
            if dtype == "object":
                null = z["card4_null"]
                value = z["card4_value"]
                arr = np.empty(len(null), dtype=object)
                for i in range(len(null)):
                    arr[i] = None if bool(null[i]) else str(value[i])
                columns[name] = arr
            else:
                arr = z[name]
                if arr.dtype != np.dtype(dtype):
                    raise ValueError(f"{path}: column {name} has dtype {arr.dtype}, expected {dtype}")
                columns[name] = arr
    lengths = {len(a) for a in columns.values()}
    if len(lengths) != 1:
        raise ValueError(f"{path}: columns have different lengths {sorted(lengths)}")
    matrix = FeatureMatrix(columns=columns)
    got = matrix.sha256()
    if got != expected_matrix_sha256.lower():
        raise ValueError(f"{path}: matrix_sha256 {got} != expected {expected_matrix_sha256.lower()}")
    dt = columns["transaction_dt"]
    if len(dt) and int(dt.max()) > VALIDATION_DT_MAX:
        raise ValueError(f"{path}: contains rows beyond the VALIDATION window (FINAL HOLDOUT must never be loaded)")
    return matrix
