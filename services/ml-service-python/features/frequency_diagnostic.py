"""C-2: label-free distribution diagnostic for the six frequency features (feature contract section C, spec §5).

TRAIN rows (expanding counts) are split into ten equal-count tenths in processing (TransactionDT) order and each
tenth is summarized by percentiles. VALIDATION rows (frozen-table values) are summarized once, over all rows.
The output is descriptive: no threshold, test or decision is derived from it, and no label is read.
"""
from __future__ import annotations

import argparse
import datetime
import json
import sys
from pathlib import Path
from typing import Dict, List, Optional

import numpy as np

from .matrix_io import load_matrix_npz
from .offline_builder import FeatureMatrix

PERCENTILES = (1, 5, 25, 50, 75, 95, 99)
N_TENTHS = 10
PERCENTILE_METHOD = "linear"
FEATURES = ("freq_card1", "freq_card2", "freq_card3", "freq_card5", "freq_addr1", "freq_addr2")


def tenth_index(n_rows: int, n_tenths: int = N_TENTHS) -> np.ndarray:
    """Equal-count tenths by position: row i of n goes to tenth floor(i * n_tenths / n)."""
    return (np.arange(n_rows, dtype=np.int64) * n_tenths) // max(n_rows, 1)


def _describe(values: np.ndarray) -> Dict[str, object]:
    finite = values[~np.isnan(values)]
    out: Dict[str, object] = {"rows": int(len(values)), "nan_rows": int(len(values) - len(finite))}
    if len(finite) == 0:
        out["percentiles"] = None
    else:
        q = np.percentile(finite, PERCENTILES, method=PERCENTILE_METHOD)
        out["percentiles"] = {str(p): float(v) for p, v in zip(PERCENTILES, q)}
    return out


def frequency_diagnostic(matrix: FeatureMatrix) -> Dict[str, object]:
    is_val = matrix.columns["split_is_validation"]
    dt = matrix.columns["transaction_dt"]
    train_pos = np.flatnonzero(~is_val)
    val_pos = np.flatnonzero(is_val)
    if len(train_pos) == 0 or len(val_pos) == 0:
        raise ValueError("diagnostic needs both TRAIN and VALIDATION rows")
    train_dt = dt[train_pos]
    if np.any(np.diff(train_dt) < 0):
        raise ValueError("TRAIN rows are not in non-decreasing TransactionDT order")
    tenth = tenth_index(len(train_pos))

    tenths: List[Dict[str, object]] = []
    for t in range(N_TENTHS):
        sel = train_pos[tenth == t]
        tenths.append({"tenth": t + 1, "rows": int(len(sel)),
                       "dt_min": int(dt[sel].min()) if len(sel) else None,
                       "dt_max": int(dt[sel].max()) if len(sel) else None})
    features: Dict[str, object] = {}
    for f in FEATURES:
        col = matrix.columns[f]
        per_tenth = []
        for t in range(N_TENTHS):
            d = _describe(col[train_pos[tenth == t]])
            d["tenth"] = t + 1
            per_tenth.append(d)
        features[f] = {"train_by_tenth": per_tenth, "validation_all": _describe(col[val_pos])}
    return {
        "kind": "m6_c2_frequency_distribution_diagnostic",
        "labels_loaded": False,
        "descriptive_only": True,
        "percentiles": list(PERCENTILES),
        "percentile_method": f"numpy.percentile method={PERCENTILE_METHOD}; NaN excluded and counted in nan_rows",
        "tenth_rule": "TRAIN rows in processing order; row i of n -> tenth floor(i*10/n); equal counts within one row",
        "train_values": "point-in-time expanding counts (feature contract section C)",
        "validation_values": "frozen-table values",
        "train_tenths": tenths,
        "features": features,
        "matrix_sha256": matrix.sha256(),
    }


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--matrix", type=Path, required=True)
    ap.add_argument("--matrix-sha256", required=True)
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args(argv)
    matrix = load_matrix_npz(a.matrix, expected_matrix_sha256=a.matrix_sha256)
    rep = frequency_diagnostic(matrix)
    rep["created_utc"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
    rep["numpy"] = np.__version__
    a.out.parent.mkdir(parents=True, exist_ok=True)
    with open(a.out, "x", encoding="utf-8", newline="\n") as f:  # exclusive: never overwrites
        json.dump(rep, f, indent=2, sort_keys=True)
        f.write("\n")
    print(f"wrote {a.out} (matrix_sha256={rep['matrix_sha256']})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
