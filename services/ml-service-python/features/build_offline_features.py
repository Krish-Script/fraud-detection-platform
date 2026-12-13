"""CLI: build the TRAIN+VALIDATION feature matrix (no labels) and an experiment record.

    python -m features.build_offline_features \
        --transactions data/raw/ieee-cis/train_transaction.csv \
        --identity data/raw/ieee-cis/train_identity.csv \
        --frequency-table experiments/frequency_table_artifacts/freq-c1.8-a1-dd3be4cac0ce.json \
        --frequency-table-sha256 <64 hex> --order dt_id --out-dir data/derived/m6_features

Outputs are created exclusively (an existing file is never overwritten). FINAL HOLDOUT rows are never
retained and no label column is read.
"""
from __future__ import annotations

import argparse
import datetime
import hashlib
import json
import platform
import subprocess
import sys
from pathlib import Path

import numpy as np

from .csv_loader import (EXPECTED_TRAIN_ROWS, EXPECTED_VALIDATION_ROWS, TRAIN, VALIDATION, load_identity_ids,
                         load_rows, order_rows)
from .offline_builder import (FEATURE_CONTRACT_DOCUMENT_COMMIT, FEATURE_CONTRACT_VERSION, K_HIST, build_features,
                              load_frozen_table)


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def git_commit() -> str | None:
    try:
        out = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True, check=True,
                             cwd=Path(__file__).resolve().parent)
        dirty = subprocess.run(["git", "status", "--porcelain"], capture_output=True, text=True, check=True,
                               cwd=Path(__file__).resolve().parent).stdout.strip() != ""
        return out.stdout.strip() + ("+uncommitted-changes" if dirty else "")
    except (OSError, subprocess.CalledProcessError):
        return None


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--transactions", type=Path, required=True)
    ap.add_argument("--identity", type=Path, required=True)
    ap.add_argument("--frequency-table", type=Path, required=True)
    ap.add_argument("--frequency-table-sha256", required=True)
    ap.add_argument("--order", choices=("dt_id", "csv"), required=True,
                    help="processing order; dt_id = (TransactionDT, numeric TransactionID), the committed simulator rule")
    ap.add_argument("--out-dir", type=Path, required=True)
    a = ap.parse_args(argv)

    table = load_frozen_table(a.frequency_table, expected_sha256=a.frequency_table_sha256)
    loaded = load_rows(a.transactions, load_identity_ids(a.identity))
    n_train = sum(1 for r in loaded.rows if r.split == TRAIN)
    n_val = sum(1 for r in loaded.rows if r.split == VALIDATION)
    if (n_train, n_val) != (EXPECTED_TRAIN_ROWS, EXPECTED_VALIDATION_ROWS):
        print(f"ABORT: row counts TRAIN={n_train} VALIDATION={n_val}; expected "
              f"{EXPECTED_TRAIN_ROWS}/{EXPECTED_VALIDATION_ROWS} (feature_contract.md section A)", file=sys.stderr)
        return 2
    if table.n_train_rows != n_train:
        print(f"ABORT: frozen table n_train_rows={table.n_train_rows} != TRAIN rows {n_train}", file=sys.stderr)
        return 2

    matrix = build_features(order_rows(loaded.rows, a.order), table)

    a.out_dir.mkdir(parents=True, exist_ok=True)
    npz, rep = a.out_dir / "features.npz", a.out_dir / "features.report.json"
    for p in (npz, rep):
        if p.exists():
            print(f"ABORT: {p} exists; refusing to overwrite", file=sys.stderr)
            return 2
    matrix.save_npz(npz)
    report = {
        "kind": "m6_offline_feature_matrix",
        "labels_loaded": False,
        "created_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "feature_contract_version": FEATURE_CONTRACT_VERSION,
        "feature_contract_document_commit": FEATURE_CONTRACT_DOCUMENT_COMMIT,
        "builder_git_commit": git_commit(),
        "order_key": a.order,
        "k_hist": K_HIST,
        "alpha": table.alpha,
        "frequency_table_version": table.version,
        "frequency_table_sha256": a.frequency_table_sha256.lower(),
        "inputs_sha256": {"transactions_csv": sha256_file(a.transactions), "identity_csv": sha256_file(a.identity)},
        "rows": {"train": n_train, "validation": n_val, "outside_window_not_retained": loaded.outside_window},
        "matrix_sha256": matrix.sha256(),
        "matrix_file_sha256": sha256_file(npz),
        "diagnostics": matrix.diagnostics,
        "environment": {"python": platform.python_version(), "numpy": np.__version__},
    }
    with open(rep, "x", encoding="utf-8", newline="\n") as f:
        json.dump(report, f, indent=2, sort_keys=True)
        f.write("\n")
    d = matrix.diagnostics
    print(f"matrix_sha256={report['matrix_sha256']}")
    print(f"zero-prior TRAIN rows (NaN freq): {d['zero_prior_train_rows_nan_freq']}")
    print(f"cap-boundary rows: {d['cap_boundary_rows_total']} (TRAIN {d['cap_boundary_rows_train']}, "
          f"VALIDATION {d['cap_boundary_rows_validation']}); value-sensitive "
          f"{d['cap_boundary_value_sensitive_total']} (TRAIN {d['cap_boundary_value_sensitive_train']}, "
          f"VALIDATION {d['cap_boundary_value_sensitive_validation']})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
