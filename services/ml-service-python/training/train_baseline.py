"""Fit the Milestone 6 baseline on TRAIN only and write a ledger entry (spec sections 6-8).

This module imports ONLY ``load_train_labels`` from the label gate. It has no path to VALIDATION labels, and it
computes no metric. Evaluation lives in ``training/evaluate.py``, which is gated separately.

    python -m training.train_baseline --matrix data/derived/m6_features/features.npz \
        --matrix-sha256 <64 hex> --builder-report data/derived/m6_features/features.report.json \
        --transactions data/raw/ieee-cis/train_transaction.csv --lockfile requirements.lock.txt \
        --model-dir models --ledger-dir ../../experiments/ledger
"""
from __future__ import annotations

import argparse
import datetime
import json
import sys
from pathlib import Path
from typing import List, Optional

import numpy as np

from features.build_offline_features import git_commit
from features.csv_loader import (TRAIN_DT_MAX, TRAIN_DT_MIN, VALIDATION_DT_MAX, VALIDATION_DT_MIN)
from features.label_gate import load_train_labels
from features.model_input import MODEL_INPUT_COLUMNS, Card4Encoder, build_model_frame

from .baseline import BASELINE_PARAMS, make_baseline_model
from .inputs import InputError, ids_as_strings, load_verified_matrix
from .ledger import check_environment, environment_record, sha256_file, write_entry

DEFAULT_EXPECTED_PYTHON = "3.11.7"
PREPROCESSING_SPEC = {
    "builder": "features.model_input.build_model_frame",
    "booleans": "int8 0/1",
    "card4": "sorted exact non-null TRAIN strings -> codes 0..m-1; null and unseen -> NaN; categorical_features=['card4']",
    "freq_nan": "native missing-value handling; NaN only for TRAIN rows with no strictly-prior TRAIN row",
    "time_since_entity_last_txn_seconds": "-1 sentinel kept",
    "scaling": "none",
}


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--matrix", type=Path, required=True)
    ap.add_argument("--matrix-sha256", required=True)
    ap.add_argument("--builder-report", type=Path, required=True)
    ap.add_argument("--transactions", type=Path, required=True, help="CSV; only TRAIN-window labels are read")
    ap.add_argument("--lockfile", type=Path, required=True)
    ap.add_argument("--expected-python", default=DEFAULT_EXPECTED_PYTHON)
    ap.add_argument("--model-dir", type=Path, required=True)
    ap.add_argument("--ledger-dir", type=Path, required=True)
    a = ap.parse_args(argv)

    problems = check_environment(a.lockfile, a.expected_python)
    if problems:
        print("ABORT: environment does not match the lockfile:\n  " + "\n  ".join(problems), file=sys.stderr)
        return 2
    try:
        matrix, report = load_verified_matrix(a.matrix, a.builder_report, matrix_sha256=a.matrix_sha256)
    except InputError as e:
        print(f"ABORT: {e}", file=sys.stderr)
        return 2
    csv_sha = sha256_file(a.transactions)
    if csv_sha != report["inputs_sha256"]["transactions_csv"]:
        print("ABORT: --transactions is not the CSV the matrix was built from", file=sys.stderr)
        return 2

    is_val = matrix.columns["split_is_validation"]
    train_mask = ~is_val
    train_ids = ids_as_strings(matrix, train_mask)
    labels = load_train_labels(a.transactions)
    loaded_utc = datetime.datetime.now(datetime.timezone.utc).isoformat()
    if len(labels) != len(train_ids) or any(t not in labels for t in train_ids):
        print("ABORT: TRAIN labels and TRAIN matrix rows do not correspond one to one", file=sys.stderr)
        return 2
    y = np.array([labels[t] for t in train_ids], dtype=np.int64)
    positives = int(y.sum())
    if positives == 0 or positives == len(y):
        print("ABORT: TRAIN labels contain a single class", file=sys.stderr)
        return 2

    encoder = Card4Encoder.fit(matrix.columns["card4"][train_mask])
    X = build_model_frame(matrix, encoder, rows=train_mask)
    model = make_baseline_model().fit(X, y)

    created = datetime.datetime.now(datetime.timezone.utc)
    run_id = f"fit-{created:%Y%m%dT%H%M%SZ}-{report['matrix_sha256'][:8]}"
    run_dir = a.model_dir / run_id
    run_dir.mkdir(parents=True, exist_ok=False)
    import joblib
    model_path = run_dir / "model.joblib"
    joblib.dump(model, model_path)
    vocab_path = run_dir / "card4_vocabulary.json"
    with open(vocab_path, "x", encoding="utf-8", newline="\n") as f:
        f.write(encoder.to_json() + "\n")

    import sklearn
    entry = {
        "kind": "m6_baseline_fit",
        "run_id": run_id,
        "created_utc": created.isoformat(),
        "spec": "docs/experiments/m6_baseline_spec.md",
        "dataset": {
            "transactions_csv_sha256": csv_sha,
            "identity_csv_sha256": report["inputs_sha256"]["identity_csv"],
            "train_window_dt": [TRAIN_DT_MIN, TRAIN_DT_MAX],
            "validation_window_dt": [VALIDATION_DT_MIN, VALIDATION_DT_MAX],
            "rows": report["rows"],
        },
        "feature_contract_version": report["feature_contract_version"],
        "feature_contract_document_commit": report["feature_contract_document_commit"],
        "features": {
            "frequency_table_version": report["frequency_table_version"],
            "frequency_table_sha256": report["frequency_table_sha256"],
            "alpha": report["alpha"],
            "k_hist": report["k_hist"],
            "order_key": report["order_key"],
            "builder_git_commit": report["builder_git_commit"],
            "builder_report_sha256": sha256_file(a.builder_report),
            "matrix_sha256": report["matrix_sha256"],
            "matrix_file_sha256": report["matrix_file_sha256"],
            "diagnostics": report["diagnostics"],
        },
        "model_inputs": list(MODEL_INPUT_COLUMNS),
        "preprocessing": PREPROCESSING_SPEC,
        "card4_vocabulary_sha256": encoder.sha256(),
        "card4_vocabulary_size": len(encoder.vocabulary),
        "algorithm": "sklearn.ensemble.HistGradientBoostingClassifier",
        "seed": BASELINE_PARAMS["random_state"],
        "hyperparameters": BASELINE_PARAMS,
        "scikit_learn_version": sklearn.__version__,
        "environment": environment_record(a.lockfile, a.expected_python),
        "label_events": {
            "train_labels": {"loaded_utc": loaded_utc, "rows": len(y), "positives": positives,
                             "source_csv_sha256": csv_sha},
            "validation_labels": {"loaded": False},
            "final_holdout": {"loaded": False, "code_path_exists": False},
        },
        "evaluation": None,
        "fit_code_git_commit": git_commit(),
        # Paths are recorded relative to --model-dir (POSIX form): the ledger is tracked in a public repository
        # and must not carry host-specific absolute paths.
        "model": {"file": f"{run_id}/model.joblib", "sha256": sha256_file(model_path),
                  "card4_vocabulary_file": f"{run_id}/card4_vocabulary.json",
                  "card4_vocabulary_file_sha256": sha256_file(vocab_path)},
    }
    ledger_path = write_entry(a.ledger_dir, run_id, entry)
    print(f"run_id={run_id}\nmodel_sha256={entry['model']['sha256']}\nledger={ledger_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
