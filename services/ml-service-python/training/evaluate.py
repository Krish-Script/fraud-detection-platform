"""Gated VALIDATION evaluation of a fitted baseline (spec section 7, DEC-5).

VALIDATION labels are read ONLY through ``features.label_gate.load_validation_labels``, which refuses without a
gate record (stream parity passed, or a written waiver). Predictions are computed and hashed BEFORE any label is
read. Every successful run writes one new ledger entry, so reuse of VALIDATION is countable (methodology lock 7).
Metrics: average precision and ROC-AUC (no threshold) overall, and descriptive cells for the predefined segments
of feature contract section F, each with n and n_fraud. No segment-level decision is made.

This module has no path to FINAL HOLDOUT rows or labels.
"""
from __future__ import annotations

import argparse
import datetime
import hashlib
import json
import sys
from pathlib import Path
from typing import Dict, List, Optional

import numpy as np

from features.build_offline_features import git_commit
from features.csv_loader import VALIDATION_DT_MAX, VALIDATION_DT_MIN
from features.label_gate import LabelGateError, load_validation_labels
from features.model_input import Card4Encoder, build_model_frame

from .inputs import InputError, ids_as_strings, load_verified_matrix
from .ledger import (check_environment, count_entries, environment_record, sha256_file, sha256_file_lf_normalized,
                     write_entry)

MIN_FRAUD_PER_CELL = 30  # DRAFT, fixed before any VALIDATION evaluation (feature contract F.4)
AMOUNT_BUCKET_LABELS = ("low_<=50", "medium_50-200", "high_200-500", "very_high_>500")  # F.1
AMOUNT_BUCKET_EDGES = (0.0, 50.0, 200.0, 500.0)  # right-closed, lowest included; > 500 is the last bucket
EVAL_KIND = "m6_baseline_validation_eval"


def _inside(root: Path, relative: str) -> Path:
    """Resolve a ledger-recorded relative path under root; refuse anything that escapes it."""
    p = (root / relative).resolve()
    if root.resolve() not in p.parents:
        raise InputError(f"ledger path {relative!r} escapes the model directory")
    return p


def amount_bucket(amount: np.ndarray) -> np.ndarray:
    """F.1: [0,50] low, (50,200] medium, (200,500] high, (500,inf) very_high. Anything else (negative, NaN) -> ''."""
    out = np.full(len(amount), "", dtype=object)
    ok = ~np.isnan(amount) & (amount >= 0.0)
    out[ok & (amount <= 50.0)] = AMOUNT_BUCKET_LABELS[0]
    out[ok & (amount > 50.0) & (amount <= 200.0)] = AMOUNT_BUCKET_LABELS[1]
    out[ok & (amount > 200.0) & (amount <= 500.0)] = AMOUNT_BUCKET_LABELS[2]
    out[ok & (amount > 500.0)] = AMOUNT_BUCKET_LABELS[3]
    return out


def _metrics(y: np.ndarray, p: np.ndarray) -> Dict[str, object]:
    from sklearn.metrics import average_precision_score, roc_auc_score
    n, k = int(len(y)), int(y.sum())
    out: Dict[str, object] = {"n": n, "n_fraud": k, "positive_rate": (k / n) if n else None,
                              "interpretable": k >= MIN_FRAUD_PER_CELL}
    out["average_precision"] = float(average_precision_score(y, p)) if k > 0 else None
    out["roc_auc"] = float(roc_auc_score(y, p)) if 0 < k < n else None
    return out


def segment_report(amount: np.ndarray, identity_info_present: np.ndarray, y: np.ndarray,
                   p: np.ndarray) -> Dict[str, object]:
    buckets = amount_bucket(amount)
    cells: Dict[str, Dict[str, object]] = {}
    for label in AMOUNT_BUCKET_LABELS:
        m = buckets == label
        cells[f"amount_bucket={label}"] = _metrics(y[m], p[m])
    for value in (True, False):
        m = identity_info_present.astype(bool) == value
        cells[f"identity_info_present={str(value).lower()}"] = _metrics(y[m], p[m])
    return {
        "min_fraud_per_cell": MIN_FRAUD_PER_CELL,
        "note": "descriptive only; cells with n_fraud < min_fraud_per_cell are reported but not interpretable "
                "(feature contract F.4); no segment-level decision, gate or retraining signal",
        "unbucketed_rows": int((buckets == "").sum()),
        "cells": cells,
    }


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--matrix", type=Path, required=True)
    ap.add_argument("--matrix-sha256", required=True)
    ap.add_argument("--builder-report", type=Path, required=True)
    ap.add_argument("--transactions", type=Path, required=True)
    ap.add_argument("--fit-ledger", type=Path, required=True, help="the m6_baseline_fit ledger entry to evaluate")
    ap.add_argument("--gate-record", type=Path, required=True)
    ap.add_argument("--lockfile", type=Path, required=True)
    ap.add_argument("--expected-python", default="3.11.7")
    ap.add_argument("--model-dir", type=Path, required=True, help="the --model-dir used by train_baseline")
    ap.add_argument("--ledger-dir", type=Path, required=True,
                    help="ledger directory: holds the parity entry a 'passed' gate record names, and receives "
                         "the new evaluation entry")
    a = ap.parse_args(argv)

    problems = check_environment(a.lockfile, a.expected_python)
    if problems:
        print("ABORT: environment does not match the lockfile:\n  " + "\n  ".join(problems), file=sys.stderr)
        return 2
    fit = json.loads(a.fit_ledger.read_text(encoding="utf-8"))
    try:
        if fit.get("kind") != "m6_baseline_fit":
            raise InputError("--fit-ledger is not an m6_baseline_fit entry")
        if fit["features"]["matrix_sha256"] != a.matrix_sha256.lower():
            raise InputError("the model was fitted on a different matrix")
        if fit["features"]["builder_report_sha256"] != sha256_file(a.builder_report):
            raise InputError("builder report differs from the one used for the fit")
        model_path = _inside(a.model_dir, fit["model"]["file"])
        vocab_path = _inside(a.model_dir, fit["model"]["card4_vocabulary_file"])
        if sha256_file(model_path) != fit["model"]["sha256"]:
            raise InputError("model file SHA-256 differs from the fit ledger entry")
        if sha256_file(vocab_path) != fit["model"]["card4_vocabulary_file_sha256"]:
            raise InputError("card4 vocabulary file SHA-256 differs from the fit ledger entry")
        if sha256_file(a.lockfile) != fit["environment"]["lockfile_sha256_raw_bytes"]:
            raise InputError("lockfile differs from the one used for the fit")
        matrix, report = load_verified_matrix(a.matrix, a.builder_report, matrix_sha256=a.matrix_sha256)
        if sha256_file(a.transactions) != report["inputs_sha256"]["transactions_csv"]:
            raise InputError("--transactions is not the CSV the matrix was built from")
    except (InputError, KeyError) as e:
        print(f"ABORT: {e}", file=sys.stderr)
        return 2

    # Predictions first. No VALIDATION label has been read at this point.
    import joblib
    model = joblib.load(model_path)
    encoder = Card4Encoder.from_json(vocab_path.read_text(encoding="utf-8"))
    val_mask = matrix.columns["split_is_validation"]
    X = build_model_frame(matrix, encoder, rows=val_mask)
    proba = model.predict_proba(X)[:, 1]
    prediction_sha256 = hashlib.sha256(np.ascontiguousarray(proba, dtype="<f8").tobytes()).hexdigest()

    try:
        labels = load_validation_labels(a.transactions, gate_record_path=a.gate_record, ledger_dir=a.ledger_dir,
                                        expected_matrix_sha256=report["matrix_sha256"])
    except LabelGateError as e:
        print(f"REFUSED by the DEC-5 gate: {e}", file=sys.stderr)
        return 3
    loaded_utc = datetime.datetime.now(datetime.timezone.utc).isoformat()
    val_ids = ids_as_strings(matrix, val_mask)
    if len(labels) != len(val_ids) or any(t not in labels for t in val_ids):
        print("ABORT: VALIDATION labels and VALIDATION matrix rows do not correspond one to one", file=sys.stderr)
        return 2
    y = np.array([labels[t] for t in val_ids], dtype=np.int64)

    overall = _metrics(y, proba)
    segments = segment_report(matrix.columns["transaction_amt"][val_mask],
                              matrix.columns["identity_info_present"][val_mask], y, proba)
    gate = json.loads(a.gate_record.read_text(encoding="utf-8"))
    created = datetime.datetime.now(datetime.timezone.utc)
    ordinal = count_entries(a.ledger_dir, EVAL_KIND) + 1
    run_id = f"eval-{created:%Y%m%dT%H%M%SZ}-{fit['run_id'][-8:]}-v{ordinal}"
    entry = {
        "kind": EVAL_KIND,
        "run_id": run_id,
        "created_utc": created.isoformat(),
        "spec": "docs/experiments/m6_baseline_spec.md",
        "validation_evaluation_ordinal": ordinal,
        "fit_run_id": fit["run_id"],
        "fit_ledger_file_sha256_lf_normalized": sha256_file_lf_normalized(a.fit_ledger),
        "model_sha256": fit["model"]["sha256"],
        "card4_vocabulary_sha256": fit["card4_vocabulary_sha256"],
        "matrix_sha256": report["matrix_sha256"],
        "feature_contract_version": report["feature_contract_version"],
        "feature_contract_document_commit": report["feature_contract_document_commit"],
        "evaluation_window": {"split": "VALIDATION", "dt_min": VALIDATION_DT_MIN, "dt_max": VALIDATION_DT_MAX,
                              "rows": int(val_mask.sum())},
        "gate": {"record_file": a.gate_record.name, "record_sha256": sha256_file(a.gate_record), "record": gate},
        "label_events": {"validation_labels": {"loaded_utc": loaded_utc, "rows": len(y),
                                               "source_csv_sha256": report["inputs_sha256"]["transactions_csv"]},
                         "final_holdout": {"loaded": False, "code_path_exists": False}},
        "metrics": {"overall": overall, "threshold": None},
        "prediction_vector_sha256": prediction_sha256,
        "prediction_vector_encoding": "float64 little-endian predict_proba[:,1], VALIDATION rows in matrix order",
        "segments": segments,
        "caveat": "VALIDATION may be reused during development; repeated use is a possible source of optimistic "
                  "bias (methodology lock 7). This is the evaluation of ordinal shown above.",
        "environment": environment_record(a.lockfile, a.expected_python),
        "evaluation_code_git_commit": git_commit(),
    }
    ledger_path = write_entry(a.ledger_dir, run_id, entry)
    print(f"run_id={run_id}\nledger={ledger_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
