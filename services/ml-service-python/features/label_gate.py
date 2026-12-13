"""Label loading under the DEC-5 gate (feature_contract.md section E, split-use controls).

* TRAIN labels: allowed. Rows beyond the TRAIN end are skipped BEFORE their label field is touched.
* VALIDATION labels: refused unless a gate record proves the stream-parity gate passed or a written waiver
  exists. Rows beyond the VALIDATION end are skipped before their label field is touched.
* FINAL HOLDOUT labels: no code path exists here.
"""
from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Dict

from .csv_loader import (TRAIN_DT_MAX, TRAIN_DT_MIN, VALIDATION_DT_MAX, VALIDATION_DT_MIN, LoaderError,
                         parse_integral, parse_transaction_id)

LABEL_COLUMN = "isFraud"


class LabelGateError(Exception):
    pass


def _read_labels(csv_path: Path, dt_min: int, dt_max: int) -> Dict[str, int]:
    labels: Dict[str, int] = {}
    with open(csv_path, "r", encoding="utf-8", newline="") as f:
        reader = csv.reader(f)
        header = next(reader, None)
        if header is None:
            raise LoaderError(f"{csv_path}: empty file")
        for col in ("TransactionID", "TransactionDT", LABEL_COLUMN):
            if col not in header:
                raise LoaderError(f"{csv_path}: missing column {col}")
        i_id, i_dt, i_y = (header.index(c) for c in ("TransactionID", "TransactionDT", LABEL_COLUMN))
        for n, rec in enumerate(reader, start=1):
            try:
                dt = parse_integral(rec[i_dt], -(2 ** 63), 2 ** 63 - 1)
            except (ValueError, IndexError) as e:
                raise LoaderError(f"record {n}: TransactionDT: {e}") from None
            if dt < dt_min or dt > dt_max:
                continue  # the label field of an out-of-range row is never read
            try:
                tid = parse_transaction_id(rec[i_id])
                y = parse_integral(rec[i_y], 0, 1)
            except (ValueError, IndexError) as e:
                raise LoaderError(f"record {n}: {e}") from None
            labels[tid] = y
    return labels


def load_train_labels(csv_path: Path) -> Dict[str, int]:
    return _read_labels(csv_path, TRAIN_DT_MIN, TRAIN_DT_MAX)


def _check_gate_record(path: Path) -> dict:
    try:
        rec = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        raise LabelGateError(f"gate record unreadable: {e}") from None
    if not isinstance(rec, dict) or rec.get("gate") != "stream_parity":
        raise LabelGateError("gate record must be an object with gate == 'stream_parity'")
    status = rec.get("status")
    if status == "passed":
        if not str(rec.get("ledger_entry", "")).strip():
            raise LabelGateError("a 'passed' gate record must name the ledger entry that recorded the pass")
    elif status == "waiver":
        if not str(rec.get("reason", "")).strip():
            raise LabelGateError("a 'waiver' gate record must state the reason")
    else:
        raise LabelGateError(f"gate status must be 'passed' or 'waiver', got {status!r}")
    return rec


def load_validation_labels(csv_path: Path, *, gate_record_path: Path) -> Dict[str, int]:
    """Refuses to read any VALIDATION label without a valid gate record."""
    _check_gate_record(gate_record_path)
    return _read_labels(csv_path, VALIDATION_DT_MIN, VALIDATION_DT_MAX)
