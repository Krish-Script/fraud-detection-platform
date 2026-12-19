"""Label loading under the DEC-5 gate (feature_contract.md section E, split-use controls).

* TRAIN labels: allowed. Rows beyond the TRAIN end are skipped BEFORE their label field is touched.
* VALIDATION labels: refused unless a gate record proves the stream-parity gate passed (the named ledger entry
  is opened and verified: kind, status, matrix hash, content hash) or a written waiver exists. Rows beyond the
  VALIDATION end are skipped before their label field is touched.
* FINAL HOLDOUT labels: no code path exists here.
"""
from __future__ import annotations

import csv
import hashlib
import json
import re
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


PARITY_KIND = "m6_stream_parity"
_ENTRY_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._\-]*")  # same rule as training/ledger.py run ids
_HEX64 = re.compile(r"[0-9a-f]{64}")


def _lf_sha256(path: Path) -> str:
    return hashlib.sha256(Path(path).read_bytes().replace(b"\r\n", b"\n")).hexdigest()


def _verify_parity_entry(rec: dict, ledger_dir: Path, expected_matrix_sha256: str) -> None:
    """A 'passed' gate record is only a pointer. Prove the pointed-to ledger entry exists inside ledger_dir,
    is byte-identical (LF-normalized) to what the gate recorded, and is a PASSED stream-parity run on THIS matrix."""
    expected = str(expected_matrix_sha256).lower()
    if not _HEX64.fullmatch(expected):
        raise LabelGateError("expected matrix SHA-256 must be 64 lowercase hex characters")
    name = rec.get("ledger_entry")
    if not isinstance(name, str) or not _ENTRY_NAME.fullmatch(name) or ".." in name:
        raise LabelGateError("gate record ledger_entry must be a plain ledger run id "
                             "([A-Za-z0-9][A-Za-z0-9._-]*, no path separators, no '..')")
    want_sha = rec.get("ledger_entry_sha256_lf")
    if not isinstance(want_sha, str) or not _HEX64.fullmatch(want_sha):
        raise LabelGateError("a 'passed' gate record must carry ledger_entry_sha256_lf (64 lowercase hex)")
    root = Path(ledger_dir).resolve()
    path = (root / f"{name}.json").resolve()
    if root not in path.parents:
        raise LabelGateError("ledger_entry resolves outside the ledger directory")
    if not path.is_file():
        raise LabelGateError(f"ledger entry {name!r} does not exist in the ledger directory")
    if _lf_sha256(path) != want_sha:
        raise LabelGateError("ledger entry content does not match ledger_entry_sha256_lf (entry altered after the gate)")
    try:
        entry = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        raise LabelGateError(f"ledger entry unreadable: {e}") from None
    if not isinstance(entry, dict) or entry.get("kind") != PARITY_KIND:
        raise LabelGateError(f"ledger entry kind must be {PARITY_KIND!r}")
    if entry.get("status") != "passed":
        raise LabelGateError("ledger entry status is not 'passed'")
    if entry.get("matrix_sha256") != expected:
        raise LabelGateError("ledger entry was produced for a different matrix_sha256")


def _check_gate_record(path: Path, *, ledger_dir: Path, expected_matrix_sha256: str) -> dict:
    try:
        rec = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        raise LabelGateError(f"gate record unreadable: {e}") from None
    if not isinstance(rec, dict) or rec.get("gate") != "stream_parity":
        raise LabelGateError("gate record must be an object with gate == 'stream_parity'")
    status = rec.get("status")
    if status == "passed":
        _verify_parity_entry(rec, ledger_dir, expected_matrix_sha256)
    elif status == "waiver":
        if not str(rec.get("reason", "")).strip():
            raise LabelGateError("a 'waiver' gate record must state the reason")
    else:
        raise LabelGateError(f"gate status must be 'passed' or 'waiver', got {status!r}")
    return rec


def load_validation_labels(csv_path: Path, *, gate_record_path: Path, ledger_dir: Path,
                           expected_matrix_sha256: str) -> Dict[str, int]:
    """Refuses to read any VALIDATION label without a valid gate record.

    A 'passed' record is accepted only if the parity ledger entry it names verifies (see _verify_parity_entry)."""
    _check_gate_record(gate_record_path, ledger_dir=ledger_dir, expected_matrix_sha256=expected_matrix_sha256)
    return _read_labels(csv_path, VALIDATION_DT_MIN, VALIDATION_DT_MAX)
