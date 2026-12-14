"""Shared, label-free verification of the feature matrix and its builder report (spec sections 5 and 8)."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Dict, Tuple

import numpy as np

from features.matrix_io import load_matrix_npz
from features.offline_builder import FEATURE_CONTRACT_DOCUMENT_COMMIT, FEATURE_CONTRACT_VERSION, FeatureMatrix

from .ledger import sha256_file


class InputError(Exception):
    pass


def load_verified_matrix(matrix_path: Path, builder_report_path: Path, *,
                         matrix_sha256: str) -> Tuple[FeatureMatrix, Dict[str, object]]:
    report = json.loads(Path(builder_report_path).read_text(encoding="utf-8"))
    if report.get("kind") != "m6_offline_feature_matrix":
        raise InputError("builder report has the wrong kind")
    if report.get("labels_loaded") is not False:
        raise InputError("builder report must state labels_loaded == false")
    if report.get("feature_contract_version") != FEATURE_CONTRACT_VERSION:
        raise InputError(f"feature_contract_version {report.get('feature_contract_version')!r} != "
                         f"{FEATURE_CONTRACT_VERSION!r}")
    if report.get("feature_contract_document_commit") != FEATURE_CONTRACT_DOCUMENT_COMMIT:
        raise InputError("feature_contract_document_commit does not match the recorded Revision 1.9 commit")
    if report.get("matrix_sha256") != matrix_sha256.lower():
        raise InputError("matrix_sha256 pin does not match the builder report")
    if sha256_file(matrix_path) != report.get("matrix_file_sha256"):
        raise InputError("matrix file SHA-256 does not match the builder report")
    matrix = load_matrix_npz(matrix_path, expected_matrix_sha256=matrix_sha256)
    is_val = matrix.columns["split_is_validation"]
    rows = report.get("rows", {})
    if (int((~is_val).sum()), int(is_val.sum())) != (rows.get("train"), rows.get("validation")):
        raise InputError("row counts in the matrix do not match the builder report")
    return matrix, report


def ids_as_strings(matrix: FeatureMatrix, mask: np.ndarray) -> list:
    return [str(int(x)) for x in matrix.columns["transaction_id"][mask]]
