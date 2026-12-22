"""Shared scoring core: validated ``FeatureVector`` rows -> float64 ``predict_proba[:, 1]``.

Preprocessing is NOT re-implemented here. The columns are packed into a ``FeatureMatrix`` and passed through the same
``features.model_input.build_model_frame`` the training and evaluation code use (M6 spec §4: the only place
preprocessing happens). Column dtypes follow the offline matrix: float64, int64, bool, object (``card4``).

Used both by the HTTP endpoint (one row) and the serving-parity harness (a whole window in one call), so both
exercise identical code.
"""
from __future__ import annotations

from typing import Sequence

import numpy as np

from features.model_input import MODEL_INPUT_COLUMNS, build_model_frame
from features.offline_builder import FeatureMatrix

from inference.schema import BOOL_FIELDS, FLOAT_FIELDS, INT_FIELDS, FeatureVector

_PACKED = set(FLOAT_FIELDS) | set(INT_FIELDS) | set(BOOL_FIELDS) | {"card4"}
if _PACKED != set(MODEL_INPUT_COLUMNS):  # fail at import, not at the first request
    raise ImportError("serving column set differs from features.model_input.MODEL_INPUT_COLUMNS: "
                      f"{sorted(_PACKED ^ set(MODEL_INPUT_COLUMNS))}")


def to_matrix(vectors: Sequence[FeatureVector]) -> FeatureMatrix:
    cols = {}
    for name in FLOAT_FIELDS:
        cols[name] = np.array([getattr(v, name) for v in vectors], dtype=np.float64)
    for name in INT_FIELDS:
        cols[name] = np.array([getattr(v, name) for v in vectors], dtype=np.int64)
    for name in BOOL_FIELDS:
        cols[name] = np.array([getattr(v, name) for v in vectors], dtype=np.bool_)
    card4 = np.empty(len(vectors), dtype=object)
    for i, v in enumerate(vectors):
        card4[i] = v.card4
    cols["card4"] = card4
    return FeatureMatrix(columns=cols)


class Scorer:
    def __init__(self, model, encoder):
        self._model = model
        self._encoder = encoder

    def score(self, vectors: Sequence[FeatureVector]) -> np.ndarray:
        """One ``predict_proba`` call over all rows; returns a float64 vector."""
        if len(vectors) == 0:
            return np.empty(0, dtype=np.float64)
        frame = build_model_frame(to_matrix(vectors), self._encoder)
        proba = self._model.predict_proba(frame)[:, 1]
        return np.ascontiguousarray(proba, dtype=np.float64)

    def score_one(self, vector: FeatureVector) -> float:
        return float(self.score([vector])[0])
