"""Model-input boundary and shared preprocessing (feature_contract.md section E, C-3).

One function builds the model frame for training and for inference. The 16 inputs are exactly those in
``MODEL_INPUT_COLUMNS``; identifiers, timestamps, versions and labels are never inputs.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Dict, Iterable, List, Optional, Sequence

import numpy as np

from .offline_builder import FeatureMatrix

MODEL_INPUT_COLUMNS = (
    "freq_card1", "freq_card2", "freq_card3", "freq_card5", "freq_addr1", "freq_addr2",
    "transaction_amt", "card4", "identity_info_present", "entity_key_has_missing_component",
    "amount_zscore_vs_entity_history", "entity_amount_history_sufficient", "txn_count_1h",
    "txn_count_24h", "entity_has_prior_txn", "time_since_entity_last_txn_seconds",
)
BOOLEAN_INPUTS = ("identity_info_present", "entity_key_has_missing_component",
                  "entity_amount_history_sufficient", "entity_has_prior_txn")
CATEGORICAL_INPUTS = ["card4"]
FORBIDDEN_INPUTS = ("schema_version", "feature_contract_version", "frequency_table_version", "transaction_id",
                    "transaction_dt", "computed_at_utc", "split_is_validation", "isFraud")


@dataclass(frozen=True)
class Card4Encoder:
    """Exact non-null TRAIN strings, sorted, -> integer codes 0..m-1. Null and unseen -> NaN."""
    vocabulary: tuple

    @staticmethod
    def fit(values: Iterable[Optional[str]]) -> "Card4Encoder":
        return Card4Encoder(tuple(sorted({v for v in values if v is not None})))

    def transform(self, values: Sequence[Optional[str]]) -> np.ndarray:
        code: Dict[str, int] = {v: i for i, v in enumerate(self.vocabulary)}
        return np.array([float(code[v]) if (v is not None and v in code) else np.nan for v in values],
                        dtype="float64")

    def to_json(self) -> str:
        return json.dumps({"card4_vocabulary": list(self.vocabulary)}, sort_keys=True, ensure_ascii=True)

    def sha256(self) -> str:
        return hashlib.sha256(self.to_json().encode("ascii")).hexdigest()

    @staticmethod
    def from_json(text: str) -> "Card4Encoder":
        return Card4Encoder(tuple(json.loads(text)["card4_vocabulary"]))


def build_model_frame(matrix: FeatureMatrix, encoder: Card4Encoder, rows: Optional[np.ndarray] = None):
    """16-column pandas DataFrame in MODEL_INPUT_COLUMNS order. ``rows`` is an optional boolean/index mask."""
    import pandas as pd  # imported lazily so the builder itself has no pandas dependency

    sel = slice(None) if rows is None else rows
    data = {}
    for name in MODEL_INPUT_COLUMNS:
        if name == "card4":
            data[name] = encoder.transform(list(matrix.columns["card4"][sel]))
        elif name in BOOLEAN_INPUTS:
            data[name] = matrix.columns[name][sel].astype("int8")
        else:
            data[name] = matrix.columns[name][sel]
    frame = pd.DataFrame(data, columns=list(MODEL_INPUT_COLUMNS))
    assert list(frame.columns) == list(MODEL_INPUT_COLUMNS)
    assert not set(frame.columns) & set(FORBIDDEN_INPUTS)
    return frame
