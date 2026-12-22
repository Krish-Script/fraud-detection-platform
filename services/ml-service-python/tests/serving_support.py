"""Shared helpers for the M7 serving tests. Builds a tiny, real HistGradientBoostingClassifier fixture with the
frozen hyperparameters and a matching fit-ledger so the loader's checks run for real. Not a model-quality fixture."""
from __future__ import annotations

import importlib.metadata
import io
import json
import platform
from dataclasses import dataclass
from pathlib import Path

import joblib
import numpy as np

from features.model_input import MODEL_INPUT_COLUMNS, Card4Encoder, build_model_frame
from inference.artifacts import FROZEN_HGB_PARAMS, sha256_hex, sha256_lf_normalized
from inference.schema import FeatureVector, loads_strict, parse_score_request
from inference.scorer import to_matrix

FREQ_VERSION = "freq-fixture-1"

BASE = {
    "schema_version": "1.0.0", "feature_contract_version": "1.8", "frequency_table_version": FREQ_VERSION,
    "transaction_id": "3663549", "transaction_dt": 7519002, "computed_at_utc": "2026-09-13T14:02:31.402Z",
    "freq_card1": 0.014221, "freq_card2": 0.002983, "freq_card3": 0.041007, "freq_card5": 0.006654,
    "freq_addr1": 0.000912, "freq_addr2": 0.088341, "transaction_amt": 128.5, "card4": "visa",
    "identity_info_present": False, "entity_key_has_missing_component": False,
    "amount_zscore_vs_entity_history": 0.0, "entity_amount_history_sufficient": False,
    "txn_count_1h": 0, "txn_count_24h": 3, "entity_has_prior_txn": True,
    "time_since_entity_last_txn_seconds": 4521,
}


def vec(**over) -> dict:
    d = dict(BASE)
    d.update(over)
    return d


def encode(d: dict) -> bytes:
    return json.dumps(d, separators=(",", ":")).encode("utf-8")


def parse(body: bytes, **kw) -> FeatureVector:
    return parse_score_request(body, expected_feature_contract_version="1.8",
                               expected_frequency_table_version=kw.get("freq", FREQ_VERSION))


def _random_vectors(n: int, seed: int = 0):
    rng = np.random.RandomState(seed)
    out = []
    for i in range(n):
        has_prior = bool(rng.rand() < 0.7)
        suff = bool(has_prior and rng.rand() < 0.5)
        out.append(parse(encode(vec(
            transaction_id=str(1000 + i), transaction_dt=1000 + i,
            freq_card1=float(rng.uniform(0.001, 0.2)), freq_card2=float(rng.uniform(0.001, 0.2)),
            freq_card3=float(rng.uniform(0.001, 0.2)), freq_card5=float(rng.uniform(0.001, 0.2)),
            freq_addr1=float(rng.uniform(0.001, 0.2)), freq_addr2=float(rng.uniform(0.001, 0.2)),
            transaction_amt=float(rng.lognormal(4, 1)), card4=[None, "visa", "mastercard", "discover"][rng.randint(4)],
            identity_info_present=bool(rng.rand() < 0.3), entity_key_has_missing_component=bool(rng.rand() < 0.1),
            amount_zscore_vs_entity_history=float(rng.normal()) if suff else 0.0,
            entity_amount_history_sufficient=suff,
            txn_count_1h=int(rng.randint(0, 4)) if has_prior else 0,
            txn_count_24h=int(rng.randint(4, 9)) if has_prior else 0,
            entity_has_prior_txn=has_prior,
            time_since_entity_last_txn_seconds=int(rng.randint(1, 90000)) if has_prior else -1))))
    return out


@dataclass
class Fixture:
    model_dir: Path
    fit_ledger: Path
    pin: str
    ledger: dict
    model: object
    encoder: Card4Encoder
    vectors: list


def _fit_encoder(values):
    try:
        return Card4Encoder.fit(values)
    except TypeError:
        enc = Card4Encoder()
        got = enc.fit(values)
        return got if got is not None else enc


def build_fixture(tmp: Path, *, params_override: dict | None = None, mutate_ledger=None) -> Fixture:
    from sklearn.ensemble import HistGradientBoostingClassifier
    tmp.mkdir(parents=True, exist_ok=True)
    vectors = _random_vectors(500)
    enc = _fit_encoder([v.card4 for v in vectors])
    frame = build_model_frame(to_matrix(vectors), enc)
    y = (np.array([v.transaction_amt for v in vectors]) > np.median([v.transaction_amt for v in vectors])).astype(int)
    y[::7] = 1 - y[::7]
    params = dict(FROZEN_HGB_PARAMS)
    params.update(params_override or {})
    model = HistGradientBoostingClassifier(**params).fit(frame, y)

    buf = io.BytesIO()
    joblib.dump(model, buf)
    model_bytes = buf.getvalue()
    vocab_bytes = (enc.to_json() + "\n").encode("utf-8")
    (tmp / "model.joblib").write_bytes(model_bytes)
    (tmp / "card4_vocabulary.json").write_bytes(vocab_bytes)

    import sklearn
    pins = {n: importlib.metadata.version(n) for n in
            ("fastapi", "joblib", "narwhals", "numpy", "pandas", "pydantic", "pytest", "scikit-learn", "scipy",
             "starlette", "threadpoolctl")}
    ledger = {
        "kind": "m6_baseline_fit", "run_id": "fit-fixture-0001", "feature_contract_version": "1.8",
        "model_inputs": list(MODEL_INPUT_COLUMNS), "scikit_learn_version": sklearn.__version__,
        "environment": {"python": platform.python_version(), "direct_pins_installed": pins},
        "model": {"file": "models/fit-fixture-0001/model.joblib", "sha256": sha256_hex(model_bytes),
                  "card4_vocabulary_file": "card4_vocabulary.json",
                  "card4_vocabulary_file_sha256": sha256_hex(vocab_bytes)},
        "card4_vocabulary_sha256": enc.sha256(),
        "frequency_table": {"frequency_table_version": FREQ_VERSION, "frequency_table_sha256": "ab" * 32},
    }
    if mutate_ledger:
        mutate_ledger(ledger)
    ledger_bytes = (json.dumps(ledger, indent=2, sort_keys=True) + "\n").encode("utf-8")
    path = tmp / "fit-ledger.json"
    path.write_bytes(ledger_bytes)
    return Fixture(tmp, path, sha256_lf_normalized(ledger_bytes), ledger, model, enc, vectors)


def settings_for(fx: Fixture, pin: str | None = None):
    from api.settings import Settings
    return Settings(model_dir=fx.model_dir, fit_ledger=fx.fit_ledger, fit_ledger_sha256_lf=pin or fx.pin)
