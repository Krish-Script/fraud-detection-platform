"""Fail-closed loading of the frozen reference model for serving.

Every step either passes or raises ``ArtifactError``; the caller (application startup) must not continue past an
error. Order matters: the pickle inside ``model.joblib`` is code execution on load, so the file's SHA-256 is verified
against the (itself pinned) fit ledger BEFORE ``joblib.load`` is called, and the object is loaded from the very bytes
that were hashed (no hash-then-reopen race).

Trust chain:  FRAUD_FIT_LEDGER_SHA256_LF (operator pin) -> fit ledger -> model / vocabulary hashes.

This module imports no label, evaluation or training code (it deliberately does not import ``training.evaluate``).
"""
from __future__ import annotations

import hashlib
import importlib.metadata
import io
import json
import platform
from dataclasses import dataclass
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Any, Dict, List, Optional

from features.model_input import MODEL_INPUT_COLUMNS, Card4Encoder

FEATURE_CONTRACT_VERSION = "1.8"
FIT_LEDGER_KIND = "m6_baseline_fit"

# M6 baseline spec §6 (FROZEN). A model fitted with any other value is a different model version.
FROZEN_HGB_PARAMS: Dict[str, Any] = {
    "loss": "log_loss", "learning_rate": 0.1, "max_iter": 100, "max_leaf_nodes": 31, "max_depth": None,
    "min_samples_leaf": 20, "l2_regularization": 0.0, "max_features": 1.0, "max_bins": 255,
    "categorical_features": ["card4"], "interaction_cst": None, "monotonic_cst": None, "warm_start": False,
    "early_stopping": False, "scoring": "loss", "validation_fraction": 0.1, "n_iter_no_change": 10,
    "tol": 1e-07, "class_weight": None, "random_state": 42, "verbose": 0,
}


class ArtifactError(RuntimeError):
    """Startup verification failed. The service must not start."""


@dataclass(frozen=True)
class LoadedModel:
    model: Any
    encoder: Card4Encoder
    model_id: str
    model_sha256: str
    card4_vocabulary_sha256: str
    card4_vocabulary_file_sha256: str
    fit_ledger_sha256_lf: str
    feature_contract_version: str
    frequency_table_version: str
    frequency_table_sha256: Optional[str]
    scikit_learn_version: str


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_lf_normalized(data: bytes) -> str:
    """SHA-256 after CRLF -> LF, the repository's convention for text artifacts pinned across Windows/Linux."""
    return sha256_hex(data.replace(b"\r\n", b"\n"))


def _require(cond: bool, msg: str) -> None:
    if not cond:
        raise ArtifactError(msg)


def _get(d: Any, *path: str) -> Any:
    cur = d
    for p in path:
        if not isinstance(cur, dict) or p not in cur:
            raise ArtifactError(f"fit ledger is missing {'.'.join(path)!r}")
        cur = cur[p]
    return cur


def _unique_value(d: Any, key: str, *, required: bool) -> Optional[Any]:
    """Value of ``key`` wherever it occurs in the ledger; all occurrences must agree (exact path not assumed)."""
    found: List[Any] = []

    def walk(x: Any) -> None:
        if isinstance(x, dict):
            for k, v in x.items():
                if k == key:
                    found.append(v)
                walk(v)
        elif isinstance(x, list):
            for v in x:
                walk(v)

    walk(d)
    distinct = {json.dumps(v, sort_keys=True) for v in found}
    if not found:
        if required:
            raise ArtifactError(f"fit ledger has no {key!r}")
        return None
    if len(distinct) != 1:
        raise ArtifactError(f"fit ledger has conflicting values for {key!r}")
    return found[0]


def _basename_in(model_dir: Path, ledger_value: Any, what: str) -> Path:
    """Resolve a ledger-recorded file name to a file directly inside ``model_dir``.

    Only the final path component is used, so a ledger value can never point outside the model directory; the file's
    bytes are bound by the SHA-256 checks regardless of where the name came from.
    """
    _require(isinstance(ledger_value, str) and ledger_value != "", f"fit ledger {what} must be a non-empty string")
    for flavour in (PurePosixPath, PureWindowsPath):
        parts = flavour(ledger_value).parts
        _require(".." not in parts, f"fit ledger {what} contains a '..' component")
    name = PurePosixPath(ledger_value.replace("\\", "/")).name
    _require(name not in ("", ".", ".."), f"fit ledger {what} has no file name")
    path = model_dir / name
    _require(path.is_file(), f"{what} {name!r} not found in the model directory")
    root = model_dir.resolve()
    _require(root in path.resolve().parents, f"{what} resolves outside the model directory")
    return path


def _check_pins(fit: Dict[str, Any]) -> None:
    pins = _get(fit, "environment", "direct_pins_installed")
    if isinstance(pins, list):
        items = []
        for e in pins:
            _require(isinstance(e, str) and "==" in e, "fit ledger direct_pins_installed entries must be 'name==version'")
            items.append(tuple(e.split("==", 1)))
    else:
        _require(isinstance(pins, dict) and pins, "fit ledger direct_pins_installed must be a non-empty mapping")
        items = list(pins.items())
    for name, want in items:
        try:
            have = importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:
            raise ArtifactError(f"required package {name!r} is not installed") from None
        _require(have == want, f"installed {name}=={have} but the fit ledger recorded {want}")
    want_py = _get(fit, "environment", "python")
    _require(platform.python_version() == want_py,
             f"python {platform.python_version()} but the fit ledger recorded {want_py}")
    import sklearn
    _require(sklearn.__version__ == _get(fit, "scikit_learn_version"),
             f"scikit-learn {sklearn.__version__} but the fit ledger recorded {_get(fit, 'scikit_learn_version')}")


def _check_model(model: Any) -> None:
    from sklearn.ensemble import HistGradientBoostingClassifier
    _require(type(model) is HistGradientBoostingClassifier, f"model is a {type(model).__name__}, expected HistGradientBoostingClassifier")
    _require(list(model.feature_names_in_) == list(MODEL_INPUT_COLUMNS), "model feature_names_in_ differ from MODEL_INPUT_COLUMNS")
    _require(int(model.n_features_in_) == len(MODEL_INPUT_COLUMNS) == 16, "model n_features_in_ is not 16")
    _require([int(c) for c in model.classes_] == [0, 1], "model classes_ is not [0, 1]")
    got = model.get_params()
    for key, want in FROZEN_HGB_PARAMS.items():
        _require(key in got, f"model has no parameter {key!r}")
        g = got[key]
        if isinstance(want, list):
            g = list(g) if g is not None else g
        _require(g == want and type(g) is type(want), f"model parameter {key}={g!r}, frozen spec says {want!r}")


def load_artifacts(*, fit_ledger: Path, model_dir: Path, fit_ledger_sha256_lf: str) -> LoadedModel:
    fit_ledger, model_dir = Path(fit_ledger), Path(model_dir)
    _require(model_dir.is_dir(), "model directory does not exist")
    _require(fit_ledger.is_file(), "fit ledger does not exist")

    # 1. Operator pin -> ledger. Nothing else is trusted until this passes.
    ledger_bytes = fit_ledger.read_bytes()
    got = sha256_lf_normalized(ledger_bytes)
    _require(got == fit_ledger_sha256_lf, f"fit ledger LF-SHA-256 {got} does not match the pin")
    try:
        fit = json.loads(ledger_bytes.decode("utf-8"))
    except ValueError:
        raise ArtifactError("fit ledger is not valid JSON") from None
    _require(isinstance(fit, dict), "fit ledger is not a JSON object")

    # 2. Ledger identity.
    _require(fit.get("kind") == FIT_LEDGER_KIND, f"fit ledger kind is not {FIT_LEDGER_KIND!r}")
    _require(fit.get("feature_contract_version") == FEATURE_CONTRACT_VERSION,
             f"fit ledger feature_contract_version is not {FEATURE_CONTRACT_VERSION!r}")
    _require(list(fit.get("model_inputs", [])) == list(MODEL_INPUT_COLUMNS), "fit ledger model_inputs differ from MODEL_INPUT_COLUMNS")
    model_id = _get(fit, "run_id")
    _require(isinstance(model_id, str) and model_id, "fit ledger run_id must be a non-empty string")
    freq_version = _unique_value(fit, "frequency_table_version", required=True)
    _require(isinstance(freq_version, str) and freq_version, "fit ledger frequency_table_version must be a non-empty string")
    freq_sha = _unique_value(fit, "frequency_table_sha256", required=False)

    # 3. Environment (same pins the fit and the evaluation were run under).
    _check_pins(fit)

    # 4. Model bytes: hash first, load only afterwards, from the same bytes.
    model_path = _basename_in(model_dir, _get(fit, "model", "file"), "model file")
    model_bytes = model_path.read_bytes()
    model_sha = sha256_hex(model_bytes)
    _require(model_sha == _get(fit, "model", "sha256"), "model.joblib SHA-256 does not match the fit ledger")
    import joblib
    try:
        model = joblib.load(io.BytesIO(model_bytes))
    except Exception as e:  # a verified file that still fails to load is an environment problem; fail closed
        raise ArtifactError(f"verified model.joblib failed to load ({type(e).__name__})") from None

    # 5. Vocabulary: both recorded hashes (file bytes incl. trailing newline; canonical content).
    vocab_path = _basename_in(model_dir, _get(fit, "model", "card4_vocabulary_file"), "card4 vocabulary file")
    vocab_bytes = vocab_path.read_bytes()
    vocab_file_sha = sha256_hex(vocab_bytes)
    _require(vocab_file_sha == _get(fit, "model", "card4_vocabulary_file_sha256"),
             "card4 vocabulary file SHA-256 does not match the fit ledger")
    try:
        encoder = Card4Encoder.from_json(vocab_bytes.decode("utf-8"))
    except Exception as e:
        raise ArtifactError(f"card4 vocabulary failed to parse ({type(e).__name__})") from None
    vocab_sha = encoder.sha256()
    _require(vocab_sha == _get(fit, "card4_vocabulary_sha256"),
             "card4 vocabulary content SHA-256 does not match the fit ledger")

    # 6. Model structure.
    _check_model(model)

    import sklearn
    return LoadedModel(
        model=model, encoder=encoder, model_id=model_id, model_sha256=model_sha,
        card4_vocabulary_sha256=vocab_sha, card4_vocabulary_file_sha256=vocab_file_sha,
        fit_ledger_sha256_lf=got, feature_contract_version=FEATURE_CONTRACT_VERSION,
        frequency_table_version=freq_version, frequency_table_sha256=freq_sha,
        scikit_learn_version=sklearn.__version__,
    )
