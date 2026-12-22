"""Fail-closed startup: every verification step must refuse, and the pickle must never be loaded before its hash passes."""
import json

import pytest

try:
    from serving_support import FREQ_VERSION, build_fixture
except ImportError:
    from tests.serving_support import FREQ_VERSION, build_fixture

import inference.artifacts as A
from api.settings import Settings, SettingsError
from inference.artifacts import ArtifactError, load_artifacts, sha256_lf_normalized


def _load(fx, pin=None):
    return load_artifacts(fit_ledger=fx.fit_ledger, model_dir=fx.model_dir, fit_ledger_sha256_lf=pin or fx.pin)


@pytest.fixture()
def fx(tmp_path):
    return build_fixture(tmp_path / "m")


def _repin(fx, mutate):
    """Rewrite the ledger (so the operator pin stays valid) to isolate the check under test."""
    d = json.loads(fx.fit_ledger.read_bytes())
    mutate(d)
    b = (json.dumps(d, indent=2, sort_keys=True) + "\n").encode()
    fx.fit_ledger.write_bytes(b)
    return sha256_lf_normalized(b)


def test_loads_and_reports_provenance(fx):
    m = _load(fx)
    assert m.model_id == "fit-fixture-0001"
    assert m.frequency_table_version == FREQ_VERSION and m.frequency_table_sha256 == "ab" * 32
    assert m.fit_ledger_sha256_lf == fx.pin
    assert m.card4_vocabulary_sha256 == fx.encoder.sha256()


def test_crlf_checkout_of_the_ledger_still_matches_the_lf_pin(fx):
    fx.fit_ledger.write_bytes(fx.fit_ledger.read_bytes().replace(b"\n", b"\r\n"))
    _load(fx)


def test_wrong_pin_refused(fx):
    with pytest.raises(ArtifactError, match="does not match the pin"):
        _load(fx, pin="0" * 64)


def test_tampered_ledger_refused(fx):
    fx.fit_ledger.write_bytes(fx.fit_ledger.read_bytes().replace(b"fit-fixture-0001", b"fit-fixture-0002"))
    with pytest.raises(ArtifactError, match="does not match the pin"):
        _load(fx)


def test_tampered_model_refused_and_pickle_never_loaded(fx, monkeypatch):
    p = fx.model_dir / "model.joblib"
    b = bytearray(p.read_bytes())
    b[len(b) // 2] ^= 0x01
    p.write_bytes(bytes(b))
    import joblib

    def boom(*a, **k):
        raise AssertionError("joblib.load was called before the SHA-256 check passed")
    monkeypatch.setattr(joblib, "load", boom)
    with pytest.raises(ArtifactError, match=r"model\.joblib SHA-256"):
        _load(fx)


def test_tampered_vocabulary_file_refused(fx):
    p = fx.model_dir / "card4_vocabulary.json"
    p.write_bytes(p.read_bytes().rstrip(b"\n"))  # the trailing newline is part of the recorded file hash
    with pytest.raises(ArtifactError, match="vocabulary file SHA-256"):
        _load(fx)


def test_vocabulary_content_hash_checked_independently_of_file_hash(fx):
    pin = _repin(fx, lambda d: d.__setitem__("card4_vocabulary_sha256", "f" * 64))
    with pytest.raises(ArtifactError, match="vocabulary content SHA-256"):
        _load(fx, pin)


@pytest.mark.parametrize("mutate,match", [
    (lambda d: d.__setitem__("kind", "m6_baseline_eval"), "kind"),
    (lambda d: d.__setitem__("feature_contract_version", "1.7"), "feature_contract_version"),
    (lambda d: d.__setitem__("model_inputs", d["model_inputs"][::-1]), "model_inputs"),
    (lambda d: d["environment"]["direct_pins_installed"].__setitem__("numpy", "0.0.1"), "numpy"),
    (lambda d: d["environment"].__setitem__("python", "2.7.18"), "python"),
    (lambda d: d.__setitem__("scikit_learn_version", "0.0.1"), "scikit-learn"),
    (lambda d: d["model"].__setitem__("sha256", "e" * 64), r"model\.joblib SHA-256"),
    (lambda d: d["model"].__setitem__("file", "../outside/model.joblib"), r"\.\."),
    (lambda d: d["model"].__setitem__("file", "no_such_model.joblib"), "not found"),
    (lambda d: d.pop("run_id"), "run_id"),
    (lambda d: d.pop("frequency_table"), "frequency_table_version"),
    (lambda d: d["environment"].pop("direct_pins_installed"), "direct_pins_installed"),
])
def test_ledger_checks_refuse(fx, mutate, match):
    pin = _repin(fx, mutate)
    with pytest.raises(ArtifactError, match=match):
        _load(fx, pin)


def test_model_with_non_frozen_hyperparameters_refused(tmp_path):
    fx2 = build_fixture(tmp_path / "m2", params_override={"max_iter": 50})
    with pytest.raises(ArtifactError, match="max_iter"):
        _load(fx2)


def test_missing_directory_or_ledger_refused(fx, tmp_path):
    with pytest.raises(ArtifactError):
        load_artifacts(fit_ledger=fx.fit_ledger, model_dir=tmp_path / "nope", fit_ledger_sha256_lf=fx.pin)
    with pytest.raises(ArtifactError):
        load_artifacts(fit_ledger=tmp_path / "nope.json", model_dir=fx.model_dir, fit_ledger_sha256_lf=fx.pin)


def test_settings_require_all_variables_and_a_hex_pin():
    ok = {"FRAUD_MODEL_DIR": "m", "FRAUD_FIT_LEDGER": "l.json", "FRAUD_FIT_LEDGER_SHA256_LF": "a" * 64}
    assert Settings.from_env(ok).fit_ledger_sha256_lf == "a" * 64
    for k in ok:
        with pytest.raises(SettingsError, match=k):
            Settings.from_env({kk: v for kk, v in ok.items() if kk != k})
    for bad in ("A" * 63, "g" * 64, ""):
        with pytest.raises(SettingsError):
            Settings.from_env({**ok, "FRAUD_FIT_LEDGER_SHA256_LF": bad})
