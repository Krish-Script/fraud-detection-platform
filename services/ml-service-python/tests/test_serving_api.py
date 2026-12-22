"""HTTP contract (inter-service contract §4.2) against a real fixture model."""
import json
import struct

import numpy as np
import pytest
from fastapi.testclient import TestClient

try:
    from serving_support import BASE, build_fixture, encode, settings_for, vec
except ImportError:
    from tests.serving_support import BASE, build_fixture, encode, settings_for, vec

from api.app import SCORING_SCHEMA_VERSION, create_app
from inference.artifacts import ArtifactError
from inference.scorer import Scorer


def bits(x: float) -> bytes:
    return struct.pack("<d", x)


@pytest.fixture(scope="module")
def fx(tmp_path_factory):
    return build_fixture(tmp_path_factory.mktemp("api") / "m")


@pytest.fixture()
def client(fx):
    with TestClient(create_app(settings_for(fx))) as c:
        yield c


def test_200_shape_and_no_decision_fields(client):
    r = client.post("/v1/score", content=encode(BASE))
    assert r.status_code == 200 and r.headers["content-type"].startswith("application/json")
    b = r.json()
    assert set(b) == {"transaction_id", "fraud_probability", "model_id", "model_sha256", "feature_contract_version",
                      "frequency_table_version", "scoring_schema_version"}
    assert b["transaction_id"] == "3663549" and b["model_id"] == "fit-fixture-0001"
    assert b["scoring_schema_version"] == SCORING_SCHEMA_VERSION == "1.0.0"
    assert 0.0 <= b["fraud_probability"] <= 1.0
    assert not {"is_fraud", "decision", "threshold", "model_version", "computed_at_utc"} & set(b)


def test_response_bytes_are_deterministic(client):
    a = client.post("/v1/score", content=encode(BASE)).content
    b = client.post("/v1/score", content=encode(BASE)).content
    assert a == b


def test_http_probability_is_bit_identical_to_batch_scoring(fx, client):
    scorer = Scorer(fx.model, fx.encoder)
    batch = scorer.score(fx.vectors)
    for i in list(range(0, len(fx.vectors), 37)) + [len(fx.vectors) - 1]:
        v = fx.vectors[i]
        body = encode(vec(**{k: getattr(v, k) for k in BASE if k not in ("computed_at_utc",)}))
        r = client.post("/v1/score", content=body)
        assert r.status_code == 200, r.text
        assert bits(r.json()["fraud_probability"]) == bits(float(batch[i])), i


def test_extra_keys_and_missing_content_type_are_fine(client):
    r = client.post("/v1/score", content=encode(vec(extra="x")), headers={"content-type": "text/plain"})
    assert r.status_code == 200


@pytest.mark.parametrize("body", [
    b"", b"{", b"[]", b'{"a":1,"a":2}',
    encode(vec()).replace(b"0.014221", b"NaN"),
    encode(vec()).replace(b'"freq_card1":0.014221', b'"freq_card1":1'),
    encode(vec(txn_count_1h=-3)),
    b" " * 70_000,
], ids=[
    "empty", "unclosed_brace", "array", "duplicate_key",
    "nan_token", "int_for_float", "negative_count", "oversize_70kb",
])
def test_422_invalid_request(client, body):
    r = client.post("/v1/score", content=body)
    assert r.status_code == 422
    assert r.json()["error"] == "invalid_request"


def test_oversize_declared_length_is_422(client):
    r = client.post("/v1/score", content=b"{" + b" " * 70_000 + b"}")
    assert r.status_code == 422


@pytest.mark.parametrize("over", [dict(schema_version="2.0.0"), dict(feature_contract_version="1.7"),
                                  dict(frequency_table_version="freq-other")])
def test_409_version_mismatch(client, over):
    r = client.post("/v1/score", content=encode(vec(**over)))
    assert r.status_code == 409 and r.json()["error"] == "version_mismatch"


def test_409_wins_over_422(client):
    r = client.post("/v1/score", content=encode(vec(feature_contract_version="1.7", freq_card1=7.0)))
    assert r.status_code == 409


def test_health_reports_verified_provenance(fx, client):
    r = client.get("/health")
    assert r.status_code == 200
    h = r.json()
    assert h["status"] == "ok" and h["model_id"] == "fit-fixture-0001"
    for k in ("model_sha256", "card4_vocabulary_sha256", "fit_ledger_sha256_lf", "frequency_table_version",
              "frequency_table_sha256", "feature_contract_version", "scikit_learn_version", "scoring_schema_version"):
        assert k in h
    assert h["fit_ledger_sha256_lf"] == fx.pin


def test_wrong_method_is_405(client):
    assert client.get("/v1/score").status_code == 405


def test_startup_fails_closed_on_bad_pin(fx):
    app = create_app(settings_for(fx, pin="0" * 64))
    with pytest.raises(ArtifactError):
        with TestClient(app):
            pass


def test_startup_fails_closed_on_tampered_model(tmp_path):
    fx2 = build_fixture(tmp_path / "t")
    p = fx2.model_dir / "model.joblib"
    p.write_bytes(p.read_bytes() + b"\x00")
    with pytest.raises(ArtifactError, match="SHA-256"):
        with TestClient(create_app(settings_for(fx2))):
            pass
