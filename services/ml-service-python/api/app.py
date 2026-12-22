"""FastAPI application: ``POST /v1/score`` and ``GET /health`` (inter-service contract §4.2).

Run:  uvicorn api.app:create_app --factory --host 127.0.0.1 --port 8000

Java owns orchestration, the fraud decision and persistence; this service returns a probability plus provenance and
nothing else. Startup verifies every artifact and exits on any failure, so a running instance is always serving the
verified model. The request body is parsed from raw bytes (``inference.schema``), never via framework body binding.
"""
from __future__ import annotations

import json
from contextlib import asynccontextmanager
from typing import Any, Dict, Optional

from fastapi import FastAPI, Request
from fastapi.responses import Response

from api.settings import Settings
from inference.artifacts import LoadedModel, load_artifacts
from inference.schema import MAX_BODY_BYTES, InvalidRequest, VersionMismatch, parse_score_request
from inference.scorer import Scorer

SCORING_SCHEMA_VERSION = "1.0.0"


def _json(status: int, payload: Dict[str, Any]) -> Response:
    body = json.dumps(payload, separators=(",", ":"), allow_nan=False).encode("utf-8")
    return Response(content=body, status_code=status, media_type="application/json")


async def _read_body(request: Request) -> bytes:
    declared = request.headers.get("content-length")
    if declared is not None:
        try:
            if int(declared) > MAX_BODY_BYTES:
                raise InvalidRequest(f"body exceeds {MAX_BODY_BYTES} bytes")
        except ValueError:
            raise InvalidRequest("invalid Content-Length") from None
    chunks, total = [], 0
    async for chunk in request.stream():
        total += len(chunk)
        if total > MAX_BODY_BYTES:
            raise InvalidRequest(f"body exceeds {MAX_BODY_BYTES} bytes")
        chunks.append(chunk)
    return b"".join(chunks)


def create_app(settings: Optional[Settings] = None) -> FastAPI:
    settings = settings if settings is not None else Settings.from_env()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        loaded = load_artifacts(fit_ledger=settings.fit_ledger, model_dir=settings.model_dir,
                                fit_ledger_sha256_lf=settings.fit_ledger_sha256_lf)  # raises -> startup fails
        app.state.loaded = loaded
        app.state.scorer = Scorer(loaded.model, loaded.encoder)
        yield

    app = FastAPI(title="fraud-scoring", lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)

    @app.get("/health")
    async def health(request: Request) -> Response:
        m: LoadedModel = request.app.state.loaded
        return _json(200, {
            "status": "ok", "model_id": m.model_id, "model_sha256": m.model_sha256,
            "card4_vocabulary_sha256": m.card4_vocabulary_sha256,
            "fit_ledger_sha256_lf": m.fit_ledger_sha256_lf,
            "frequency_table_version": m.frequency_table_version,
            "frequency_table_sha256": m.frequency_table_sha256,
            "feature_contract_version": m.feature_contract_version,
            "scikit_learn_version": m.scikit_learn_version,
            "scoring_schema_version": SCORING_SCHEMA_VERSION,
        })

    @app.post("/v1/score")
    async def score(request: Request) -> Response:
        m: LoadedModel = request.app.state.loaded
        try:
            body = await _read_body(request)
            vector = parse_score_request(
                body, expected_feature_contract_version=m.feature_contract_version,
                expected_frequency_table_version=m.frequency_table_version)
        except VersionMismatch as e:
            return _json(409, {"error": "version_mismatch", "detail": str(e)})
        except InvalidRequest as e:
            return _json(422, {"error": "invalid_request", "detail": str(e)})
        probability = request.app.state.scorer.score_one(vector)  # synchronous: single in-flight request by design
        return _json(200, {
            "transaction_id": vector.transaction_id, "fraud_probability": probability,
            "model_id": m.model_id, "model_sha256": m.model_sha256,
            "feature_contract_version": m.feature_contract_version,
            "frequency_table_version": m.frequency_table_version,
            "scoring_schema_version": SCORING_SCHEMA_VERSION,
        })

    return app
