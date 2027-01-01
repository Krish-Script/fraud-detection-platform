# ML Service (Python)

FastAPI inference service, plus the offline feature, training and evaluation code.

| Directory | Content |
| --- | --- |
| `api/` | `POST /v1/score`, `GET /health` |
| `inference/` | Artifact verification, strict request parsing, scoring |
| `features/` | Offline feature building and parity harnesses |
| `training/` | Baseline fit and gated evaluation |

The service returns a probability and provenance. It never returns a decision, consumes Kafka or
writes to a database (contract §4.2). There is no drift code yet.

## Environment

Python 3.11.7. Serving dependencies are pinned in `requirements.serving.lock.txt`. The separate
`requirements.lock.txt` is pinned by the fit and evaluation ledgers and must not be edited.

## Run

All three variables are required. Relative paths are resolved from the directory `uvicorn` starts in,
here `services/ml-service-python`; `models/` and `experiments/` are at the repository root.

| Variable | Value |
| --- | --- |
| `FRAUD_MODEL_DIR` | The directory of the one fitted run, for example `../../models/fit-20261214T145932Z-4e625c3f` (not the `models` directory itself) |
| `FRAUD_FIT_LEDGER` | That run's ledger file, for example `../../experiments/ledger/fit-20261214T145932Z-4e625c3f.json` |
| `FRAUD_FIT_LEDGER_SHA256_LF` | SHA-256 of the ledger with line endings normalised to LF |

From this directory:

```
uvicorn api.app:create_app --factory --host 127.0.0.1 --port 8000
```

At startup the service verifies the ledger hash, model and vocabulary hashes, the Python version and
the direct package versions recorded in the ledger, and exits on any failure. It does **not** verify
the serving lockfile, transitive packages or the operating system.

## Linux container

From the repository root:

```
docker build -f services/ml-service-python/Dockerfile -t fraud-ml-service .
```

The image holds the serving modules and the packages in `requirements.serving.lock.txt`. Mount the
run's model directory and ledger file read-only and set the three `FRAUD_*` variables to the
in-container paths. The same startup checks apply. A new serving module must be added to the root
`.dockerignore`, or the build's import check fails. Publish the port on loopback only.

Probabilities from this image are not bit-identical to the Windows host: the M9 serving-parity rerun
failed its hash gate (`docs/validation/m9_container_validation.md`).

## Limitation

Python does not validate the timestamp format of `computed_at_utc` and may return `200` for a
malformed value. The Java scorer rejects such a record and does not commit it. Stricter validation
is deferred.

## Tests

```
python -m pytest
```
