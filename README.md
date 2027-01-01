# Real-Time Transaction Fraud Detection Platform

A portfolio project: a streaming fraud-scoring pipeline built with Java (Spring Boot), Kafka, C++,
Python (FastAPI) and MongoDB, driven by historical replay of the IEEE-CIS dataset.

## Status

| Part | State |
| --- | --- |
| Pipeline: replay → Kafka → C++ features → Kafka → Java scorer → Python inference → MongoDB | Built. Verified on isolated scratch topics, stage by stage (M8 report). |
| Running replay, engine and scorer at the same time | Tested on the Windows host with scratch topics |
| Throughput and latency of the pipeline | Measured on one Windows host (below) |
| Application containers | Built, opt-in Compose `app` profile. Engine stream parity passed on TRAIN rows; Linux ML serving parity **failed** its bit-exact gate (`docs/validation/m9_container_validation.md`). |
| Transaction REST API | Deferred to V2 |
| Drift monitoring, delayed-label evaluation, retraining | V2, not built |

Scope decisions: `docs/architecture/m9_v1_scope.md`.

## Pipeline

```
train_transaction.csv
   │  Java gateway, replay mode (never reads isFraud)
   ▼
transaction.events        1 partition, infinite retention
   │  C++ feature engine (point-in-time features; always replays from offset 0)
   ▼
feature.vector            1 partition
   │  Java gateway, scoring mode ── POST /v1/score ──► Python inference service
   ▼
MongoDB: scored_transactions (features, probability, provenance, decision)
```

| Component | Location |
| --- | --- |
| Transaction gateway (Java) | `services/transaction-gateway-java/` |
| Feature engine (C++) | `services/feature-engine-cpp/` |
| Inference service and training code (Python) | `services/ml-service-python/` |
| Contracts and design records | `docs/architecture/` |
| Validation records | `docs/validation/` |
| Experiment ledger | `experiments/ledger/` |

## Measured performance (V1)

One Windows host (i5-12450H, 16 GB), one Kafka partition, one scorer processing one record at a time,
25,000 TRAIN rows (20,000 measured), medians of three runs.

| Input rate | End to end p50 | p95 | p99 |
| --- | --- | --- | --- |
| 17 records/s (50%) | 44 ms | 82 ms | 151 ms |
| 28 records/s (80%) | 95 ms | 906 ms | 1,610 ms |

Unpaced drain throughput was **35.1 records/s** (runs 32.8 to 36.7).

- All six paced runs are **burst-flagged**: replay start-up lateness above 100 ms at record index 1,
  in warm-up. They are retained under the pre-registered rule. This does not show that pacing was
  smooth afterwards.
- One unpaced run was rejected after the scorer could not connect to the inference service, and was
  repeated. The cause is not established.
- These are not capacity figures for other hardware or for more than one partition or scorer.

Full results: `docs/validation/m9_benchmark_validation.md`. Method, fixed before the runs:
`docs/validation/m9_preregistration.md`. Container parity, including a failed Linux ML check:
`docs/validation/m9_container_validation.md`.

## What the outputs mean

- The fraud decision is a **placeholder**: threshold `0.5`, recorded as
  `PLACEHOLDER_UNCALIBRATED`. It was not chosen from any evaluation. `FLAG` and `PASS` are not
  detection-quality results.
- No labels exist anywhere on the live path. The gateway does not read `isFraud`.
- FINAL HOLDOUT is sealed.

## Running it locally

A fresh clone **cannot** run the pipeline as is. These are not in Git:

- the IEEE-CIS CSVs (`data/raw/ieee-cis/`);
- the frequency table (`experiments/frequency_table_artifacts/`, built by
  `experiments/generate_frequency_table.py`);
- the fitted model directory (`models/`).

The inference service and the scorer pin one specific model by SHA-256, so a refitted model is
refused until the pins change. The engine checks the table file's bytes only when started with
`--frequency-table-sha256`.

Infrastructure:

```
docker compose up -d
```

Then create the topics and start each component as described in the service READMEs:

1. Create both topics with one partition and infinite retention (below).
2. Gateway in replay mode.
3. Feature engine.
4. Inference service.
5. Gateway in scoring mode.

Topic creation (use your own names for experiments):

```
docker exec fraud-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --topic demo-events --partitions 1 --replication-factor 1 --config retention.ms=-1 --config retention.bytes=-1
docker exec fraud-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --topic demo-features --partitions 1 --replication-factor 1 --config retention.ms=-1 --config retention.bytes=-1
```

Always pass the topic names to the engine. Without `--input-topic` and `--output-topic` it uses
`transaction.events` and `feature.vector`.

### Containers (optional `app` profile)

The inference service, engine, replay and scorer can also run as Linux containers. They need the same
model directory, ledger, frequency table and CSVs, all mounted read-only.

```
docker compose --profile app build
docker compose up -d
# create demo-events and demo-features (above), then:
docker compose --profile app up -d
docker compose --profile app down
```

The defaults are the `demo-*` topics and groups and the `fraud_demo` database. Override them with
`APP_EVENTS_TOPIC`, `APP_FEATURES_TOPIC`, `APP_ENGINE_GROUP`, `APP_SCORER_GROUP` and
`APP_MONGO_DATABASE`; `APP_REPLAY_DRY_RUN`, `APP_REPLAY_RATE`, `APP_STOP_AFTER_RECORDS` and
`APP_ML_PORT` are also read. Use empty topics for each run. **Never add `-v` to `down`**: it deletes
the Kafka and MongoDB volumes. These are not the audited host binaries. Container parity results and
their limits are in `docs/validation/m9_container_validation.md`: Linux probabilities are not
bit-identical to Windows.

## Topic retention

`transaction.events` needs `retention.ms=-1` because the engine rebuilds all state from offset 0.
Replay checks this and refuses to publish otherwise.

**Set `retention.ms=-1` on `feature.vector` too.** Nothing checks it. If records expire before the
scorer reads them, it continues from the earliest remaining offset and those records are never
scored, with no error. The M8 report records the existing `feature.vector` topic with its start and
end offsets both at `295270`, which means it holds no records.

To inspect a topic's settings:

```
docker exec fraud-kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server kafka:19092 --describe --entity-type topics --entity-name feature.vector
```

## Known limitations

**Event ordering (inter-service contract §4.1 item 6).** V1 relies on one Kafka partition and a
simulator that emits events in `transaction_dt` order. Kafka does not order events across
partitions, and this project has **not** solved ordering for a production system, which would need:

- partition-aware ordering;
- event-time processing;
- watermarks;
- handling of late-arriving events;
- correction or recomputation of window features affected by late events.

In V1 an event older than the last accepted one is skipped, logged and counted, and is then missing
from that entity's history.

**Other limits:**

- Delivery is at-least-once, idempotent by `transaction_id`. It is not exactly-once.
- The engine keeps all history in memory and replays the whole log on every start.
- One scorer instance only. No high availability.
- A stored prediction is keyed by `transaction_id` alone, so a second model version cannot score
  the same transaction into the same collection.
- Entity identity is a proxy key (`card1`, `card2`, `card3`, `card5`, `addr1`), not a verified
  customer or card identity.
- Local development only: plaintext Kafka, default MongoDB credentials, loopback ports.

## Drift

Natural drift in this dataset was not sufficient for the planned demonstration
(`experiments/stage1_dataset_viability/decision_record.md`), so the V2 concept-shift scenario will
use **injected synthetic drift**, and will be labelled as such. V1 injects none and monitors none.
