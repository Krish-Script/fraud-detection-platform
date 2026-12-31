# Milestone 9 — V1 Scope and Closure Plan

**Status:** decisions D1–D7 approved by the project owner. Nothing under "Planned" below is done or
measured until a validation record under `docs/validation/` says so.

**Baseline:** `0eca3ce`. The last validated behaviour is Milestone 8
(`docs/validation/m8_scoring_validation_report.md`, code at `5bfa971`).

---

## 1. What V1 is

```
CSV replay (Java) -> transaction.events -> feature engine (C++) -> feature.vector
    -> scoring consumer (Java) -> POST /v1/score (Python) -> decision (Java) -> MongoDB
```

The only transaction source in V1 is historical replay. The Java service is one application with
two mutually exclusive run modes: replay producer and scoring consumer.

## 2. Deferred to V2: Java Transaction API (D1)

`POST /v1/transactions` and `GET /v1/transactions/{id}` are **not** part of V1. The service has no
web server and no REST controller.

Reasons:

1. The feature engine requires non-decreasing `transaction_dt` in offset order
   (inter-service contract §5.3). An ad-hoc POST with an older value would be skipped as out of
   order, and one with a far-future value would cause every later, lower value to be skipped.
2. Replay refuses a non-empty topic, and `transaction.events` is the engine's replay history. A
   second writer would change what a restart rebuilds.
3. Scoring is asynchronous, so a POST needs a defined "accepted, not yet scored" contract.
4. `GET` could return only what `scored_transactions` holds, which omits the raw entity fields
   (contract §5.5).

Before building it, V2 has to settle ingestion ordering, the relationship between live and replayed
traffic, and the response contract.

## 3. What V1 persists

One collection, `scored_transactions`, keyed by `transaction_id`. Each document holds the feature
vector (parsed and as received), the probability, model and table provenance, the decision and the
source offset. V1 has no separate transaction, drift-event or model-version collections.

## 4. Approved Milestone 9 decisions

| ID | Decision |
| --- | --- |
| D1 | Defer the Transaction API to V2 (§2). |
| D2 | Add a Docker Compose `app` profile for the three services. Plain `docker compose up` still starts only Kafka and MongoDB. Models, tables and CSVs stay out of images and Git. The scorer has no restart policy (contract §4.2). |
| D3 | Measure unpaced drain throughput first, then paced latency at about 50% and 80% of that rate. |
| D4 | Code changes limited to `replay.rate-per-second`, Java monotonic stage timers, a CMake benchmark switch, Dockerfiles, `.dockerignore` and the Compose profile. |
| D5 | Benchmark on the Windows host with fresh one-partition infinite-retention scratch topics, dedicated consumer groups and scratch databases. TRAIN window only, no label access, no score or FLAG distributions, three repetitions per condition. Verify before and after that the real topics are untouched. |
| D6 | Defer strict timestamp validation in Python. Java keeps rejecting the unsafe record without committing it. |
| D7 | Correct the `computed_at_utc` wording in the contract. No engine or version change. |

**Additional approvals:**

- Two new read-only scripts (dump comparison and latency analysis), with unit tests and no label
  access.
- The one constructor call in `ReplayServiceTest` may change for the new property. Its assertions
  stay as they are.
- The label-free M7 serving-parity harness is rerun inside the Linux ML container and must
  reproduce prediction hash
  `c515a9cce599d41c865c92ca611107fb6a9cece020fb4e9fcaaa559d657db57b`.
  **Result: not met** (`docs/validation/m9_container_validation.md`). The criterion is unchanged.
  **Disposition (owner, 2026-12-30):** the failure is accepted as a documented V1 limitation. The
  harness, its pins and the strict gate stay as they are.

**Invariants:** no change to feature computation, model inference, the MongoDB document schema, or
M8 stop, retry and idempotency behaviour. Existing Java, Python and C++ tests stay green.

**DEC-5 stays FROZEN.** Milestone 9 reads no VALIDATION or FINAL HOLDOUT labels, computes no model
metric and does not tune the `0.5` `PLACEHOLDER_UNCALIBRATED` threshold. The parity rerun reads
VALIDATION features and predictions only.

## 5. Planned work

| Patch | Content |
| --- | --- |
| 1 | This document, contract wording, scaffolding notes, READMEs |
| 2 | Replay pacing (default off) |
| 3 | Java stage timers (off by default) |
| 4 | Dump-comparison and latency-analysis scripts |
| 5 | CMake benchmark switch |
| 6 | Feature engine image, `.dockerignore` |
| 7 | ML service image |
| 8 | Gateway image, Compose `app` profile |
| 9 | Container validation record |
| 10 | Benchmark and shutdown-test pre-registration, committed before any run |
| 11 | Results and README update |

### Requirements carried into later patches

- **Patches 7 and 9:** the parity rerun uses a new M9 run ID and a scratch output directory.
  `experiments/ledger/m7-serving-parity-r01.json` is never overwritten. The runtime image stays
  minimal; if it lacks `features/`, mount it read-only for the check.
- **Patch 10:** before any benchmark or Ctrl+C run, establish from the code whether the scorer
  already prints its summary line on `SIGINT`, so it is known whether the test observes existing
  behaviour or needs a shutdown hook. Define the scorer stop count unambiguously for the case where
  timestamp ties extend the 25,000-row TRAIN window.

## 6. Not addressed in V1

- Model-aware document key (needed for V2 champion/challenger).
- Manual recovery tooling for a record that blocks the scorer.
- A persistent 422 circuit breaker (the count is per process).
- Ordering and late-arrival handling (see the root README).
- Drift monitoring, delayed-label evaluation and retraining (V2).
