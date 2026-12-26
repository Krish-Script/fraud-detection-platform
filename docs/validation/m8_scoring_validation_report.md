# Milestone 8 — Scoring Consumer, HTTP Client & MongoDB Persistence Validation Report

- **Validation run dates:** `2026-12-25` (Steps 2–13 live scratch E2E) and `2026-12-26` (pre-merge audit gates 1–3 and captured re-runs for Steps 8, 9, and 11a).
- **Merged `main` revision:** `5bfa971813a129cbea4c403498115af45311174c` (`5bfa971`, tree `e79f79e984ced14973af269fc48aa67f098edac1`), fast-forward merged from `m8-scoring` on top of `34ff72cfe6d281d78565ed4c1c642fb69e2892e6`.

## 1. Committed Revisions & Provenance

| Commit | Tree SHA | Summary |
| --- | --- | --- |
| `4c83d3da6501386f372883589174cf93d5d01813` (`4c83d3d`) | `67e65908899cbba284344a1a5045c8a8a5d6cf4e` | `docs(contract): 422 circuit breaker and M8 persistence scope` |
| `364e6c3e3f171328109c9758475150f043dabbef` (`364e6c3`) | `d86c06693a7a9f7108e8fb0171901debf7d27f07` | `feat(gateway): M8 scoring consumer, HTTP client and Mongo persistence` |
| `5bfa971813a129cbea4c403498115af45311174c` (`5bfa971`) | `e79f79e984ced14973af269fc48aa67f098edac1` | `test(gateway): verify DecisionRule FLAG/PASS threshold boundary` |

- **Environment versions:**
  - Java runtime: Eclipse Adoptium JDK `25.0.4.1+1-LTS` (compiled with `--release 17`)
  - Gateway stack: Spring Boot `3.5.0`, `mongodb-driver-sync:5.4.0`
  - Kafka: `apache/kafka:3.9.1` (commit `f745dfdcee2b9851`)
  - MongoDB: `mongo:7.0.41`
- **Artifact SHA-256 pins:**
  - Model (`fit-20261214T145932Z-4e625c3f`): `966bede5e7f89d05f9e8cf95d8e5fcce7895f982de6c599ab62ef48420ea1a36`
  - Frequency table (`freq-c1.8-a1-dd3be4cac0ce`, feature contract `1.8`, scoring schema `1.0.0`): `809ad0ef58cfc314284d692867ef24f4237b93d948da7a5a43b22c6f917b28bd`
  - C++ feature engine binary: `0f2e2faee18b078e2ce9e7aed8651c20f04b768c411a79f6710ae557cfcaa0f9`
  - Packaged gateway JAR (`transaction-gateway-java-0.1.0-SNAPSHOT.jar`, built at `5bfa971`, used for Gate 3 and Steps 8/9/11a re-runs; application sources are identical to `364e6c3`): `29394459f51a93279ed521f4e44c0f764915f9bf88b407b4630d0b99c47ef40e`
- **Captured re-run log SHA-256 hashes (kept local outside repo):**
  - `step8.log`: `dc30e4556ddaa8e644c37c7b89fcffa8d9556590a4700d66b29b2acf503954a0`
  - `step9.log`: `9d18e7e96a75642da1571fecf5b06e799cfc01b9f5e7b35df199c77dff3248a6`
  - `step11a.log`: `46b25af9196adbf47cd084dac06fc23367732adae8e626b459616628b142d352`

## 2. Build, Unit Tests & Mode Guards

- **Surefire (`mvn -B clean package` at `5bfa971`):** `13 suites, 87 tests, 0 failures, 0 errors, 0 skipped` (44 pre-M8 tests + 42 M8 tests + 1 `DecisionRuleTest` verifying `PASS` below `0.5` and `FLAG` at/above `0.5`).
- **Packaged JAR mode guards:**
  - `replay.enabled=false`, `scoring.enabled=false`: clean exit `0`.
  - `replay.enabled=true`, `scoring.enabled=true`: fail-fast exit `1` (`IllegalStateException: replay.enabled and scoring.enabled cannot both be true`).

## 3. Isolated Scratch-Topic E2E Verification

All live runs used six isolated 1-partition infinite-retention scratch topics (`m8scratch-*-r01`) and a dedicated scratch MongoDB database (`fraud_m8scratch_r01`). Before cleanup, `fraud_m8scratch_r01.scored_transactions.countDocuments()` was confirmed at exactly `591`, and real-topic offsets remained unchanged (`transaction.events:0:0..295270`, `feature.vector:0:295270..295270`).

| Check | Outcome | Evidence |
| --- | --- | --- |
| Replay -> C++ engine | PASS | Java replayed `442,905` rows (`0` invalid, `exit=0`, `m8scratch-events-r01:0:0..442905`); C++ engine emitted `442,905` vectors (`0` skips, `exit=0`, `m8scratch-features-r01:0:0..442905`). |
| Golden round-trip (first 5 & last 5 VALIDATION) | PASS | `m8scratch-first5-r01` (`295270..295274`, committed `295275`) and `m8scratch-last5-r01` (`442900..442904`, committed `442905`); 10 `POST /v1/score 200 OK` in `uvicorn`; all 10 BSON doubles matched M7 serving-parity IEEE-754 big-endian bit patterns (`OK`), all `PASS`, `PLACEHOLDER_UNCALIBRATED`, `COMPLETE`. |
| Fast-path redelivery (Step 8 re-run) | PASS | Rewound `m8scratch-first5-r01` to `295270`: `consumed=5 scored=0 inserted=0 fast_path=5 committed=5 exit_code=0`, committed `295275`, `0` `POST /v1/score` in `uvicorn` (`GET /health 200 OK` only), full `EJSON.stringify(d)` MongoDB snapshot `0` diffs (`step8.log`). |
| Timestamp-only fast path vs. content conflict (Step 9 re-run) | PASS | Rewound `m8scratch-mutated-r01` to `0`: `fast_path=1`, then `STOP RECORD_CONFLICT` (`transaction_id 3282270 is already stored with different content; nothing was overwritten`), `consumed=2 committed=1 exit_code=6`, committed offset `1`, `0` `POST /v1/score` in `uvicorn`, full EJSON snapshot `0` diffs (`step9.log`). |
| Invalid timestamp accepted by Python (Step 10) | PASS | `m8scratch-badstamp-r01` (`computed_at_utc: "yesterday"`): `uvicorn` returned `POST /v1/score 200 OK`; Java independently rejected the unsafe record (`STOP UNSAFE_RECORD_ACCEPTED`, `exit_code=5`), consumer group did not exist (no committed offset), full EJSON snapshot `0` diffs. |
| Mid-run outage & retry exhaustion (Step 11a re-run) | PASS | `m8scratch-outage-cap-r01` from `310000`: killed `uvicorn` mid-run; Java logged 4 failed attempts (`1/4..4/4` with `~0.5s / 1.0s / 2.0s` backoff) at offset `310371`, stopped `STOP SCORING_UNAVAILABLE` (`consumed=372 scored=371 inserted=371 retries=3 committed=371 exit_code=3`); committed offset `310371` matched MongoDB `[310000, 442900)` (`count=371, min=310000, max=310370`, `step11a.log`). |
| Post-outage resume (Step 11b) | PASS | `m8scratch-outage-r01` stopped at `300205` (`count=205, min=300000, max=300204`); after restarting `uvicorn`, resumed 5 records (`starting_offset=300205`, `consumed=5 scored=5 inserted=5 committed=5 exit_code=0`, 5 `POST /v1/score 200 OK`), advancing Kafka to `300210` and MongoDB to `count=210, max=300209`. |
| `409` version mismatch (Step 12a) | PASS | `m8scratch-bad409-r01`: `uvicorn` returned `409 Conflict`; Java stopped `STOP VERSION_MISMATCH` (`exit_code=2`), consumer group did not exist. |
| `422` circuit breaker & restart (Step 12b) | PASS | `m8scratch-bad422-r01` (12 invalid records): Run 1 logged 10 `422`s, skipped 9, tripped `STOP INVALID_BREAKER` (`exit_code=4`, committed offset `9`). Run 2 (`stop-after-records=3`) resumed at `9`, logged 3 `422`s, committed offset `12` (`exit_code=0`). MongoDB count for `_id: /^m8-/` = `0`. |
| Startup `/health` provenance guard (Gate 3) | PASS | `m8scratch-preflight-r01` with overridden `frequency-table-sha256` = 64 zeros: `uvicorn` logged `GET /health 200 OK` and `0` `POST /v1/score`; Java logged `STOP PREFLIGHT_FAILED: /health provenance ... differs from expected ...` (`exit=9`) prior to Kafka consumer creation or scoring-loop entry; consumer group did not exist; full 220-doc EJSON snapshot `0` diffs. |
| Real-topic isolation (Step 13 & post-reruns) | PASS | Before E2E, after Step 13, and after all re-runs: `transaction.events:0:0..295270` and `feature.vector:0:295270..295270` (`0` diffs). |

### Golden 10-Row Bit-Exact Readback (`m8scratch-features-r01`)

| Offset | `transaction_id` | `fraud_probability` | IEEE-754 BE Hex | Decision | Status |
| ---: | --- | --- | --- | --- | --- |
| `295270` | `3282270` | `0.015907723616668087` | `3f904a1d42bfe4cf` | `PASS` (`PLACEHOLDER_UNCALIBRATED`) | `COMPLETE` |
| `295271` | `3282271` | `0.006162200288805311` | `3f793d890b639df6` | `PASS` (`PLACEHOLDER_UNCALIBRATED`) | `COMPLETE` |
| `295272` | `3282272` | `0.011086032743656516` | `3f86b446209c724d` | `PASS` (`PLACEHOLDER_UNCALIBRATED`) | `COMPLETE` |
| `295273` | `3282273` | `0.02480368791350617` | `3f99662351a2821e` | `PASS` (`PLACEHOLDER_UNCALIBRATED`) | `COMPLETE` |
| `295274` | `3282274` | `0.006546498963145964` | `3f7ad0806f333d80` | `PASS` (`PLACEHOLDER_UNCALIBRATED`) | `COMPLETE` |
| `442900` | `3429900` | `0.013976205412630387` | `3f8c9f8e895afbdc` | `PASS` (`PLACEHOLDER_UNCALIBRATED`) | `COMPLETE` |
| `442901` | `3429901` | `0.026882903293200925` | `3f9b873119dd0231` | `PASS` (`PLACEHOLDER_UNCALIBRATED`) | `COMPLETE` |
| `442902` | `3429902` | `0.004989497711653815` | `3f746fde17eb9a10` | `PASS` (`PLACEHOLDER_UNCALIBRATED`) | `COMPLETE` |
| `442903` | `3429903` | `0.007644780811449524` | `3f7f5022391fcd32` | `PASS` (`PLACEHOLDER_UNCALIBRATED`) | `COMPLETE` |
| `442904` | `3429904` | `0.005334916351682773` | `3f75da10b41e334d` | `PASS` (`PLACEHOLDER_UNCALIBRATED`) | `COMPLETE` |

## 4. Scope and Limitations

- **Code:** `main` at `5bfa971`. Application sources are identical to `364e6c3`; `5bfa971` adds one boundary unit test (`DecisionRuleTest`).
- **Sampled VALIDATION persistence, not a full-stream run:** Scratch topics held `442,905` records. The scorer persisted `591` distinct documents: offsets `295270-295274` (`5`), `300000-300209` (`210`), `310000-310370` (`371`), and `442900-442904` (`5`), all within the VALIDATION range. This was not a full-stream scoring run.
- **No label access or calibration:** M8 reads no labels and computes no model metric; the frozen model and feature-contract provenance were verified without model retraining or threshold calibration. These predictions must not be used to choose a threshold (DEC-5). `FINAL HOLDOUT` was not replayed.
- **Golden check scope:** Only the 10 golden rows above were checked bit-exact against M7 serving-parity values; no claim is made for other rows.
- **Placeholder decision rule:** `placeholder-threshold-v0` (`threshold=0.5`, `PLACEHOLDER_UNCALIBRATED`) is a placeholder, not a calibrated production fraud decision or detection-quality result. All 10 golden readback rows were `PASS`; the `FLAG` boundary is verified by unit test only.
- **Delivery and commit semantics:** Consumption is at-least-once with persistence idempotent by `transaction_id`, not exactly-once. Commit failure was simulated live by rewinding offsets; a real commit failure is unit-tested only.
- **Python timestamp-validation caveat:** Python returned HTTP `200 OK` for `computed_at_utc: "yesterday"`; Java independently rejected the unsafe record (`STOP UNSAFE_RECORD_ACCEPTED`, `exit=5`) and did not commit its offset.
- **Outage scope:** The outage test verifies retry exhaustion (`4` attempts / `3` retries) and the single-instance persistence/offset boundary, not high-availability or multi-instance operation.
- **Unit-tested only / not exercised live:** Byte-for-byte forwarding, corrupt or incomplete documents, response ID or model mismatch, MongoDB failure/outage, real commit failure, and the `FLAG` threshold boundary were verified by unit tests only and not exercised live.
- **Not tested at all:** Kafka broker failure mid-run and interactive `Ctrl+C` shutdown of the Java scorer.
- **Performance & concurrency:** Throughput and latency were not measured. Replay, C++ engine, and Java scorer were not run concurrently.
- **Evidence gaps:** Step 7 and original Step 11a console output were not captured. Step 7 rests on the Python service access log and MongoDB golden readback; Step 11a was re-run with log capture (`step11a.log`).
- **Known operational risks & deferred backlog (non-blocking for M8):**
  - Expired records may be skipped without stopping after an offset reset (`auto.offset.reset=earliest`); configure `retention.ms=-1` on `feature.vector` before any real-topic run.
  - Keying `scored_transactions` by `transaction_id` alone blocks scoring the same transaction under a second model version (V2 champion/challenger requires a model-aware key).
  - The 422 circuit breaker is process-local: each restart after tripping can discard up to 9 consecutive 422 records before tripping again on the 10th.
  - Deferred post-M8 work: strict ISO-8601 UTC validation for `computed_at_utc` in Python `inference/schema.py`, root/service README documentation (including contract §4.1 item 6 ordering/late-arrival caveats), manual recovery tooling for blocking records, `Ctrl+C` shutdown testing, and Milestone 9 V1 closure (minimal Java transaction ingestion API or formal deferral, full Docker Compose orchestration, and concurrent end-to-end replay + engine + scorer throughput measurement).
