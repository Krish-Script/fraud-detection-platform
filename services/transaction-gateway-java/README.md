# Transaction Gateway (Java / Spring Boot)

One command-line application with two run modes. It has **no web server and no REST API** in V1
(`docs/architecture/m9_v1_scope.md`).

| Mode | Switch | Does |
| --- | --- | --- |
| Replay | `replay.enabled=true` | Publishes a time window of the dataset to `transaction.events`, then exits |
| Scoring | `scoring.enabled=true` | Consumes `feature.vector`, calls the inference service, decides, persists to MongoDB |

Enabling both fails at startup. Enabling neither exits cleanly.

## Build and test

From this directory:

```
mvn -B clean package
```

The code targets Java 17. Milestone 8 was validated with JDK 25.

Run the JAR **from the repository root**: the replay CSV paths are relative to the working
directory. Defaults are in `src/main/resources/application.yml`.

## Linux container

`Dockerfile` in this directory builds one image for both modes, running the unit tests on the way;
build it from the repository root. `docker-compose.yml` (profile `app`) holds the `replay` and
`scorer` commands.

## Replay

```
java -jar services/transaction-gateway-java/target/transaction-gateway-java-0.1.0-SNAPSHOT.jar --replay.enabled=true --replay.topic=demo-events
```

- Publishes the TRAIN window (295,270 rows) by default, ordered by `transaction_dt`, then numeric
  `transaction_id`.
- Never reads `isFraud`.
- Requires the topic to exist, be empty, have one partition, `retention.ms=-1` and
  `retention.bytes=-1`.
- After a failed or partial run, delete and recreate the topic.
- `--replay.rate-per-second=R` paces publishing: record `i` is due at `t0 + i / R` seconds. The
  schedule is never re-anchored, so after a stall the replay sends back to back until it has caught
  up. The log reports the achieved rate and the largest lateness. `0` (default) is unpaced.
- Adding `--replay.dry-run=true` validates the CSVs and the topic without publishing.

## Scoring

Start the inference service first. The topic, group, MongoDB URI and database have no defaults.

PowerShell:

```powershell
$env:SCORING_MONGO_URI = "mongodb://fraud_dev:fraud_dev_password@127.0.0.1:27017/?authSource=admin"
java -jar services/transaction-gateway-java/target/transaction-gateway-java-0.1.0-SNAPSHOT.jar --scoring.enabled=true --scoring.topic=demo-features --scoring.group-id=demo-scorer --scoring.mongo.database=fraud_demo
```

`--scoring.stop-after-records=N` stops after `N` committed records; `0` runs until stopped.

`--scoring.timing-file=PATH` (off by default) writes one CSV row per committed record. The file must
not already exist and its directory must. Columns:

| Column | Meaning |
| --- | --- |
| `offset` | `feature.vector` offset |
| `record_timestamp_ms`, `record_timestamp_type` | The Kafka record's own timestamp, as consumed |
| `receive_epoch_ms` | Wall clock when `poll()` returned the record |
| `lookup_ns`, `http_ns`, `persist_ns`, `commit_ns` | Monotonic call durations; empty if not called. `http_ns` includes retries and backoff |
| `total_ns` | Monotonic, from `poll()` returning to the commit returning |
| `commit_return_epoch_ms` | Wall clock when the commit returned. For joins with other timestamps, not for rates |
| `commit_elapsed_ns` | Monotonic time from the timing file being opened to the commit returning. Includes time between records, including inside `poll()` |

Throughput between two rows is the difference of their `commit_elapsed_ns`. All `_ns` values are
signed 64-bit integers (Java `long`, from `System.nanoTime()` differences). Read them as such, never
as unsigned or floating-point timestamps.

A usable file ends with the log line `rows_written=N complete=yes`, with `N` equal to `committed` in
the scoring summary. A failure to write stops the timing, not the scorer.

Before consuming, the scorer compares the service's `/health` provenance with `scoring.expected.*`
and pings MongoDB. Records are processed one at a time: persist, then commit. Run **one instance
per consumer group**.

The decision threshold `0.5` is `PLACEHOLDER_UNCALIBRATED`.

### Stops and exit codes

Do not run the scorer under a restart policy (contract §4.2). Inspect the log and the uncommitted
record first. Restarting after a 422 circuit-breaker stop can discard further records.

| Code | Reason |
| --- | --- |
| 2 | Version mismatch (409) |
| 3 | Scoring service unavailable after retries |
| 4 | Too many consecutive 422 responses |
| 5 | Scoring contract, response ID, model pin or unsafe-record failure |
| 6 | Conflicting or corrupt stored document |
| 7 | MongoDB unavailable |
| 8 | Kafka or commit failure |
| 9 | Preflight failed |

One interactive `Ctrl+C` on Windows was tested (`docs/validation/m9_benchmark_validation.md`). The
scorer printed its summary and resumed correctly, but the summary's `committed` was one lower than
the broker's group offset. Check the group offset after an interrupt. `SIGTERM` is not tested.
