# Milestone 9 pre-registration: benchmark and `Ctrl+C` shutdown test

**Status:** pre-registration. Nothing here has been run. It is committed before the first run, and
results go in a separate record (Patch 11). Any deviation is reported there with its reason.

## 1. Provenance, fixed before the first run

| Item | Required value |
| --- | --- |
| Source | The commit that adds this file, clean tree. Record `git rev-parse HEAD`. |
| Engine binary | `services/feature-engine-cpp/build-parity/feature_engine_service.exe`, SHA-256 `0f2e2faee18b078e2ce9e7aed8651c20f04b768c411a79f6710ae557cfcaa0f9`. Do not rebuild it. |
| Gateway JAR | Rebuilt once from that commit. Record its SHA-256; the same file is used for every run. |
| Model | `fit-20261214T145932Z-4e625c3f` |
| Frequency table SHA-256 | `809ad0ef58cfc314284d692867ef24f4237b93d948da7a5a43b22c6f917b28bd` |
| Window | TRAIN, `TransactionDT` 86400 to 653745 inclusive: 25,000 rows |

The window boundary was read on 2026-12-30 from the `TransactionDT` column: 295,270 TRAIN rows,
25,000 through 653745, one row at 653745, so no tie crosses the boundary.

`python` below is the global interpreter that has `confluent-kafka`, not `.venv`.

The build and hashes (PowerShell, repository root):

```powershell
git status --porcelain            # must print nothing
git rev-parse HEAD
mvn -B -f services/transaction-gateway-java/pom.xml clean package
(Get-FileHash services\transaction-gateway-java\target\transaction-gateway-java-0.1.0-SNAPSHOT.jar -Algorithm SHA256).Hash.ToLower()
(Get-FileHash services\feature-engine-cpp\build-parity\feature_engine_service.exe -Algorithm SHA256).Hash.ToLower()
(Get-FileHash experiments\frequency_table_artifacts\freq-c1.8-a1-dd3be4cac0ce.json -Algorithm SHA256).Hash.ToLower()
(Get-CimInstance Win32_Processor).Name
(Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory
[Environment]::OSVersion.VersionString
java -version
python --version
.\.venv\Scripts\python.exe --version
docker version --format "{{.Server.Version}}"
```

Machine conditions: mains power, the same power plan throughout, no builds or other heavy work, no
`app` profile containers. `docker compose ps` shows only Kafka and MongoDB. Port 8000 is free.

## 2. DEC-5

TRAIN window only. No label is read. No probability, decision, score distribution or FLAG count is
queried, printed or recorded. MongoDB is queried only with `countDocuments()`. The `0.5`
`PLACEHOLDER_UNCALIBRATED` threshold is not changed.

## 3. Real topics: before and after

Run once before the first run and once after the last cleanup, with `$WHEN` set to `before`, then
`after`.

```powershell
$WHEN = "before"
New-Item -ItemType Directory -Force data\derived\m9_bench\real | Out-Null
foreach ($t in "transaction.events","feature.vector") {
  docker exec fraud-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:19092 --topic $t --time -2
  docker exec fraud-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:19092 --topic $t --time -1
}
python experiments/dump_topic_jsonl.py --topic transaction.events --expected-count 295270 --out data/derived/m9_bench/real/events-$WHEN.jsonl
```

Required both times: `transaction.events` offsets 0 and 295270, `feature.vector` offsets 295270 and
295270, and `transaction.events` fingerprint
`db290ebb73e09ad1cb9ff1b8650658067e097b9ca92bf0f61e4b0cf27c02a460`. If the "before" values differ,
do not start.

## 4. Benchmark

### 4.1 Runs

Nine runs, in this order. Each uses fresh names.

| Condition | Run IDs | Replay rate |
| --- | --- | --- |
| Throughput (unpaced) | `t1` `t2` `t3` | 0 |
| Paced 50% | `a1` `a2` `a3` | `floor(0.5 R)` |
| Paced 80% | `b1` `b2` `b3` | `floor(0.8 R)` |

`R` is the median throughput of the three throughput runs. The two paced rates are the values printed
by `analyze_latency.py summarize`.

For run ID `X`: topics `m9scratch-X-events` and `m9scratch-X-features`, groups `m9scratch-X-engine`
and `m9scratch-X-scorer`, database `fraud_m9scratch_X`, output directory `data\derived\m9_bench\X`.

Every process runs on the Windows host, so all wall-clock timestamps come from one clock. The
inference service is restarted for each run. Start order: inference service, scorer, engine (without
`--exit-on-eof`), replay.

Each run scores exactly 25,000 records: 5,000 warm-up, then 20,000 measured.

### 4.2 Windows

Four windows, all starting at the repository root: **W1** PowerShell (control), **W2** PowerShell
(inference service), **W3** `cmd.exe` (scorer), **W4** `cmd.exe` (engine). W3 and W4 use `cmd.exe`
redirection so that lines written after `Ctrl+C` reach the file. Do not pipe either through
PowerShell. `--logging.file.name` has no effect here: `logback-spring.xml` has only a console
appender.

### 4.3 Per run

W1, create names and topics:

```powershell
$RUN = "t1"
$DIR = "data\derived\m9_bench\$RUN"
if (Test-Path $DIR) { throw "run directory already exists: $DIR" }
New-Item -ItemType Directory $DIR | Out-Null
foreach ($t in "m9scratch-$RUN-events","m9scratch-$RUN-features") {
  docker exec fraud-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --topic $t --partitions 1 --replication-factor 1 --config retention.ms=-1 --config retention.bytes=-1
}
docker exec fraud-mongo mongosh --quiet -u fraud_dev -p fraud_dev_password --authenticationDatabase admin --eval "db.getSiblingDB('fraud_m9scratch_$RUN').scored_transactions.countDocuments()"   # must be 0
```

W2, inference service:

```powershell
cd services\ml-service-python
$env:FRAUD_MODEL_DIR = "..\..\models\fit-20261214T145932Z-4e625c3f"
$env:FRAUD_FIT_LEDGER = "..\..\experiments\ledger\fit-20261214T145932Z-4e625c3f.json"
$env:FRAUD_FIT_LEDGER_SHA256_LF = "fc2cb73cf7f2a8c880805afbaa9154b4a1713740a9d1b9a71210b11ee01144cf"
..\..\.venv\Scripts\python.exe -m uvicorn api.app:create_app --factory --host 127.0.0.1 --port 8000
```

W3, scorer, after the service reports that it is running:

```bat
set RUN=t1
set "SCORING_MONGO_URI=mongodb://fraud_dev:fraud_dev_password@127.0.0.1:27017/?authSource=admin"
java -jar services\transaction-gateway-java\target\transaction-gateway-java-0.1.0-SNAPSHOT.jar --scoring.enabled=true --scoring.topic=m9scratch-%RUN%-features --scoring.group-id=m9scratch-%RUN%-scorer --scoring.mongo.database=fraud_m9scratch_%RUN% --scoring.stop-after-records=25000 --scoring.timing-file=data\derived\m9_bench\%RUN%\timing.csv > data\derived\m9_bench\%RUN%\scorer.log 2>&1
```

W4, engine, after `scorer.log` shows the `consuming` line. The MSYS2 UCRT64 `bin` directory must be
on `PATH`.

```bat
set RUN=t1
services\feature-engine-cpp\build-parity\feature_engine_service.exe --brokers 127.0.0.1:9092 --frequency-table experiments\frequency_table_artifacts\freq-c1.8-a1-dd3be4cac0ce.json --frequency-table-sha256 809ad0ef58cfc314284d692867ef24f4237b93d948da7a5a43b22c6f917b28bd --input-topic m9scratch-%RUN%-events --output-topic m9scratch-%RUN%-features --group-id m9scratch-%RUN%-engine 2> data\derived\m9_bench\%RUN%\engine.log
```

W1, replay, after `engine.log` shows its startup line. `$RATE` is 0 for throughput runs.

```powershell
$RATE = 0
java -jar services\transaction-gateway-java\target\transaction-gateway-java-0.1.0-SNAPSHOT.jar --replay.enabled=true --replay.topic=m9scratch-$RUN-events --replay.max-transaction-dt=653745 --replay.expected-row-count=25000 --replay.rate-per-second=$RATE | Tee-Object $DIR\replay.log
```

When the scorer has exited by itself: press `Ctrl+C` in W4, then in W2. Then W1:

```powershell
python experiments/dump_topic_jsonl.py --topic m9scratch-$RUN-events --expected-count 25000 --out $DIR/events.jsonl
python experiments/dump_topic_jsonl.py --topic m9scratch-$RUN-features --expected-count 25000 --out $DIR/features.jsonl
$COND = "throughput"   # t runs; "paced50" for a runs; "paced80" for b runs
python experiments/analyze_latency.py run --condition $COND --events $DIR\events.jsonl --features $DIR\features.jsonl --timing-csv $DIR\timing.csv --scorer-log $DIR\scorer.log --out $DIR\report.json
Select-String -Path $DIR\engine.log -Pattern "summary:"
Select-String -Path $DIR\replay.log -Pattern "Pacing:|Replay finished"
```

W1, cleanup, groups before topics. The engine never commits, so its group may not exist.

```powershell
$groups = docker exec fraud-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:19092 --list
foreach ($g in "m9scratch-$RUN-scorer","m9scratch-$RUN-engine") {
  if ($groups -contains $g) { docker exec fraud-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:19092 --delete --group $g }
}
foreach ($t in "m9scratch-$RUN-events","m9scratch-$RUN-features") {
  docker exec fraud-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --delete --topic $t
}
docker exec fraud-mongo mongosh --quiet -u fraud_dev -p fraud_dev_password --authenticationDatabase admin --eval "db.getSiblingDB('fraud_m9scratch_$RUN').dropDatabase()"
```

After `t3`:

```powershell
python experiments/analyze_latency.py summarize data\derived\m9_bench\t1\report.json data\derived\m9_bench\t2\report.json data\derived\m9_bench\t3\report.json --out data\derived\m9_bench\throughput-summary.json
```

Run `summarize` the same way for the three `a` reports and the three `b` reports.

### 4.4 Metrics

| Metric | Definition | Clock |
| --- | --- | --- |
| Throughput | 20,000 / (commit elapsed of record 25,000 − of record 5,000) | monotonic |
| `publish_to_engine_ms` | `computed_at_utc` − `event_published_at_utc` | wall |
| `engine_to_record_ms` | record timestamp − `computed_at_utc` | wall |
| `queue_wait_ms` | `receive_epoch_ms` − record timestamp | wall |
| `end_to_end_ms` | `commit_return_epoch_ms` − `event_published_at_utc` | wall |
| `lookup_ns`, `http_ns`, `persist_ns`, `commit_ns`, `total_ns` | per-call and per-record durations | monotonic |

Each run reports nearest-rank `p50`, `p95`, `p99` and `max` over its 20,000 measured records:
`p` is the value at 1-based rank `ceil(p × n / 100)` of the sorted values. Each condition reports the
median of its three runs for each statistic. Records are never pooled across runs. Wall-clock
differences may be negative (about ±1 ms resolution); they are counted and not clamped.

**Saturation:** compare the nearest-rank `p50` queue wait of the first 5,000 and the last 5,000
measured records (for 5,000 values, rank 2,500). A run is saturated when last > 2 × first **and**
last > 50 ms. Saturated runs are flagged and kept. The flag is interpreted only for paced runs: an
unpaced run builds a backlog by design. Latency claims come from paced runs only.

### 4.5 Acceptance

`analyze_latency.py` rejects a run on any of these: scorer counts other than `consumed=25000
committed=25000 fast_path=0 skipped_422=0 retries=0 stop_reason=none exit_code=0`; timing
`rows_written` other than 25,000 or `complete` other than `yes`; wrong row or record counts,
non-contiguous offsets, duplicate or unmatched IDs, or a record timestamp that is not `CREATE_TIME`.

Checked by hand, because the script does not read these logs. A run is rejected if:

- `engine.log` does not show `seen=25000 produced=25000 delivered=25000 skipped=0`, or shows `FATAL`;
- `replay.log` does not show `rowsPublished=25000`;
- for a paced run, `achieved_rate` differs from the target by more than 1%.

`max_lateness_ms` of every paced run is recorded. Above 100 ms the run is flagged as having sent a
burst, and is kept. The 100 ms figure is a chosen reporting threshold, not a measured limit.

A rejected run is repeated under a new ID (`t1r2`, then `t1r3`) and reported with its reason. After
three rejections of one slot, stop. No run is discarded for its latency or throughput values.

## 5. `Ctrl+C` shutdown and restart

From the code: Spring Boot's shutdown hook calls `ScoringRunner.shutdown()`, which sets the stop
flag, wakes the consumer and waits up to 40 s while `ScoringLoop` logs its summary. No new hook is
needed. This has not been run.

A wakeup that arrives while a record is being scored or stored makes the following `commitSync`
throw. Because a stop was requested, the loop does not log it, and the summary still reads
`stop_reason=none exit_code=0`. The record is then stored but possibly not committed. This is allowed:
the scorer persists before it commits.

Names: `m9scratch-cc-events`, `m9scratch-cc-features`, groups `m9scratch-cc-engine` and
`m9scratch-cc-scorer`, database `fraud_m9scratch_cc`, directory `data\derived\m9_bench\cc`.

1. Set `$RUN = "cc"` in W1 and `set RUN=cc` in W3 and W4. Create the topics as in 4.3.
2. W1: run the replay command with `$RATE = 0`. When it has finished, W4: run the engine command with
   `--exit-on-eof` added. It must report `produced=25000 skipped=0` and exit.
3. W2: start the inference service.
4. W3: run the scorer command with `--scoring.stop-after-records=0`, keeping
   `--scoring.timing-file=data\derived\m9_bench\%RUN%\timing.csv`.
5. In W1, watch for progress with `Get-Content $DIR\scorer.log -Wait -Tail 5` (stop it with
   `Ctrl+C` in W1). After the first `progress:` line appears, press `Ctrl+C` once in W3 and start a
   stopwatch.
6. In W3: `echo %errorlevel%`. Record it; it does not decide pass or fail.
7. Record `C` (summary `committed`), `O` (group `CURRENT-OFFSET`) and `M` (document count):

```powershell
docker exec fraud-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:19092 --describe --group m9scratch-cc-scorer
docker exec fraud-mongo mongosh --quiet -u fraud_dev -p fraud_dev_password --authenticationDatabase admin --eval "db.getSiblingDB('fraud_m9scratch_cc').scored_transactions.countDocuments()"
```

8. Restart in W3 with `--scoring.stop-after-records=N`, where `N = 25000 − O`, with
   `timing-file=...\timing-restart.csv` and output to `scorer-restart.log`. Then repeat step 7.

| Check | Pass condition |
| --- | --- |
| Shutdown | Summary line and `stage timing: rows_written=C complete=yes` both present; process gone within 45 s |
| First summary | `fast_path=0 skipped_422=0 retries=0` |
| Group offset | `O` is `C` or `C+1` |
| Documents | `M` is `C` or `C+1`, and `O ≤ M` |
| Test is meaningful | `0 < C < 25000` |
| Restart | `starting_offset=O`; `consumed = committed = 25000 − O`; `fast_path = M − O`; `scored = inserted = 25000 − M`; `skipped_422=0 retries=0 exit_code=0` |
| Final state | Group offset 25000; document count 25000 |

The document `_id` is the `transaction_id`, so a count of 25,000 means each record is stored once.
If `C = 25000`, the test did not interrupt anything: repeat it with new names. Any other failed check
is reported as a failure, not rerun until it passes. Then clean up as in 4.3 with `$RUN = "cc"`.

This tests one interactive `Ctrl+C` on Windows. It says nothing about `SIGTERM`, containers, a killed
process or a broker failure.
