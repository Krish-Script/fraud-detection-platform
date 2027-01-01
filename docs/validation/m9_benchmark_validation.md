# Milestone 9 benchmark and `Ctrl+C` validation

**Pre-registration:** `docs/validation/m9_preregistration.md`, commit `e754f2b`
(`e754f2b71bf6060539c035442182d7cd3613af49`). Definitions, acceptance rules and pass criteria are there.

**Who observed what:** the project owner ran everything on 2026-12-31 and reported the results. This
record is written from that report. The three summary files and the provenance file were checked
against it: every median of runs below follows from the reported per-run values, and each per-run
rate from its measured window. The per-run reports, logs and dumps are kept outside the repository
and were not inspected; only their hashes are recorded.

## 1. Result

Single Windows host, one Kafka partition, one scorer with one record in flight, TRAIN window of
25,000 rows, 20,000 measured records per run, three runs per condition.

| Condition | Input rate (records/s) | End to end p50 / p95 / p99 (ms) | Saturated runs | Burst-flagged runs |
| --- | --- | --- | --- | --- |
| Unpaced | throughput **35.1** (runs 32.8 to 36.7) | not a latency result | 3 of 3, by design | not applicable |
| Paced 50% | 17 | 44 / 82 / 151 | 0 of 3 | **3 of 3** |
| Paced 80% | 28 | 95 / 906 / 1,610 | 0 of 3 | **3 of 3** |

- **All six paced runs carry the burst flag:** `max_lateness_ms` was above 100 (118 to 181), at
  index 1, in warm-up. They are retained under pre-registration §4.5. The log reports only the largest
  lateness, so it shows that no later release was later than that, not that the measured window was
  free of bursts. The cause was not investigated.
- At 80% the tail is long and varies widely between runs: `end_to_end_ms` p95 is 205, 906 and 1,056.
  "Not saturated" compares two medians and says nothing about the tail.
- Of the per-record stages, the HTTP call to the inference service is the largest at p50, then the
  MongoDB insert. Why the HTTP call takes this long was not profiled.
- Unpaced latency figures are mostly time spent waiting in a backlog.

These figures describe this machine and configuration. They are not a capacity estimate for any other
deployment, and they do not measure the feature engine in isolation.

## 2. Provenance

| Item | Value |
| --- | --- |
| Source | `e754f2b71bf6060539c035442182d7cd3613af49`, clean tree |
| Engine binary SHA-256 (matches pre-registration) | `0f2e2faee18b078e2ce9e7aed8651c20f04b768c411a79f6710ae557cfcaa0f9` |
| Gateway JAR SHA-256 | `ca1ba38c74a91a34c84862816af3a7beaf961a42ac915b2c4d1b87536f127236` |
| Frequency table SHA-256 | `809ad0ef58cfc314284d692867ef24f4237b93d948da7a5a43b22c6f917b28bd` |
| Model | `fit-20261214T145932Z-4e625c3f` |
| Fit ledger LF-SHA-256 | `fc2cb73cf7f2a8c880805afbaa9154b4a1713740a9d1b9a71210b11ee01144cf` |
| CPU, RAM | 12th Gen Intel(R) Core(TM) i5-12450H, 16,831,897,600 bytes |
| OS | Microsoft Windows NT 10.0.26300.0 |
| Power | mains, Balanced plan |
| Java, Maven | Temurin 25.0.4.1+1, 3.9.16 |
| Python | global 3.11.7 (`confluent-kafka` 2.16.2), `.venv` 3.11.7 |
| Docker | server 29.10.2; `apache/kafka:3.9.1`, `mongo:7.0.41`; no `app` profile containers |

## 3. Rejected run

`t1` was rejected and repeated as `t1r2`. Replay and engine had completed (`rowsPublished=25000`,
`skipped=0`). At `2026-12-31T15:18:22.174+05:30` the scorer made four attempts to reach the inference
service, each failing with `java.net.ConnectException`, and stopped at offset 6823:

`consumed=6824 scored=6823 inserted=6823 fast_path=0 skipped_422=0 retries=3 committed=6823 stop_reason=SCORING_UNAVAILABLE exit_code=3`

Windows System and Application event logs showed no errors from 15:14 to 15:22. Later probes
(50 `GET /health`, 200 `POST /v1/score`) reused connections normally, and `uvicorn` was on its default
connection limits. **The root cause is not established.** All nine accepted runs and the `cc` test had
`retries=0`.

## 4. Runs

All nine accepted runs: `analyze_latency.py` exit 0;
`consumed = scored = inserted = committed = 25000`; `fast_path = skipped_422 = retries = 0`; engine
`skipped=0`; `rows_written=25000 complete=yes`.

Wall-clock differences are not clamped. `engine_to_record_ms` is the only metric with negative
values. Stage durations are shown in milliseconds, converted from nanoseconds.

### 4.1 Throughput (unpaced)

| Run | Records/s | Measured window (ns) | Median queue wait, first → last 5,000 (ms) | Saturated | Negative `engine_to_record_ms` |
| --- | --- | --- | --- | --- | --- |
| `t1r2` | 36.740 | 544361250000 | 213,122 → 631,275 | yes | 5,428 |
| `t2` | 35.100 | 569807398900 | 227,584 → 653,102 | yes | 5,637 |
| `t3` | 32.837 | 609072302600 | 246,069 → 700,750 | yes | 5,835 |

| Metric (p50 / p95 / p99 / max) | `t1r2` | `t2` | `t3` | Median of runs |
| --- | --- | --- | --- | --- |
| `publish_to_engine_ms` | 107 / 248 / 268 / 289 | 96 / 116 / 164 / 170 | 77 / 158 / 182 / 188 | 96 / 158 / 182 / 188 |
| `engine_to_record_ms` | 0 / 0 / 1 / 8 | 0 / 0 / 0 / 3 | 0 / 0 / 0 / 3 | 0 / 0 / 0 / 3 |
| `queue_wait_ms` | 425,819 / 669,509 / 686,493 / 691,256 | 439,457 / 694,938 / 717,444 / 723,152 | 474,694 / 745,484 / 766,689 / 774,162 | 439,457 / 694,938 / 717,444 / 723,152 |
| `end_to_end_ms` | 425,961 / 669,616 / 686,590 / 691,347 | 439,666 / 695,045 / 717,568 / 723,264 | 474,798 / 745,563 / 766,797 / 774,254 | 439,666 / 695,045 / 717,568 / 723,264 |
| `lookup_ms` | 1.45 / 2.31 / 5.66 / 38.06 | 1.52 / 2.23 / 6.33 / 44.43 | 1.39 / 1.86 / 5.84 / 38.22 | 1.45 / 2.23 / 5.84 / 38.22 |
| `http_ms` | 11.34 / 47.86 / 62.29 / 318.58 | 11.16 / 47.77 / 58.20 / 126.40 | 9.67 / 55.14 / 62.79 / 170.55 | 11.16 / 47.86 / 62.29 / 170.55 |
| `persist_ms` | 5.57 / 11.36 / 25.71 / 450.56 | 5.97 / 12.79 / 27.83 / 322.72 | 5.53 / 11.43 / 26.17 / 416.44 | 5.57 / 11.43 / 26.17 / 416.44 |
| `commit_ms` | 1.72 / 2.64 / 8.51 / 53.65 | 1.73 / 2.48 / 8.14 / 42.56 | 1.66 / 2.22 / 8.39 / 87.28 | 1.72 / 2.48 / 8.39 / 53.65 |
| `total_ms` | 21.25 / 59.88 / 75.08 / 491.84 | 22.25 / 59.41 / 74.44 / 340.34 | 20.18 / 66.57 / 77.48 / 429.27 | 21.25 / 59.88 / 75.08 / 429.27 |

### 4.2 Paced 50% (17 records/s)

| Run | Records/s | Measured window (ns) | Median queue wait, first → last 5,000 (ms) | Saturated | Negative `engine_to_record_ms` | `achieved_rate` | `max_lateness_ms` (index) | Burst flag |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `a1` | 16.999 | 1176533758900 | 16 → 15 | no | 5,763 | 16.99999 | 118.2 (1) | **yes** |
| `a2` | 17.000 | 1176499922600 | 16 → 16 | no | 5,771 | 16.99999 | 141.3 (1) | **yes** |
| `a3` | 17.000 | 1176484835200 | 17 → 17 | no | 5,614 | 16.99999 | 140.4 (1) | **yes** |

| Metric (p50 / p95 / p99 / max) | `a1` | `a2` | `a3` | Median of runs |
| --- | --- | --- | --- | --- |
| `publish_to_engine_ms` | 2 / 4 / 17 / 62 | 2 / 4 / 16 / 86 | 2 / 3 / 12 / 49 | 2 / 4 / 16 / 62 |
| `engine_to_record_ms` | 0 / 0 / 0 / 2 | 0 / 0 / 0 / 1 | 0 / 0 / 0 / 1 | 0 / 0 / 0 / 1 |
| `queue_wait_ms` | 16 / 25 / 89 / 490 | 16 / 25 / 67 / 525 | 17 / 34 / 132 / 1,721 | 16 / 25 / 89 / 525 |
| `end_to_end_ms` | 43 / 82 / 151 / 550 | 44 / 82 / 126 / 583 | 49 / 92 / 192 / 1,804 | 44 / 82 / 151 / 583 |
| `lookup_ms` | 1.50 / 2.33 / 8.20 / 39.50 | 1.50 / 2.41 / 7.98 / 52.11 | 1.50 / 2.26 / 4.38 / 34.86 | 1.50 / 2.33 / 7.98 / 39.50 |
| `http_ms` | 12.54 / 46.41 / 52.03 / 258.44 | 12.79 / 47.79 / 52.62 / 161.75 | 16.09 / 50.63 / 56.67 / 695.24 | 12.79 / 47.79 / 52.62 / 258.44 |
| `persist_ms` | 5.86 / 12.83 / 29.97 / 420.60 | 5.72 / 11.92 / 27.34 / 521.17 | 6.19 / 14.49 / 30.01 / 529.80 | 5.86 / 12.83 / 29.97 / 521.17 |
| `commit_ms` | 1.62 / 2.43 / 9.93 / 54.51 | 1.54 / 2.35 / 9.67 / 92.68 | 1.58 / 2.29 / 7.28 / 44.08 | 1.58 / 2.35 / 9.67 / 54.51 |
| `total_ms` | 23.40 / 57.77 / 71.51 / 433.02 | 23.93 / 59.17 / 71.93 / 569.70 | 28.23 / 63.24 / 77.91 / 740.75 | 23.93 / 59.17 / 71.93 / 569.70 |

### 4.3 Paced 80% (28 records/s)

| Run | Records/s | Measured window (ns) | Median queue wait, first → last 5,000 (ms) | Saturated | Negative `engine_to_record_ms` | `achieved_rate` | `max_lateness_ms` (index) | Burst flag |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `b1` | 28.000 | 714280312600 | 270 → 41 | no | 4,872 | 27.99997 | 159.1 (1) | **yes** |
| `b2` | 28.000 | 714295086800 | 19 → 20 | no | 5,002 | 27.99998 | 181.3 (1) | **yes** |
| `b3` | 27.913 | 716499456400 | 86 → 57 | no | 4,761 | 27.99998 | 168.7 (1) | **yes** |

| Metric (p50 / p95 / p99 / max) | `b1` | `b2` | `b3` | Median of runs |
| --- | --- | --- | --- | --- |
| `publish_to_engine_ms` | 2 / 4 / 13 / 70 | 2 / 3 / 12 / 59 | 2 / 4 / 11 / 75 | 2 / 4 / 12 / 70 |
| `engine_to_record_ms` | 0 / 0 / 0 / 1 | 0 / 0 / 0 / 2 | 0 / 0 / 0 / 1 | 0 / 0 / 0 / 1 |
| `queue_wait_ms` | 62 / 1,019 / 1,574 / 1,937 | 19 / 166 / 371 / 746 | 58 / 864 / 2,225 / 2,904 | 58 / 864 / 1,574 / 1,937 |
| `end_to_end_ms` | 99 / 1,056 / 1,610 / 1,977 | 49 / 205 / 411 / 782 | 95 / 906 / 2,273 / 2,987 | 95 / 906 / 1,610 / 1,977 |
| `lookup_ms` | 1.56 / 2.61 / 4.87 / 54.32 | 1.61 / 2.46 / 4.53 / 46.25 | 1.55 / 2.64 / 4.83 / 74.56 | 1.56 / 2.61 / 4.83 / 54.32 |
| `http_ms` | 15.45 / 43.04 / 51.15 / 258.78 | 16.05 / 31.60 / 41.65 / 275.73 | 11.63 / 42.99 / 50.96 / 264.63 | 15.45 / 42.99 / 50.96 / 264.63 |
| `persist_ms` | 5.98 / 13.68 / 26.94 / 288.08 | 6.14 / 13.70 / 27.94 / 483.51 | 6.34 / 14.56 / 25.94 / 411.35 | 6.14 / 13.70 / 26.94 / 411.35 |
| `commit_ms` | 1.59 / 2.54 / 7.52 / 64.44 | 1.53 / 2.26 / 6.14 / 81.36 | 1.55 / 2.49 / 5.90 / 41.81 | 1.55 / 2.49 / 6.14 / 64.44 |
| `total_ms` | 27.01 / 54.42 / 70.51 / 337.28 | 26.47 / 45.08 / 64.07 / 501.63 | 24.05 / 54.64 / 71.02 / 441.31 | 26.47 / 54.42 / 70.51 / 441.31 |

### 4.4 Hashes

| Summary file | SHA-256 |
| --- | --- |
| `throughput-summary.json` | `edb77a7b9dcadcecd0c2195abfa36e859526722652b0c5f33c6093510f85826a` |
| `paced50-summary.json` | `ee50594fbf3134f86d5eef67391f67787736a31c5812056733b84a9179399aac` |
| `paced80-summary.json` | `88b85993130975d17ad5a277c9bc993771d345a36fbfbacd74cb93bc9d64de8b` |

| Run | Events dump | Features dump | Scorer log | Timing CSV |
| --- | --- | --- | --- | --- |
| `t1r2` | `fb44b99caab6ed1e737257ffcef05fdcd841a7bd6efab94f4a7c68e3060228d3` | `6d7299e46a36e779702000cbdd5520edb4db544b6369f377976a3201e5d1641d` | `64199f82c7ca992495d6dce225aeb6d8f7849bb09ad3600a78cd800d1f0c0cd5` | `edbc544bf3925d49071428f4a9c5ffb111a934fff260ff37aec85e5e5eb3427c` |
| `t2` | `09677f115e5d6503e71393d45520833639fdd1d8894ff99062919e862dfd25ef` | `95a2f1c5e8fc9524fe02fb82eccf3e7e68249c20871c8b7fa975b84ee4b23b81` | `092b169213038d8ddf1b3847591af8b99d28d52cbc6924092402172cfb65ba5e` | `d37f0db7656cadd4770684d8c786e22e41b5a8b313d9c5849dc81ee7593b99a3` |
| `t3` | `283c9da722c032bb76b9f5fd626554086b8f8776c28d04f7966ec1e6db276f13` | `85fc1ad638b9844d4aae10632d702b0945277b443d3f783fc36d7624b0eba8f2` | `af237480f25c89ae8568ec7e4bdf6150650c0908927fa1cfddb37070b84e7f33` | `6165b9b68dca0cee10e93a1a9a7abc03b598a7bb9b7293161e7a22be6768c66e` |
| `a1` | `62cf51c8cc846be6f92c45d58cf3cdd1f87a8ceecb9a9f9b52b635310edfa1b1` | `332a0fe764118bfac5b2ead315263338ea29eb5fe2bf8f85aa85de43a6639136` | `20975a38d64d2e049db3810bee172617e964293a7fa9f52a21e90d3402733837` | `6bb100134b41ea3d3b358036f386d218eae3e0e4cdc9684781457b502a5d641a` |
| `a2` | `24be23b8c1a4336b89a7efabdf1660a3a82711aeac1967027e4850f83fde829c` | `e8a5779ca2d39725e003231780b28f504d1c1fe0da0f286a17bfd4ed7dd36866` | `a326e8c06ec1f1bf9f2f52f6e58c2d81225674ae7c1e8b2bf0c54df9cf312551` | `dd7684505a40f941bdd5db773d20f015cad2783f35e93e4f0a79bd4bd92f6d1b` |
| `a3` | `0d1b66bbed78e7cd63e73b74ae00bba531684344761d13c4ae21a7e01fbab777` | `0ba9af6ba4119def4945fc3e92eca0b49a62faffa37187e46c79f2e5ac5e5acb` | `d0596a539f7dde3007f9d8f5081fd0256544b49d1b59f287581b09ba2f725439` | `1b42876e0bdde7103f372e885bd92d428990f2e6601fa42666cd3dc126f9eb4b` |
| `b1` | `33d998ac9f9d0b8c92876fe0daf189a50acda07daace5ff768d3b25bd1624402` | `d6f8fc488495b67c3f6aa565c12754739dca8e82fc6f738e424bd27f749b0087` | `7124b7497621d7d86415ed0f91648ea89b3e9c9e00122ab8a4b42513fd54e39f` | `5d6c8bb47141698f021b149de5942fc460ae8468bcbd1f0707ff46179b5a4a7f` |
| `b2` | `ced944e9c7994fe12d45f21b1fc6a33e851907508e810c8a87dddeb85bbabe46` | `0ad98f22430f18a5b799a86db20711a8ea24ed6d8b0c200b822dd843836c5637` | `d4d4b08f5cddd46b88253d0dc3166b022119e630c7aaff581f60ddd1f245398b` | `968525167e3eadb86c20db1aa00f6f2d5c60722ba7f9d6a27a7434e9f6838f85` |
| `b3` | `057a6a521138bf261451ae733e7046a68e78d2390c863d8e7ebd25452dff3178` | `97ee476a97bdc8a4344a4f4c0f8fc3fce58d3bbe7592d3c7daa95f2be2876253` | `143fe16369d28dc66e95d53850ea52e76458ae865923a89fe2d84fbafa17aabf` | `66cfdd1e9c1d4a7453ea634a486674b0f2d21f603a6f79151fbb7e0585ce26fb` |

## 5. `Ctrl+C` shutdown and restart (`cc`)

Pre-fill: replay `rowsPublished=25000`; engine with `--exit-on-eof`
`seen=25000 produced=25000 delivered=25000 skipped=0 reached_end=yes`.

First run, interrupted once after the `progress:` line at 2,000:

`consumed=2119 scored=2119 inserted=2119 fast_path=0 skipped_422=0 retries=0 committed=2118 stop_reason=none exit_code=0`

Restart with `stop-after-records=22881`, `committed=2119 starting_offset=2119`:

`consumed=22881 scored=22881 inserted=22881 fast_path=0 skipped_422=0 retries=0 committed=22881 stop_reason=none exit_code=0`

| Check | Observed | Result |
| --- | --- | --- |
| Shutdown | summary and `rows_written=2118 complete=yes`; exit in under 1 s | Pass |
| First summary | `fast_path=0 skipped_422=0 retries=0` | Pass |
| Group offset | `C` = 2118, `O` = 2119 = `C+1` | Pass |
| Documents | `M` = 2119 = `C+1`, `O ≤ M` | Pass |
| Test is meaningful | `0 < 2118 < 25000` | Pass |
| Restart | starts at 2119; 22,881 consumed and committed; `fast_path` 0 = `M − O`; 22,881 inserted | Pass |
| Final state | group offset 25000; 25,000 documents | Pass |

OS exit code: 130 (recorded, not gating).

- **The redelivery fast path was not exercised.** The broker had the offset of the last stored record
  (`O = M`), so nothing was redelivered.
- **The summary's `committed` was one lower than the broker's offset.** The likely explanation is
  that the wakeup interrupted `commitSync` after the broker had applied the commit. This was not
  verified. After a `Ctrl+C`, read the group offset rather than relying on the summary.
- One interruption covers one timing. It says nothing about `SIGTERM`, containers, a killed process
  or a broker failure.

## 6. Real topics and cleanup

| Check | Before | After |
| --- | --- | --- |
| `transaction.events` earliest, latest | 0, 295270 | 0, 295270 |
| `feature.vector` earliest, latest | 295270, 295270 | 295270, 295270 |
| `transaction.events` fingerprint (v1) | `db290ebb73e09ad1cb9ff1b8650658067e097b9ca92bf0f61e4b0cf27c02a460` | same |
| Events dump SHA-256 | `1892cf9524689a059a5578ebd042d622f30426bcde8c754ef9a4c816b80d3217` | same |

After cleanup: no scratch topics, consumer groups or scratch databases, and port 8000 free.

## 7. DEC-5

TRAIN window `[86400, 653745]` only. No label was read. No probability, decision, score distribution
or FLAG count was queried, printed or recorded. MongoDB was queried only with `countDocuments()`. The
`0.5` `PLACEHOLDER_UNCALIBRATED` threshold is unchanged.
