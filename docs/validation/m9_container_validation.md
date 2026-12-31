# Milestone 9 container validation

**Source:** commit `36fe81aaaf1577c5c4464ccc8ddf7854b17796f1`, tree
`3685275691a40a84dff2350eba03c58e75c72a45`. Runs executed 2026-12-30 by the project owner on Docker
Desktop (server 29.10.2, `linux/amd64`, WSL2 kernel). This record is written from the owner's run
outputs; the runs were not repeated independently.

## Result

| Check | Result |
| --- | --- |
| Gateway image build, unit tests | 113 run, 0 failures, 0 errors, 0 skipped |
| Engine build stage, CTest | 12 of 12 passed, 0 skipped |
| Engine stream parity, TRAIN, 295,270 rows | **Passed**: 0 differing records |
| ML serving parity, VALIDATION, 147,635 rows | **Failed**: 13 of 14 checks passed, `A.hash` failed |

The M9 scope document (`docs/architecture/m9_v1_scope.md`, additional approvals) requires the Linux
rerun to reproduce prediction hash
`c515a9cce599d41c865c92ca611107fb6a9cece020fb4e9fcaaa559d657db57b`. **That criterion is not met.**
The harness, its pins and the criterion are unchanged. **Disposition (owner, 2026-12-30):** accepted as a documented
V1 limitation. The result remains a failure.

## Scope limits

- Stream parity covers TRAIN rows only. The containerised engine was not run on VALIDATION rows.
- The serving check scored VALIDATION feature vectors from the host-built M6 `r01` dump, not vectors
  produced by the containerised engine.
- The two checks do not compose into an end-to-end parity result for the container pipeline.
- The containerised scorer was exercised only by the 200-record scratch smoke run of Patch 8, on the
  images of that build, not those listed below. It has no parity check.
- No latency or throughput was measured.
- Apt packages are not version-pinned, so a rebuild need not give the same images.

## Engine stream parity

Fresh `m9scratch-p9-*` topics. Replay published 295,270 TRAIN events (`TransactionDT` 86400 to
7306520). The engine ran with `--exit-on-eof` and the table hash pinned:
`seen=295270 produced=295270 delivered=295270 skipped=0 reached_end=yes`.

`experiments/compare_dumps.py` compared the captured vectors with the first 295,270 records of the
`r01` dump, byte for byte, masking only `computed_at_utc`: `compared=295270 differing=0`.

| Item | SHA-256 |
| --- | --- |
| Reference dump (442,905 records) | `df3e2de28c1ecc2d7016d30c6a5460d0dc2936814690998ce7a867aef48ea529` |
| Candidate dump (295,270 records) | `3d8ee1f6abbb1674196b90969ceaf8ae7dcc7afa857f236747a072487f7bacf8` |
| Candidate topic fingerprint (v1; pre, dump and post agree) | `ba5ac0d476fb71a8fa21e391859b57a3dc6fc6598123f078ca986c867f22e29f` |
| Frequency table (`freq-c1.8-a1-dd3be4cac0ce`) | `809ad0ef58cfc314284d692867ef24f4237b93d948da7a5a43b22c6f917b28bd` |

No consumer group existed afterwards. The scratch topics were deleted. `transaction.events` and
`feature.vector` both stayed at end offset 295270.

The engine build-stage CTest run used the z-score fixture of 6,137 rows (SHA-256
`441606ee95940dc5f040864a6fb0c7d6b9929233f554db037d62c8dc983547c5`), and
`MatchesPythonReferenceFixture` ran.

## ML serving parity

Run `m9-serving-parity-linux-r01`, inside `fraud-ml-service` with no network. Only
`features/serving_parity.py` was mounted, read-only; the scoring modules under test were the ones in
the image. The harness LF-SHA-256 (`64c458ec42e4c8ebd1dfcdcc75970b6453ea0cbfe7a62570b01f97d034cdacef`)
equals the one in `experiments/ledger/m7-serving-parity-r01.json`, which was not written to.

| Input | Value |
| --- | --- |
| Model | `fit-20261214T145932Z-4e625c3f`, SHA-256 `966bede5e7f89d05f9e8cf95d8e5fcce7895f982de6c599ab62ef48420ea1a36` |
| Fit ledger LF-SHA-256 | `fc2cb73cf7f2a8c880805afbaa9154b4a1713740a9d1b9a71210b11ee01144cf` |
| Evaluation ledger LF-SHA-256 | `ad094276f91c0e13582ee21dc2b382430d72a414d0ff68cb945778197b6974dc` |
| Serving lockfile LF-SHA-256 | `a564a85baa4a0443391679cc5ed74cb4c4ec66a5d029e91dc90af125806dc1ee` |
| Python, scikit-learn | 3.11.7, 1.9.0; all 32 locked packages matched |

Tier B passed: 160 single-row HTTP responses were bit-identical to the Linux batch vector. No label
module was loaded.

| Prediction vector | SHA-256 |
| --- | --- |
| Windows (evaluation ledger, M7) | `c515a9cce599d41c865c92ca611107fb6a9cece020fb4e9fcaaa559d657db57b` |
| Linux container | `82296fef634aefb956186fd81d89f911428256cfa9b0608b9573750d357ae682` |

The ledger entry shows one of the differences: element 147,632, `0x3f746fde17eb9a10` on Windows and
`0x3f746fde17eb9a11` on Linux.

### Diagnostic (label-free)

A read-only comparison of the Windows host and the Linux container on the same 147,635 VALIDATION
vectors. The owner reported these figures; the diagnostic script and its output are not in the
repository, so they cannot be reproduced from this commit.

- `decision_function` (raw log-odds): 0 differing values. SHA-256 on both:
  `a9be607873a6070c04316bc3b7b786d530be2c203e9abaf5ac1ded7e8acfe199`.
- `predict_proba[:, 1]`: 20,371 values differ (17,016 by 1 ULP, 3,355 by 2 ULP, none by more).
  Largest absolute difference 1.110e-16. No NaN.
- Linux `scipy.special.expit` applied to the Windows log-odds reproduces the Linux probabilities with
  0 differing values.

This isolates the difference to the `expit` transformation. Different `exp()` rounding in glibc and
the Windows C runtime is the **likely** explanation; the compiled math libraries were not inspected,
so the root cause is not verified.

### DEC-5

No VALIDATION or FINAL HOLDOUT label was read, no model performance metric was computed, and the
`0.5` threshold (`PLACEHOLDER_UNCALIBRATED`) was not tuned or changed.

The diagnostic did apply that placeholder cutoff to both VALIDATION probability vectors, to ask
whether the platform difference changes any `>= 0.5` outcome: **0 outcomes differ**. This is a
platform consistency check on predictions, not an evaluation of the threshold. The number of rows
above the cutoff was seen during the check and is deliberately not recorded, so that it does not
inform later threshold selection.

## What this means for operation

- Host and container inference services report the same model provenance but can return
  probabilities differing in the last bits. `model_sha256` does not identify the platform.
- Stored documents are first-write-wins. On redelivery the scorer compares content and provenance,
  not the probability, so it keeps the first platform's value without reporting a difference. Only a
  concurrent second insert compares probability bits and would stop with a record conflict.
- Use a separate collection for each platform when stored probabilities must be comparable bit for
  bit.

## Build record

| Image | Image ID |
| --- | --- |
| `fraud-feature-engine` | `sha256:bfcd824bc49f167a8b88444c5fb5b1af0eefd07236e1b2036b12e14365d624c3` |
| `fraud-ml-service` | `sha256:bd823d8e352b0643c59f4f596f6c80dcaad75a178de1a33c8a271689220cdca8` |
| `fraud-gateway` | `sha256:f9af99d2ef3574f0b3912fb569568ea2f0b305fe210f692dd8999800214a5055` |
| `apache/kafka:3.9.1` | `sha256:4ceccc577f03f51f6af8dbfda55194d0d892f4fa7913ffbded567ce3895622ed` |

Base image digests are pinned in the three Dockerfiles.

| Component | Version |
| --- | --- |
| Engine compiler, CMake | g++ 13.3.0 (Ubuntu 24.04), CMake 3.28.3 |
| Engine librdkafka | 2.3.0-1build2 |
| Gateway runtime | Temurin 25.0.5.1+2 |
| Capture client (host) | Python 3.11.7, confluent-kafka 2.16.2, librdkafka 2.16.0 |

## Evidence files

These run outputs are outside this record. Hashes are of the files with LF line endings.

| File | SHA-256 |
| --- | --- |
| `m9-serving-parity-linux-r01.json` | `76339b7c97fa313377910c48f0287212d4f1dba2d6010a641c54dfe2b8174122` |
| `stream-compare.json` | `718262baee72147d4f9b192e1f51d32b8a60e34c9f4543639b04348888e8e72b` |
| `versions.txt` | `8060f23cfb3e6599917cea46639fe0d43380d1ebebdc7a0a5575914abe5d9894` |
