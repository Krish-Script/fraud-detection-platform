# Step 4 Empirical Verification Results: `amount_zscore_vs_entity_history` (DEC-4)

- **Audit Date (UTC):** `2026-12-08` to `2026-12-09`
- **Repository HEAD:** `30a537008a3c6d8df30927163f07b6170ae1e8c9`
- **Frozen P0 Preregistration:** `docs/validation/amount_zscore_step4_p0_preregistration.md` (`SHA-256: e82ae8e2445e090328a1ab13c49d9bab3ac3d0461246a8b9845aa50cb1187bd8` — verified unchanged)
- **Frozen Production Archive:** `services/feature-engine-cpp/build-release/libfeature_engine.a` (`SHA-256: 7e0714429f52f89f6941d3c7172fbe258b43d2f8a92b824473e6106978c77934` — verified unchanged across all 6 batches; zero production TU recompilation)
- **External Evidence Directory:** `C:\Users\manda\step4-evidence\` (all raw reports, scripts, corpora, and harness binaries stored outside the repository)
- **Leakage & Side-Effect Guards:** `0` HOLDOUT rows parsed (`TransactionDT > 11,246,605` never read), `isFraud` excluded by assertion in every dataset scan, `0` Kafka broker connections or writes.
- **Overall Step 4 Verdict:** **PASS** on all P0 production rules (**R1–R6**), with two closed off-path `STOP` dispositions on bare JSON-integer `"-0"` in **B3** and one recorded sampled-point limitation (`gdb` absent on MSYS2 UCRT64) in **B1**.

---

## 1. Executive Scorecard

| Batch | Scope & P0 Rules | Volume Verified | Elapsed | Verdict | Dispositions / Caveats |
| :--- | :--- | :--- | ---: | :--- | :--- |
| **B6** | TRAIN+VAL conditioning scan, `D_math` membership, A2 proximity, DEC-3 order check | `442,905` rows (`295,270` TRAIN + `147,635` VAL; `0` HOLDOUT) | `25.42 s` | **PASS** | `100%` in `D_math`; `9` rows with `c >= 1e4` (max `220,069.0`, `n=2`); `0` DEC-3 order divergences |
| **B3 Part 1** | Parsing parity (`R3`): Java Temurin `25.0.4.1`, Jackson `2.19.0`, Python `3.11.7`, Exact `Fraction` oracle | `24,174` unique input tokens (`17,111` CSV literals + edge/midpoint/synth) | `0.96 s` | **PASS (prod)** / `STOP` closed | `0 / 24,174` production-path mismatches; `1` off-path `STOP` (`Jackson readValue("-0")` -> `+0.0`), closed `2026-12-08T14:16Z` |
| **B3 Part 2** | Parsing parity (`R3`): C++ `nlohmann::json 3.11.2`, `feature_codec::decodeTransactionEvent`, reverse `dump()` -> Python/Oracle | `29,401` forward tokens (`29,400` prod-path), `29,401` reverse dumps | `0.16 s` | **PASS (prod)** / `STOP` closed | `0 / 29,400` prod-path forward mismatches, `0 / 29,401` reverse mismatches, `0` codec rejections; `1` off-path `STOP` on bare `"-0"`, closed `2026-12-09` |
| **B4** | Exact rational oracle `O` (`>=256`-bit `isqrt`) & 4-way differential (`R1`, `R5`, `R6`) | `1,217` cases (`555` synthetic + `662` stratified real windows) | `2.09 s` | **PASS** | `0` R1/R5/R6 violations; max `err / B_row = 0.4653` (`tid=3301023`); `513` descriptive `math.fsum` bit-diffs |
| **B2** | Three-way `sqrt` correct rounding (`R2`): C++ `sqrtsd` vs. Python `math.sqrt` vs. Exact `isqrt` | `1,378,970` bit patterns (`361,263` real variances + `1.0M` random + squares + specials) | `5.03 s` | **PASS** | `0` ULP diffs, `0` special mismatches; `objdump` confirmed hardware `sqrtsd` for `x >= 0` |
| **B1** | Runtime FP control state (`R4`): C++ `_mm_getcsr()` (no-Kafka & `librdkafka 2.15.0`) + Python `_controlfp_s` | `13` lifecycle samples (`2` C++ no-Kafka, `6` C++ Kafka-DLL, `5` Python) | `1.12 s` | **PASS** | All control words `0x1f80` (`RC=0, FTZ=0, DAZ=0`) / `0x0008001f` (`RC_NEAR, DN_SAVE`); sampled-point / no-`gdb` limitation recorded |
| **B5** | History retention, cap rollover, tie boundaries & DEC-3 sensitivity (`R1`, `R6`) | `14` sequences (`6` synthetic + `8` real boundary-tie entities), `30,253` steps | `33.27 s` | **PASS** | `0 / 30,253` 3-way mismatches; `16 / 20` real cap-boundary tie rows value-sensitive (`max |Δz| = 0.003138`) |

### P0 Rule Summary

| P0 Rule | Criterion | Status |
| :--- | :--- | :--- |
| **R1** | Pairwise 64-bit IEEE-754 identity across C++ visitor, C++ helper, and Python mirror `M` on Class A & B | **PASS** (`0` mismatches in B4 `1,213` cases & B5 `30,253` steps) |
| **R2** | 3-way bit-exact `sqrt` across C++ `sqrtsd`, Python `math.sqrt`, and exact integer-`isqrt` oracle | **PASS** (`0` mismatches across `1,378,970` inputs in B2) |
| **R3** | Bit-exact decimal parse & reverse round-trip across Java/Jackson, C++ `nlohmann`/`decodeTransactionEvent`, Python, and exact oracle | **PASS on production path** (`0 / 29,400` forward, `0 / 29,401` reverse; bare `"-0"` JSON-integer caveat documented) |
| **R4** | Runtime FP state locked to RNE (`RC=0`), `FTZ=0`, `DAZ=0` in C++ and `RC_NEAR`/`DN_SAVE` in Python | **PASS** (`13 / 13` samples in B1; sampled-point limitation noted) |
| **R5** | Step 3 forward-error bound falsification: `|z_hat - z_exact| <= B_row` on all Class B (`D_math`) rows | **PASS** (`0 / 1,137` violations in B4; worst ratio `0.4653`) |
| **R6** | Exact sufficiency flag `== (n >= 2 and min != max)` and fallback `+0.0` (`0000000000000000`) | **PASS** (`0` violations across B4 & B5) |

---

## 2. Provenance & Artifact SHA-256 Manifest

### 2.1 Repository Inputs (Read-Only / Untouched)

| Artifact | Path | SHA-256 |
| :--- | :--- | :--- |
| P0 Preregistration | `docs/validation/amount_zscore_step4_p0_preregistration.md` | `e82ae8e2445e090328a1ab13c49d9bab3ac3d0461246a8b9845aa50cb1187bd8` |
| Production C++ Static Library | `services/feature-engine-cpp/build-release/libfeature_engine.a` | `7e0714429f52f89f6941d3c7172fbe258b43d2f8a92b824473e6106978c77934` |
| Committed Python Mirror `M` | `services/feature-engine-cpp/experiments/amount_zscore/reference/feature_reference_engine.py` | `fd5ad506ccf849088b32e3a6c75636a8a9f3356af5a081f32f46cb4fa6de4c34` |
| Raw IEEE-CIS CSV (read-only, TRAIN+VAL only) | `data/raw/ieee-cis/train_transaction.csv` | `3a5c83ab6b3cc13dcabe5ffa9f522307fd5f7f7b6e6f6a60c32284ca6283d642` |

### 2.2 External Harness, Probes & Runtime Libraries (`C:\Users\manda\step4-evidence\`)

| Artifact | Role | SHA-256 |
| :--- | :--- | :--- |
| `build-step4-harness\step4_harness.cpp` | Shared Step 4 C++ harness source (`-O3 -DNDEBUG -std=c++20`) | `583674d26f17af2faec9c62613a633fcae370699888af6f3c50372c43caa3d65` |
| `build-step4-harness\step4_harness.exe` | Shared Step 4 C++ binary (B3, B4, B2, B1-noKafka, B5) | `bb932136f9d683aa6491f8e261ac2dd1382a47bad371a363fb124177cfb708b0` |
| `build-step4-harness\b1_mxcsr_kafka.cpp` | B1 Kafka-DLL MXCSR probe source | `b77cb72b87003bbc64d92db246347b488d2bda1930c8c78b7be13588a1c33952` |
| `build-step4-harness\b1_mxcsr_kafka.exe` | B1 Kafka-DLL MXCSR probe binary | `50b84e9773a6fff894a16ca0a208c1da51c8f17346123d31f769d74fc778706b` |
| `B3JavaOracle.java` | B3 Java `Double.parseDouble` + Jackson `JsonMapper` oracle | `eeb2256de7c42238c4ee2fe6e657d3a09d9db56f2f8b6067df33c46076e9e4ee` |
| `jackson-databind-2.19.0.jar` | Local Maven cache JAR matching `EventJson.java` | `ceda311f476c3b18e1d2b240c94e2dcb9c8d44e70f8afa9facab88bac4ddc03a` |
| `jackson-core-2.19.0.jar` | Local Maven cache JAR matching `EventJson.java` | `da8e859bac94874528116a25f20c68560e4287acbf27628711b8a4f96b028430` |
| `jackson-annotations-2.19.0.jar` | Local Maven cache JAR matching `EventJson.java` | `ead60e9cac0e42b57092b9e2d087ff43536e9477d4486ba393037a8cc156cda7` |
| `C:\msys64\ucrt64\bin\librdkafka++.dll` | Loaded in B1 (`rdkafka 2.15.0`) | `1c088dcc0fe197e9561754a6ce313dd03a771b593a67668d25c444a7c5a091fa` |
| `C:\msys64\ucrt64\bin\librdkafka.dll` | Loaded in B1 (`rdkafka 2.15.0`) | `25beea87c292fc1715c485f71766b5f2939fd5d025c47a41a67f38de72477a05` |

### 2.3 Batch Reports, Scripts & Corpora (`C:\Users\manda\step4-evidence\`)

| Batch | JSON Report File | Report SHA-256 | Runner Script SHA-256 | Key Data Artifact SHA-256 |
| :--- | :--- | :--- | :--- | :--- |
| **B6** | `b6_conditioning_report.json` | `63ec0254dfaea673ac2fa6848f994cab1f8fb3948237e988bf7362fc60f5280a` | `ae0c2ce3f748c0fab825e9b4cae707dc844396fe92891aaa9d6bb122879dc516` | literals: `59bc92e1...392c`; vars: `22957c9b...ab34`; real windows: `f0f02b61...5909` |
| **B3 P1** | `b3_part1_parse_report.json` | `7c00a543ee5b88d020bf45c75a125b0b7e9be86e4e8e13e0b8f91efd055aec0f` | `f9b25796bb28c187bde749ea5029c393cd10d1323caca5ffde1277c815c59292` | `b3_parse_corpus.tsv`: `52d34bbf0045d84192d579770af9eba9d7e3e3ef83f7ac51a5b6b166842cafba` |
| **B3 P2** | `b3_part2_cpp_parse_report.json` | `ec7a2609e38275f404a38c57992feec78cc299af888cfc86ad1b3c80f627bed3` | `4fedf89cb728b1e349c9cc4c1f2423fce35974d1678ecd6b5eb9dfa9e8f2d403` | `b3_cpp_output.tsv`: `4fa4ead44314ba1ed25babebf52055bcbf46acfe3e581251d5b0b7762a0273cc` |
| **B4** | `b4_oracle_report.json` | `ca2e785bd6767deabf7cedce37f1fa56c900d40120335e8944f4532f12153370` | `f75ed7d96aed2fa1214edf90b6a34e6f9adf7625c5e5da48c23df36861d47788` | `b4_cases.tsv`: `78994cfb...82cd`; `b4_cpp_output.tsv`: `7d18d780...ff39` |
| **B2** | `b2_sqrt_report.json` | `5d322fa64344204bfdf9144b45d0cd007e79ba2935757fb3f489c064a1900180` | `42fab95f520063726654e234cd67b8e9e7f0964074f7ed72ea80486d1542ea9f` | `b2_inputs.txt`: `23488479...174a`; `b2_cpp_output.tsv`: `17148a26...5ef5` |
| **B1** | `b1_fp_state_report.json` | `d0847e8b839c6a3d884087f49fefa2c64c74ff2f0b82e00be7fdf7721e3e8ae4` | `03c019f4891480654b339a30f1c1af4af1cfb1b607c784576b21b4889f408de0` | — |
| **B5** | `b5_history_report.json` | `f5b01f9bea6e5862256b6e1d33dadba0f1dcb0e50f94e890a850c1e0db14e0e0` | `3542b025e8e28233103528036308cd1c346fe1e4aec8c9f8c173c860ef8e0dd7` | `b5_sequences.tsv`: `559b4e59...4962`; `b5_cpp_output.tsv`: `e94c7620...5827` |

---

## 3. Detailed Batch Results

### 3.1 Batch 1 (B6) — TRAIN+VALIDATION Conditioning Distribution (Descriptive Only)

- **Timestamp:** `2026-12-08T13:57:32.263752+00:00` (`25.42 s`, `stop_triggered: false`)
- **Cross-check:** Exact-integer vs. naive `Fraction` cross-check passed on `1,025 / 1,025` rows (including the top-25 highest-$c$ windows).
- **Outputs extracted for downstream batches:** `17,111` distinct raw `TransactionAmt` literals (B3), `361,263` distinct non-fallback variance bit patterns (B2), and `662` stratified real windows (B4).

| Metric | TRAIN (`295,270`) | VALIDATION (`147,635`) | Combined (`442,905`) |
| :--- | ---: | ---: | ---: |
| Inside `D_math` | `295,270` (`100%`) | `147,635` (`100%`) | `442,905` (`100%`) |
| Non-fallback rows | `242,361` | `136,126` | `378,487` |
| Fallbacks: `n < 2` (`n=0` / `n=1`) | `49,682` (`31,681` / `18,001`) | `10,572` (`6,333` / `4,239`) | `60,254` (`38,014` / `22,240`) |
| Fallbacks: `min == max` | `3,227` | `937` | `4,164` |
| `flag = true, z_exact = 0` | `159` | `29` | `188` |
| Cap active (`> 500` strict priors) | `28,208` | `31,707` | `59,915` |
| Cap-boundary tie rows (`K`-th & `K+1`-th equal `dt`) | `10` | `10` | `20` |
| A2 guard triggers on non-fallback | `0` | `0` | `0` |
| `c` bucket `[0, 1)` | `98,266` | `70,245` | `168,511` |
| `c` bucket `[1, 1e2)` | `143,890` | `65,811` | `209,701` |
| `c` bucket `[1e2, 1e4)` | `197` | `69` | `266` |
| `c` bucket `[1e4, 1e6)` | `8` | `1` | `9` |
| `c` bucket `>= 1e6` | `0` | `0` | `0` |
| `c` quantiles: p50 / p99 / p99.99 / max | `1.11` / `12.60` / `1,163.2` / `33,997.67` | `0.98` / `7.64` / `447.9` / `220,069.00` | `1.06` / `11.06` / `761.8` / `220,069.00` |
| `min pop_std` (`tid`) | `0.005` (`3278856`) | `0.010` (`3301023`) | `0.005` (`3278856`; `~150` orders of magnitude above Step 3 floor `1.193e-153`) |

- **DEC-3 order check across all TRAIN+VALIDATION rows:** `13,426` equal-`dt` groups total (`60` same-entity equal-`dt` groups), `0` groups where `TransactionID` was out of order relative to CSV order, and **`0` divergent window rows**.
- **High-$c$ tail structure:** All `9` rows with `c >= 1e4` (`8` TRAIN, `1` VALIDATION) occur at small window sizes (`n = 2` or `n = 3`), peaking at `tid = 3301023` (`VALIDATION`, `n = 2`, `c = 220,069.0`, `z ∈ [1, 3)`).

---

### 3.2 Batch 2 (B3) — Multi-Language Parse & Round-Trip Parity (`R3`)

- **Part 1 (Java Temurin `25.0.4.1` + Jackson `2.19.0` + Python `3.11.7` + Pure-Integer Exact `Fraction` Oracle):**
  - Timestamp: `2026-12-08T14:13:13.110440+00:00` (`0.96 s`).
  - `24,174` unique tokens tested (`17,111` CSV literals with `0` Java regex failures, `39` edge forms, `24` exact binary64 half-ULP midpoint stress cases, `2,000` 3-decimal synthetics, `5,000` 17-digit synthetics).
  - Exact 7-way bit-identity across all `24,174 / 24,174` production-path representations (`oracle_raw == python_raw == java_parseDouble == oracle_java_tostring == python_java_tostring == oracle_jackson_emit == python_jackson_emit`). Jackson `2.19.0 writeValueAsString(double)` matched `Double.toString(double)` character-for-character (`0` diffs).
- **Part 2 (C++ `nlohmann::json 3.11.2` + `feature_codec::decodeTransactionEvent` + Reverse `dump()` -> Python/Oracle):**
  - Timestamp: `2026-12-09T10:51:58.188742+00:00` (`0.16 s`).
  - `29,401` forward tokens (`29,400` production-path + `1` bare `"-0"`), `29,401` reverse `nlohmann::json::dump()` outputs.
  - **`0 / 29,400`** production-path forward mismatches, **`0 / 29,401`** reverse-leg mismatches (`float()`, `json.loads()`, and exact `Fraction` oracle all bit-identical), **`0`** `decodeTransactionEvent` rejections.
- **Closed `STOP` Dispositions (2 events, identical root cause):**
  - Both Part 1 (`b3_part1_parse_report.json`) and Part 2 (`b3_part2_cpp_parse_report.json`) triggered `STOP` solely on synthetic edge case `edge_form_17114` (bare token `"-0"` with no decimal point or exponent).
  - **Root cause:** JSON parsers (`Jackson readValue`, `nlohmann::json::parse`, and `decodeTransactionEvent`) tokenize bare `"-0"` as a JSON integer `0` and widen it to `+0.0` (`0000000000000000`), whereas `Double.parseDouble("-0")`, Python `float("-0")`, and the exact oracle preserve `-0.0` (`8000000000000000`).
  - **Production impact & caveat:** Zero impact on the Java gateway path: `CsvValues.java` uses `Double.parseDouble` and `EventJson.toJson` (`Jackson 2.19.0`) always serializes `-0.0` as `"-0.0"`, which round-tripped bit-identically (`8000000000000000`) through every stage forward and reverse. Recorded as a documented wire caveat applicable only if a non-Java producer ever emitted bare `"-0"`. Both raw STOP reports are preserved untouched per P0 append-only rules; dispositions were approved prior to resuming (`2026-12-08T14:16Z` and `2026-12-09`).

---

### 3.3 Batch 3 (B4) — Exact Rational Oracle (`O`) & 4-Way Differential Suite (`R1`, `R5`, `R6`)

- **Timestamp:** `2026-12-09T11:06:15.184327+00:00` (`2.09 s`, `seed = 20261208`, `stop_triggered: false`)
- **Mandatory Oracle `O` Self-Validation:** Passed all 4 P0 checks before scoring (`known_answers_passed: true`, `20` cross-check cases, max relative diff `256`-bit vs. `512`-bit `isqrt` = `1.659e-78`, max relative diff vs. `Decimal(prec=100)` = `1.659e-78`, exact permutation invariance).
- **Case Composition (`1,217` total):** `76` Class A fallbacks, `1,137` Class B (`D_math`) rows (`662` stratified real TRAIN+VAL windows + `475` synthetic non-fallback), `4` Class C out-of-domain probes.
- **Rule Verdicts:**
  - **R1 (`PASS`):** `0` mismatches across all `1,213` Class A+B rows (C++ visitor == C++ helper == Python mirror `M` visitor == Python mirror `M` helper, 64-bit exact value & flag).
  - **R5 (`PASS`):** `0` violations across all `1,137` Class B rows. Maximum conservative `err / B_row = 0.4653` (achieved on real VALIDATION row `tid = 3301023`, `n = 2`, `c ≈ 220,069.0`, `z ≈ 1.0`, `102,400` ULPs vs. exact oracle) — confirming a `~2.15×` safety margin on the worst real row and zero falsifications up through synthetic `c = 1e8`.
  - **R6 (`PASS`):** `0` violations across all `1,213` Class A+B rows; all `76` fallbacks returned `flag = false` and `+0.0` (`0000000000000000`).

#### B4 2D Grid: `max(err / B_row)` & `max(ULP vs. Oracle)` on Class B (`1,137` Rows)

| `c` Bucket | `z_exact = 0` (`flag=true`) | `(0, 1)` | `[1, 3)` | `[3, 10)` | `[10, 100)` | `>= 100` |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **`[0, 1)`** (`262`) | `n=4`: `0.000` (`0` ULP) | `n=220`: `0.1372` (`8.75e18`* ULP) | `n=24`: `0.0541` (`16` ULP) | `n=5`: `0.0430` (`4` ULP) | `n=5`: `0.0661` (`18` ULP) | `n=4`: `0.0019` (`0` ULP) |
| **`[1, 1e2)`** (`437`) | `n=34`: `0.3741` (`4.39e18`* ULP) | `n=225`: `0.3477` (`3.16e16`* ULP) | `n=121`: `0.2443` (`69` ULP) | `n=34`: `0.1869` (`5` ULP) | `n=17`: `0.2564` (`65` ULP) | `n=6`: `3.06e-63` (`0` ULP) |
| **`[1e2, 1e4)`** (`272`) | `n=12`: `0.0918` (`4.44e18`* ULP) | `n=35`: `0.3609` (`1,479` ULP) | `n=45`: `0.4644` (`267` ULP) | `n=21`: `0.2516` (`9` ULP) | `n=86`: `0.3067` (`5,924` ULP) | `n=73`: `0.2451` (`13` ULP) |
| **`[1e4, 1e6)`** (`38`) | `n=6`: `0.1053` (`4.46e18`* ULP) | `n=3`: `3.80e-7` (`19` ULP) | `n=8`: **`0.4653`** (`102,400` ULP) | `n=3`: `3.68e-6` (`23` ULP) | `n=8`: `0.1053` (`180,827` ULP) | `n=10`: `0.2870` (`57` ULP) |
| **`>= 1e6`** (`128`) | `n=12`: `0.0437` (`4.48e18`* ULP) | `n=11`: `0.1789` (`3.49e16`* ULP) | `n=32`: `0.1293` (`4.61e18`* ULP) | `n=34`: `0.2565` (`9.22e18`* ULP) | `n=30`: `0.1789` (`1.98e16`* ULP) | `n=9`: `1.02e-5` (`49` ULP) |

*\*Large ULP counts (`~10¹⁶–10¹⁸`) occur strictly when `z_exact = 0` or when rounding error crosses `0.0` (spanning the subnormal and negative-exponent ULP index space), while absolute error remains `<= 0.374 × B_row`.*

#### B4 Top-5 Highest `err / B_row` Cases

| Rank | Case ID | Group | `n` | `c` | `z_exact` | `err / B_row` | ULP vs. Oracle |
| :---: | :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| 1 | `real_top_c_3301023` | `real_validation` | `2` | `220,069.00` | `+1.000` | `0.4653` | `102,400` |
| 2 | `real_c_[1e2,1e4)_3383844` | `real_validation` | `2` | `144.32` | `+1.000` | `0.4644` | `69` |
| 3 | `real_c_[1e2,1e4)_3002106` | `real_train` | `2` | `102.40` | `-1.000` | `0.4501` | `96` |
| 4 | `real_top_c_3033681` | `real_train` | `2` | `12,507.80` | `-1.000` | `0.4092` | `5,120` |
| 5 | `real_z_exact_0_3014371` | `real_train` | `3` | `12.97` | `0.000` | `0.3741` | `4.39e18` (crosses `0.0`) |

- **Descriptive `math.fsum` divergence (ungated):** `513 / 1,137` Class B rows differed in bit pattern from sequential accumulation (`max_abs_diff = 21.3485` at extreme synthetic `c`), confirming why `math.fsum` is unsuitable as an R1 parity reference.
- **Class C Out-of-Domain Characterization (`4` probes):** All `4` probes remained 4-way bit-identical across C++ visitor, C++ helper, and both Python mirror paths:
  - `class_c_underflow_3e_200`: `0.0` (`0000000000000000`), `flag = false` (A2 underflow guard)
  - `class_c_sq_overflow_1e200_pos`: `0.0` (`0000000000000000`), `flag = true` (`finite / +Inf`)
  - `class_c_sq_overflow_1e200_neg`: `-0.0` (`8000000000000000`), `flag = true` (`-finite / +Inf`)
  - `class_c_sum_overflow_1e308`: `NaN` (`fff8000000000000`), `flag = true` (`+Inf / +Inf`)

---

### 3.4 Batch 4 (B2) — Three-Way `sqrt` Correct Rounding (`R2`)

- **Timestamp:** `2026-12-09T11:16:38.115016+00:00` (`5.03 s`, `seed = 20261208`, `stop_triggered: false`)
- **Codegen verification (`objdump -d` on `step4_sqrt_eval`):** Emits `pxor %xmm1,%xmm1; ucomisd %xmm0,%xmm1; ja <sqrt>; sqrtsd %xmm0,%xmm0; ret` — hardware `sqrtsd` on every `x >= 0` (and `NaN`/`+Inf`), matching `amount_zscore_vs_entity_history.cpp.obj`.
- **Oracle self-validation:** `9` exact boundary edges and `612` independent `Decimal(prec=100)` cross-checks passed.
- **Results (`1,378,970` total inputs):** `361,263` real B6 variances, `950,000` random normal, `50,000` random subnormal, `17,695` exact squares and `±1, ±2` ULP neighbors, and `3` non-negative specials (`+0.0`, `-0.0`, `+Inf`) were `100%` `BIT_IDENTICAL` (`1,378,961 / 1,378,961`, `0` ULP diffs). All `9` out-of-domain specials (`-Inf`, `5` negatives, `3` `qNaN`s) matched IEEE-754 semantics (`SPECIAL_IEEE_AGREE`, `0` mismatches; C++ returned `qNaN` and Python raised `ValueError` on negative inputs; `qNaN` payloads matched bit-for-bit).

---

### 3.5 Batch 5 (B1) — Runtime FP Control State (`R4`)

- **Timestamp:** `2026-12-09T11:22:13.011643+00:00` (`1.12 s`, `stop_triggered: false`)
- **Method:** P0 fallback (`_mm_getcsr()` in C++, `ucrtbase._controlfp_s` via `ctypes` in Python; `gdb` absent on MSYS2 UCRT64; unconnected local Kafka handles with zero broker/topic activity).
- **Results (`R4 = PASS`):**
  - **C++ non-Kafka (`step4_harness.exe`, 2 samples):** `raw = 0x1f80`, `ctrl = 0x1f80` (`RC = 0`, `FTZ = 0`, `DAZ = 0`) before and after z-score computation.
  - **C++ Kafka DLLs (`b1_mxcsr_kafka.exe`, `librdkafka 2.15.0`, 6 samples):** Both `librdkafka++.dll` and `librdkafka.dll` verified loaded in-process. `ctrl = 0x1f80` (`RC = 0`, `FTZ = 0`, `DAZ = 0`) held across all 6 stages (entry, `RdKafka::Conf`, unconnected `Producer::create`, unconnected `KafkaConsumer::create`, z-score execution, teardown). Sticky status bits transitioned `0x00 -> 0x24` (`PE + ZE`) inside `Producer::create` with zero change to control bits.
  - **Python `3.11.7` (`ucrtbase._controlfp_s`, 5 samples):** `0x0008001f` (`RC_NEAR`, `DN_SAVE`) unchanged across baseline, `import numpy`, `import pandas`, `import feature_reference_engine`, and z-score execution.
- **Recorded Limitation:** Establishes MXCSR and `_controlfp_s` state at the sampled execution points only (not continuous instruction-level tracing under `gdb`, and without live Kafka broker traffic per the zero-Kafka-write rule).

---

### 3.6 Batch 6 (B5) — History Retention, Cap Rollover & Tie Boundaries (`R1`, `R6`, DEC-3)

- **Timestamp:** `2026-12-09T11:28:00.824609+00:00` (`33.27 s`, `stop_triggered: false`)
- **3-Way Step Parity (`14` sequences, `30,253` steps):** C++ `EntityAmountHistory` == Python mirror `M` == independent unbounded `(dt, seq)` oracle on **`30,253 / 30,253` steps** (`0` mismatches in `prior_count`, `priors_fnv1a`, `first_prior_hex`, `last_prior_hex`, `z_hex`, or `flag`; `0` R6 violations), covering `499/500/501` straddles, `500 + 350` trailing tie runs, a `600`-event tie block (`> K_HIST`), constant-window rollover (`step 501 flag=true` -> `step 502 flag=false, +0.0`), and full chronological replays of all `8` real cap-boundary-tie entities (`26,275` steps).
- **Constructive DEC-3 Proof:** Swapping two distinct amounts (`100.0`, `999.0`) sharing the `500`-th/`501`-st cap-boundary timestamp (`dt = 10`) produced deterministic 3-way agreement within each order, diverged at `dt = 510` (`z = 0.439666` vs. `5.990762`, `|Δz| = 5.551096`), and reconverged bit-identically at `dt = 511`.
- **Real TRAIN+VALIDATION Cap-Boundary Tie Audit (`0` HOLDOUT, `isFraud` excluded):**
  - `20` boundary-tie rows (`10` TRAIN, `10` VALIDATION) across `8` distinct entities (`card1 ∈ {4461, 9633, 12501, 12695, 15497, 15885, 16132, 17188}`).
  - **`16` value-sensitive rows** (`10` TRAIN, `6` VALIDATION) where distinct amounts share the tied `500`-th/`501`-st timestamp (`max worst-case |Δz| = 0.003138` on TRAIN `tid = 3177304`), and `4` value-invariant rows (`VALIDATION`, identical tied amounts).

---

## 4. Empirical Inputs to Step 5 (DEC-4 Tolerance Freeze — No Rules Changed Here)

All tolerances and contract decisions remain **unfrozen** until Step 5 (`rev1.9_decision_register.md`). Step 4 establishes the following verified empirical facts for Step 5:

1. **Same-platform parity (x86-64, GCC `16.2.0` `-O3 -std=c++20` without FMA vs. CPython `3.11.7` sequential mirror `M`):** Bit-identical (`0` ULPs, `0` flag diffs) across every Class A, Class B, and Class C case tested (`1,217` B4 cases + `30,253` B5 steps + `1,378,961` B2 `sqrt` values + `29,400` B3 production-path tokens).
2. **Real-data conditioning vs. Step 3 `B_row`:** All `442,905` TRAIN+VALIDATION rows lie inside `D_math` (`min pop_std = 0.005`), with `9` real rows in `c ∈ [1e4, 1e6)` (all at `n ∈ {2, 3}`, max `c = 220,069.0`). An arbitrary `c <= 1e4` cutoff would leave live rows unasserted, whereas Step 3's per-row `B_row` held everywhere with `0` violations and a `~2.15×` margin (`max err / B_row = 0.4653` on `tid = 3301023`).
3. **Cross-implementation / non-sequential tolerance:** Even on well-conditioned windows, `math.fsum` differed from sequential accumulation on `513 / 1,137` Class B rows (`max |Δz| = 21.35` at extreme synthetic `c`), confirming that any future non-sequential reference (e.g., NumPy/pandas pairwise sum or AArch64 FMA) must be gated against a conditioning-aware bound (`2 · B_row` / `B_row` per Step 3) rather than a flat unconditioned scalar tolerance.
4. **DEC-3 & bare `"-0"` contract notes:** While CSV order matches `(TransactionDT, TransactionID)` on `100%` of TRAIN+VALIDATION (`0` divergent windows), `16 / 20` real cap-boundary tie rows are value-sensitive to tie reordering (`max |Δz| = 0.003138`), justifying DEC-3 as an explicit contract lock. Bare JSON-integer `"-0"` collapses to `+0.0` in Jackson `readValue` and `nlohmann::json`, so non-Java producers should emit `"-0.0"` if negative zero sign preservation is ever required.