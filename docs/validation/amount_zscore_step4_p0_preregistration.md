# Step 4 Pre-Registration Specification (P0) — `amount_zscore_vs_entity_history`

- **Audit Phase:** Step 4 of 5 (Runtime, Differential, Parse, and Exact-Oracle Testing for DEC-4)
- **Pre-Registration Date:** 2026-12-08
- **Status:** **FROZEN BEFORE EXECUTION** (append-only once hashed; any subsequent additions, harness/case hashes, or batch approvals are recorded strictly as dated addenda at the bottom of this file — never retroactive edits to Sections 1–9)
- **Prerequisite Audits Closed:**
  - Step 1: `docs/validation/numerical_domain_audit_train_validation.md`
  - Step 2: `docs/validation/amount_zscore_step2_source_audit.md`
  - Step 3: `docs/validation/amount_zscore_step3_audit.md`
- **No Tolerance Frozen:** Step 4 gathers runtime, parity, parse, conditioning, and bound-falsification evidence only. DEC-4 tolerance freeze occurs in Step 5.

---

## 1. Data Scope & Leakage Controls

- **Source file:** `data/raw/ieee-cis/train_transaction.csv`
- **Recorded full-file SHA-256 (carried from prior Stage 1 / frequency-table artifacts; file is NOT re-hashed during Step 4 so FINAL HOLDOUT bytes are never read):**
  `3a5c83ab6b3cc13dcabe5ffa9f522307fd5f7f7b6e6f6a60c32284ca6283d642`
  *(Sources: `experiments/frequency_table_artifacts/freq-c1.8-a1-dd3be4cac0ce.meta.json:15`, `experiments/entity_key_feasibility_stratified_report.json:6`)*
- **Allowed columns (`usecols`, loaded with `dtype=str` to prevent pandas coercion):**
  `['TransactionID', 'TransactionDT', 'TransactionAmt', 'card1', 'card2', 'card3', 'card5', 'addr1']`
- **Label & Holdout Isolation (Hard Runtime Assertions):**
  1. Runtime assertion at load: `'isFraud' not in loaded_columns` and `set(loaded_columns) == set(usecols)`.
  2. Stream/stop or filter strictly to `TransactionDT <= 11,246,605` (TRAIN `86,400–7,306,520`, VALIDATION `7,306,535–11,246,605`). Assert exact counts: `TRAIN == 295,270`, `VALIDATION == 147,635`, combined `== 442,905`. Zero FINAL HOLDOUT (`TransactionDT > 11,246,605`) rows are parsed, stored, or reported.
  3. Parse `card2`, `card3`, `card5`, `addr1` as strict integers (allowing canonical `.0` fractional zero strings such as `"111.0"` as stored in IEEE-CIS CSV, rejecting any non-zero fractional part or non-numeric token), with empty string mapped to locked Contract §D placeholders (`card2 -> -1`, `card3 -> -2`, `card5 -> -3`, `addr1 -> -4`). Assert `card1` is non-null on every row, and assert zero negative non-null values for `card2`, `card3`, `card5`, `addr1` (no placeholder collision).
  4. Reconstruct composite `ProxyEntityKey` and entity windows independently from Contract §D text — do **not** import or copy `feature_reference_engine.py` or C++ source.
- **Kafka & Production Immutability:**
  - Zero writes to Kafka; zero new topics; zero modifications to `transaction.events` or `feature.vector`; zero modifications to production source or build flags.

---

## 2. Environment & Artifact Identity Manifest

| Component | Verified Value |
| :--- | :--- |
| **Git HEAD** | `30a537008a3c6d8df30927163f07b6170ae1e8c9` |
| **Scoped Git Status (`services/feature-engine-cpp`)** | Clean (0 modified, 0 untracked files) |
| **Uncommitted Working Tree Note** | Working tree contains prior uncommitted docs/scripts/Java-gateway work outside `services/feature-engine-cpp/` (recorded in pre-P0 status snapshot) |
| **Audited Static Library** | `services/feature-engine-cpp/build-release/libfeature_engine.a` (`589,024` B, Oct 25 22:17) |
| **`libfeature_engine.a` SHA-256** | `7e0714429f52f89f6941d3c7172fbe258b43d2f8a92b824473e6106978c77934` |
| **Audited Z-Score Object** | `build-release/CMakeFiles/feature_engine.dir/src/features/behavioral/amount_zscore_vs_entity_history.cpp.obj` (`3,988` B) |
| **Z-Score `.obj` SHA-256** | `760b467b63e7c8f782b8ca64a98177db8c102e6da0ef154c51edc99440c0462f` |
| **C++ Compiler & Flags** | `C:\msys64\ucrt64\bin\c++.exe` — `c++.exe (Rev4, Built by MSYS2 project) 16.2.0` (`x86_64-w64-mingw32`); `-O3 -DNDEBUG -std=c++20` (default `-march=nocona -mtune=generic`) |
| **`nlohmann::json` Version** | `3.11.2` (`abi_macros.hpp`) |
| **Python Interpreter** | `C:\Users\manda\AppData\Local\Programs\Python\Python311\python.exe` — `CPython 3.11.7 (tags/v3.11.7:fa7a6f2, Dec 4 2023, 19:24:49) [MSC v.1937 64 bit (AMD64)]` |
| **Python Libraries** | Stdlib `fractions.Fraction`, `math.isqrt`, `decimal`; `pandas 2.3.2`, `numpy 2.2.6`, `mpmath 1.3.0` |
| **Java / JDK (for B3)** | `D:\Java\Terminus\bin\java.exe` — `OpenJDK 25.0.4.1 2026-08-18 LTS` (`Temurin-25.0.4.1+1`, 64-Bit Server VM) |
| **Debugger (`gdb`)** | Not installed in MSYS2 UCRT64 (B1 uses pre-registered `_mm_getcsr()` C++ harness fallback) |
| **OS** | `Microsoft Windows 11 Home Single Language`, Version `10.0.26300` (Build `26300`) |
| **CPU** | `12th Gen Intel(R) Core(TM) i5-12450H` (8 cores / 12 logical processors) |

*Harness source SHA-256, compiled harness binary SHA-256, and generated synthetic case-file SHA-256 hashes will be appended in dated P0 Addenda prior to executing the first batch that uses them.*

---

## 3. C++ Step 4 Harness Specification

- **Build Isolation:** Built in a fresh directory outside `build-release/` (e.g., `services/feature-engine-cpp/build-step4-harness/`).
- **Zero Production Recompilation:** Links directly against the pre-existing `build-release/libfeature_engine.a` (`SHA-256 7e071442...7934`); zero production `.cpp` translation units are recompiled.
- **Compiler & Flags:** Harness TU compiled with `C:\msys64\ucrt64\bin\c++.exe -O3 -DNDEBUG -std=c++20` (matching the audited production flags).
- **Parse Isolation for B4:** All B4 numerical test inputs and outputs cross the Python/C++ harness boundary as exact 16-character hexadecimal IEEE-754 binary64 bit patterns (`uint64_t`), so decimal-string parsing never confounds B4. Parsing is tested exclusively in B3.
- **B2 Verification:** Confirm via `objdump -d` that the harness's `std::sqrt` call path emits hardware `sqrtsd`.

---

## 4. Exact-Arithmetic Oracle Specification (`O`)

- **Input Representation:** Exact binary64 values consumed by the implementations, converted via Python `fractions.Fraction(x)` (exact dyadic rationals, zero rounding on entry).
- **Exact Mean & Sum of Squared Deviations:**
  $$m = \frac{1}{n}\sum_{i=1}^{n} x_i, \qquad Q = \sum_{i=1}^{n} (x_i - m)^2, \qquad z^2 = \frac{(x - m)^2 \cdot n}{Q}$$
  computed exactly in `fractions.Fraction`.
- **Scaled-Integer Square Root (`>= 256` Significant Bits of `z`, `σ`, and `c`):**
  - For any positive exact rational $N / D$, choose integer shift $k$ per row so that $r = \operatorname{isqrt}(\lfloor N \cdot 4^k / D \rfloor)$ satisfies $r \ge 2^{255}$ (at least `256` significant bits of the root, i.e., a radicand of at least `512` bits, yielding `~77` significant decimal digits of relative precision regardless of magnitude).
  - Lower/upper exact rational brackets are $[r / 2^k,\; (r + 1) / 2^k]$.
  - Apply the same per-row scaled-`isqrt` procedure to $\sigma = \sqrt{Q/n}$, $c = |m| / \sigma$, and $|z| = \sqrt{z^2}$, restoring the exact sign of $z$ from $\operatorname{sign}(x - m)$.
  - When $x == m$ exactly (`Fraction(x) == m`), `z_exact = Fraction(0)` exactly, and `err / B_row` is evaluated against `B_row > 0` (driven by $\rho_{\max} > 0$).
- **Oracle Self-Validation (Mandatory Before B4 Scoring):**
  1. Known-answer test cases with exact closed-form rational/integer `z`.
  2. Agreement between `256`-bit and `512`-bit scaled-`isqrt` outputs to `< 2^-250` relative.
  3. Cross-check against an independent `decimal.Decimal` implementation at `prec = 100`.
  4. Exact invariance of `O` under random permutations of prior arrays.

---

## 5. Outcome Classes & Row Partition

### 5.1 Outcome Classes (Bit-Pattern Comparison)
All floating-point comparisons use exact 64-bit IEEE-754 bit patterns (`struct.pack('>d', x)` / `std::bit_cast<uint64_t>`), so `-0.0` (`0x8000000000000000`) $\ne$ `+0.0` (`0x0000000000000000`).

- `BIT_IDENTICAL`: Exact 64-bit pattern match and identical `entity_amount_history_sufficient` flag.
- `ULP_DIFF`: Both finite, flags equal, bit patterns differ (record signed/unsigned ULP distance; treat `-0.0` vs `+0.0` as non-identical and log explicitly).
- `FLAG_MISMATCH`: `entity_amount_history_sufficient` differs.
- `NAN_OR_INF`: Either output is `NaN` or `±Inf`.

### 5.2 Disjoint Row Classes
1. **Class A — Fallback (`n < 2` or `min == max` on exact doubles):** R1 and R6 apply (`flag == false`, `ẑ == +0.0` exact bit pattern `0x0000000000000000`). R5 does not apply.
2. **Class B — In-Domain `D_math` Non-Fallback (`2 <= n <= 500`, `min != max`, and every prior $x_i$ and current $x$ in $\{0\} \cup [2^{-390}, 2^{500}]$):** R1, R5, and R6 (`flag == true`) all apply.
3. **Class C — Out-of-Magnitude-Domain Non-Fallback (`2 <= n <= 500`, `min != max`, at least one prior $x_i$ or current $x$ outside $\{0\} \cup [2^{-390}, 2^{500}]$):** R5 and R6 do **not** apply (underflow flips `flag` to `false`; square/sum overflow yields `±0.0`/`Inf`/`NaN`). Characterize and report separately; check R1 separately (logging any `-0.0` vs `+0.0` sign difference).

---

## 6. Pre-Registered Rules & Stop Conditions (R1–R6)

Pass/fail rules are fixed before any run. A **STOP** condition halts Step 4 immediately for investigation and reporting, with no automatic retry and no post-hoc rule edits.

- **R1 (Cross-Implementation Determinism):** C++ visitor (`computeAmountZscoreVsEntityHistory`), C++ vector helper (`computeAmountZscoreFromPriors`), and Python sequential mirror (`M`) must be pairwise `BIT_IDENTICAL` (value bits and sufficiency flag) on every tested case. **Any mismatch → STOP.**
- **R2 (Square-Root Correct Rounding):** `std::sqrt` (`sqrtsd` confirmed by `objdump`), Python `math.sqrt`, and the exact integer-`isqrt` correctly-rounded binary64 reference must be three-way `BIT_IDENTICAL` on all finite non-negative B2 inputs (and agree on special-value IEEE outputs for negative/NaN/`±Inf`/`±0.0`). **Any mismatch → STOP.**
- **R3 (Decimal-to-Binary64 & Reverse-Leg Parse Parity):** Resulting binary64 bit patterns must be identical across `nlohmann::json 3.11.2`, Python `float()`, Java `Double.parseDouble` / emitted JSON numeric tokens, and an exact `Fraction`→correctly-rounded-binary64 oracle across all distinct TRAIN+VALIDATION `TransactionAmt` literals, Java-emitted tokens, and edge forms (`1.0E-4`, `128`, `-0.0`, 17-digit round-trip values), plus reverse leg (`C++ double -> nlohmann::json::dump() -> Python float()`). **Any disagreement → STOP.**
- **R4 (Runtime FP Control State):** Sample MXCSR in C++ (expect `0x1F80`: `RC = 00` round-to-nearest-even, `FTZ = 0`, `DAZ = 0`) and `_controlfp_s` in Python (`ctypes`). Because `gdb` is absent on this machine, C++ B1 uses a minimal harness compiled with `-O3 -DNDEBUG -std=c++20` calling `_mm_getcsr()` both (a) after loading `librdkafka++.dll` / `librdkafka.dll` and constructing a local mock/unconnected client handle (independently verifying zero live broker/topic activity) and (b) on the non-Kafka parity path. **Any non-default RC, FTZ, or DAZ → STOP.** *(Limitation recorded: establishes state at the sampled points only.)*
- **R5 (Step 3 Single-Implementation Bound Falsification — Class B Rows Only):**
  - Applies separately to each of the three bit-identical implementations (C++ visitor, C++ helper, Python sequential mirror) against `z_exact` from oracle `O` on every Class B (`D_math`) case.
  - Pre-registered formula (simplified direct form proven in Step 3):
    $$B_{\text{row}} = \rho_{\max} + (|z_{\text{exact}}| + \rho_{\max})\,\tilde{\eta}$$
    with exact rationals:
    $$u = 2^{-53}, \quad s = 2u, \quad \gamma_k = \frac{ku}{1 - ku}, \quad \rho_{\max} = \gamma_n (c + 1), \quad g = 2u + s + \frac{\gamma_{n+3}}{2}, \quad \varepsilon_1 = 10^{-13}, \quad \tilde{\eta} = g(1 + \varepsilon_1) + \frac{\rho_{\max}^2}{2}$$
  - All constants and arithmetic for $B_{\text{row}}$ are computed in exact Python `fractions.Fraction` (using the `>= 256`-bit scaled-`isqrt` rational values of $c$ and $|z_{\text{exact}}|$).
  - Report the distribution and cell-wise maxima of $\text{err} / B_{\text{row}} = |\hat{z} - z_{\text{exact}}| / B_{\text{row}}$.
  - **Any Class B case with $\text{err} / B_{\text{row}} > 1$ → STOP (Step 3 derivation falsified).**
  - R5 is strictly a falsification check and is never used to set a numerical tolerance.
- **R6 (Sufficiency Flag & Fallback Semantics):**
  - On all Class A and Class B rows, `entity_amount_history_sufficient == (n >= 2 and min != max)`.
  - On all Class A rows, `ẑ == +0.0` (`0x0000000000000000`). **Any violation → STOP.**

---

## 7. Pre-Registered Stratification & Reporting

### 7.1 Fixed Bucket Edges
- **`c` buckets (Class B rows):**
  `[0, 1)`, `[1, 1e2)`, `[1e2, 1e4)`, `[1e4, 1e6)`, `>= 1e6`
  *(In B6, also report split-level quantiles and tail counts at `c >= 1e2`, `c >= 1e4`, `c >= 1e6`.)*
- **`|z_exact|` buckets:**
  - `Fallback (flag == false)` *(Class A)*
  - `flag == true, z_exact == 0` *(Class B exact-mean hits)*
  - `(0, 1)`, `[1, 3)`, `[3, 10)`, `[10, 100)`, `>= 100` *(Class B nonzero)*
- **2D Reporting Grid (B4):** Report `count` and `max(err / B_row)` for every `(c-bucket × |z_exact|-bucket)` cell, plus overall max ULP error vs. `z_exact` and vs. a secondary `math.fsum` reference (reported descriptively only, not gated).

### 7.2 JSON Report Schema
Every batch writes a deterministic JSON summary containing:
- `batch_id`, `timestamp_utc`, `p0_sha256`, `git_head`, input/harness SHA-256s;
- `outcome_counts` (`BIT_IDENTICAL`, `ULP_DIFF`, `FLAG_MISMATCH`, `NAN_OR_INF`);
- `rule_verdicts` (`PASS` / `STOP` per applicable rule R1–R6);
- Stratified counts, quantiles, max observed errors, and max `err / B_row` per `(c × |z_exact|)` cell;
- Explicit `stop_triggered` boolean and full row payload for any `STOP` event.

---

## 8. Batch Execution Sequence & Case Matrix

Execution proceeds strictly in batches with explicit timestamped approval before each batch:

| Order | Batch | Scope & Method | Build Needed? |
| :--- | :--- | :--- | :--- |
| 0 | **P0** | Commit/freeze & hash this document before any run | No |
| 1 | **B6** | Read-only Python conditioning distribution over TRAIN + VALIDATION (`442,905` rows): `n`, exact `c`, `σ/|mean|`, fallback class, proximity to `!(pop_std > 0)` guard, quantiles & tail counts per split; also detect DEC-3 tie-order divergence between CSV row order and ascending `TransactionID` order | No |
| 2 | **B3** | Parse parity across all distinct TRAIN+VALIDATION CSV literals, Java Temurin `25.0.4.1` emitted tokens, edge forms (`1.0E-4`, `128`, `-0.0`, 17-digit), `nlohmann::json 3.11.2`, Python `float()`, exact-rounded `Fraction` oracle, and reverse leg (`C++ dump -> Python`) | Python+Java first; C++ leg via Step 4 harness |
| 3 | **B4** | Exact-oracle (`O`) + 4-way differential suite (C++ visitor, C++ helper, Python mirror `M`, descriptive `fsum` ref) on synthetic stress matrix (fixed seeds) + stratified real TRAIN+VALIDATION windows from B6 + optional read-only check on existing TRAIN `feature.vector` dump (excluding any DEC-3 order-divergent windows from numeric parity and listing them) | Step 4 harness (`build-step4-harness/`) |
| 4 | **B2** | Three-way `sqrt` parity (`sqrtsd`, Python `math.sqrt`, exact integer-`isqrt` binary64) on all in-domain B6 variance bit patterns, `10^6` seeded random binary64 values across exponents, neighbors of exact squares, and out-of-domain IEEE specials (negative, NaN, `±Inf`, `±0.0`) | Step 4 harness |
| 5 | **B1** | Runtime MXCSR (`_mm_getcsr()` with `librdkafka++.dll`/`librdkafka.dll` loaded on mock/unconnected config + non-Kafka parity path) and Python `_controlfp_s` (`ctypes`) | Step 4 harness |
| 6 | **B5** | History & tie-boundary semantics: tie where K-th and (K+1)-th priors share `dt` (DEC-3-sensitive case vs. naive `(dt, seq)` store), tie runs straddling `499/500/501`, and count of boundary-sensitive rows in TRAIN+VALIDATION | Step 4 harness |

### Fixed B4 Synthetic Case Matrix (Deterministic Seeds Recorded in P0 Addendum)
- **Window sizes:** `n ∈ {0, 1, 2, 3, 498, 499, 500, 501, 502, 600, 1100}` (exercising under-minimum, exact cap, and post-cap rollover).
- **Constant windows (Class A):** repeated `0.1`, `0.251`, `31937.391`, `59.0`, and `0.1 * k` non-dyadic literals.
- **One-off outliers (high `c`):** constant window with a single `0.001` deviation and a single `1-ulp` deviation.
- **ULP-adjacent pairs:** probing fallback boundary and confirming `!(pop_std > 0)` remains unreachable inside `D_math`.
- **Conditioning sweep:** constructed `c` spanning `1` to `1e8`, plus exact `x_cur == mean` (`z_exact == 0`) across `c` buckets.
- **Distributional & real windows:** seeded lognormal windows + real TRAIN+VALIDATION windows stratified across all B6 `c` buckets.
- **Out-of-magnitude-domain probes (Class C characterization only):** `3.0e-200` underflow case and `1e200` square-overflow case.

---

## 9. Append-Only Pre-Registration Log & Addenda

*(Frozen Sections 1–8 end above. Append dated entries below only.)*

- **P0 Frozen SHA-256 (Sections 1–9 prior to adding this hash line):** *(record externally in batch JSONs and Addendum A)*
- **Approval Log:**
  - *Pending explicit user approval before Batch 1 (B6).*