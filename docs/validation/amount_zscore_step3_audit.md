# Step 3 Audit Record — `amount_zscore_vs_entity_history` (Build/Binary & Mathematical Derivation)

- **Audit Phase:** Step 3 of 5 (Numerical & Binary-Level Audit for DEC-4)
- **Repository Baseline:** `HEAD 30a5370` (zero staged/unstaged changes under `services/feature-engine-cpp/`)
- **Status:** **CLOSED** (as a static build/binary audit and hand-reviewed mathematical derivation — **not** yet an independently validated error bound)
  - Static / Build / Binary Sub-Audit: **CLOSED**
  - Mathematical Derivation Review & Domain Lemma: **CLOSED** (hand-proved and hand-reviewed; Step 5 supplies independent falsification)
  - DEC-4 Tolerance Freeze: **OPEN** (no tolerance frozen until Step 5)

---

## 1. Static / Build / Binary Sub-Audit

### 1.1 Audited Object & Build Provenance
- **Object:** `services/feature-engine-cpp/build-release/CMakeFiles/feature_engine.dir/src/features/behavioral/amount_zscore_vs_entity_history.cpp.obj`
- **Size / SHA-256:** `3,988` bytes / `760B467B63E7C8F782B8CA64A98177DB8C102E6DA0EF154C51EDC99440C0462F`
- **`.rdata$zzz` Compiler Ident:** `GCC: (Rev4, Built by MSYS2 project) 16.2.0` (offset `0xb44`, size `0x30`; `.comment` absent)
- **`build-release/build.ninja` (lines 79–86):**
  - Rule: `CXX_COMPILER__feature_engine_unscanned_Release`
  - `CONFIG = Release`
  - `FLAGS = -O3 -DNDEBUG -std=c++20`
  - No `$DEFINES`, `${LAUNCHER}`, or `${CODE_CHECK}` set on the edge.
- **`build-release/CMakeFiles/rules.ninja` (lines 47–51):**
  - Invokes `C:\msys64\ucrt64\bin\c++.exe $DEFINES $INCLUDES $FLAGS -MD -MT $out -MF $DEP_FILE -o $out -c $in`.

### 1.2 Toolchain Configuration Evidence (MSYS2 UCRT64)
Queried `/ucrt64/bin/c++` (`c++.exe (Rev4, Built by MSYS2 project) 16.2.0`, `x86_64-w64-mingw32`) with `-O3 -DNDEBUG -std=c++20`:
- **Driver `-### -c -x c++ - -o /dev/null`:** Passes `"-mtune=generic" "-march=nocona" -O3 "-std=c++20"` to `cc1plus.exe`.
- **Target defaults (`-Q --help=target`):** `-m64 [enabled]`, `-m32 [disabled]`, `-march= nocona`, `-mtune= generic`, `-mfpmath= sse`, `-msse/-msse2/-msse3 [enabled]`; `-msse4*`, `-mavx*`, `-mfma`, `-mfma4` all `[disabled]`.
- **Optimizer FP defaults (`-Q --help=optimizers`):** `-fassociative-math`, `-ffinite-math-only`, `-freciprocal-math`, `-frounding-math`, `-funsafe-math-optimizations` all `[disabled]`; `-fmath-errno`, `-fsigned-zeros`, `-ftrapping-math` `[enabled]`; **`-ffp-contract=[off|on|fast] fast`**.
- **Predefined macros (`-dM -E`):** `__FLT_EVAL_METHOD__ 0`, `__FINITE_MATH_ONLY__ 0`, `__SSE__ 1`, `__SSE2__ 1`, `__SSE3__ 1`, `__SSE_MATH__ 1`, `__SSE2_MATH__ 1`, `__STRICT_ANSI__ 1`, `__x86_64__ 1`.
- **Latent DEC-4 Caveat:** `-ffp-contract=fast` is enabled by default. Non-contraction in the audited object currently depends on `-march=nocona` disabling `-mfma`. Any future build targeting FMA-capable microarchitectures (e.g., `-march=haswell`, `-march=x86-64-v3`, `-march=native`) without `-ffp-contract=off` will silently introduce FMA contraction; the forward-error bound `B`/`T` still holds under FMA, but cross-language bit-parity (R1) would not.

### 1.3 Disassembly, Linkage & Call-Site Verification
- **Object `.text` (`0xa00` B = `0x9f1` code + 15 B `nop`, 20 `IMAGE_REL_AMD64_REL32` relocations = 80 B):**
  - `computeAmountZscoreVsEntityHistory` (visitor): strictly scalar SSE2 across Passes 1–3 in ascending logical deque index.
  - `computeAmountZscoreFromPriors` (helper): element-wise `subpd`/`mulpd` with sequential scalar `addsd` in ascending index (`0..n-1`).
  - Zero FMA, zero VEX/AVX, zero x87 instructions. Live path uses hardware `sqrtsd`; `-fmath-errno` emits `call sqrt` only on `0.0 > var` (statically unreachable under IEEE sign rules).
- **Linkage Scan (78 `.exe`, 10 `libfeature_engine*.a`):** Full-section masked comparison (`0xa00` B, 80 relocation bytes masked) confirmed `6/6` runs, layout-consistent offsets, and `0/0` code/padding mismatches in 10 Release executables in `build-release\` (Oct 25) and 10 corresponding executables in `build\` (Oct 27) — including both `feature_engine_service.exe`, `test_replay_processor.exe`, and Release `test_python_cpp_parity.exe` — plus `entireObjectFileInside=True` in both Release `libfeature_engine.a` archives. Debug parity binaries scored `0/6`.
- **PE Symbol & Call-Site Binding (`build-release\feature_engine_service.exe`):**
  - `.text` section: VMA `0x140001000`, file offset `0x400`, size `0x38220` (`READONLY, CODE`).
  - `computeAmountZscoreFromPriors`: VMA `0x1400127c0` (`fileOffset 72640`) — 0 direct callers.
  - `computeAmountZscoreVsEntityHistory`: VMA `0x1400129a0` (`fileOffset 73120`) — sole direct caller at `0x140005d20` in `FeaturePipeline::computeFeatures(...) const`.
- **Static FPU Control Scan (`build-release\feature_engine_service.exe`, 54,650 lines):**
  - Control-state WRITE/RESTORE/INIT: `1` (`14001b280: fninit` inside CRT `_fpreset`, called at `1400011fc`, x87-only).
  - x87 SAVE with side effects (`fnstenv`/`fstenv`/`fnsave`/`fsave`): `0`.
  - Non-modifying READ/SAVE: `0`.
  - FPU-control DLL imports (`objdump -p`): `0`.

### 1.4 Static Audit Scope Boundaries
This closure covers object code and compile configuration of the audited TU only. It does **not** establish:
1. Runtime MXCSR state (rounding mode, FTZ, DAZ) at execution time (Step 4 B1).
2. Floating-point control behavior inside dynamically loaded DLLs (`librdkafka++`, `libstdc++`, UCRT) (Step 4 B1).
3. Runtime provenance of which executable produced prior Kafka topics (owner launch record).

---

## 2. Mathematical Derivation Review & Domain Lemma

### 2.1 Single-Implementation Forward-Error Bound (`B`) vs. Two-Implementation Bound (`T`)
Under standard IEEE-754 binary64 round-to-nearest-even (`fl(a ∘ b) = (a ∘ b)(1 + δ)`, `|δ| ≤ u = 2⁻⁵³`), no x87/fast-math/reassociation/reciprocal-math, `sqrt` relative error `≤ s` (`s = 2u`), identical binary64 inputs, `2 ≤ n ≤ 500`, `min ≠ max`, and exact real mean `m`, population std `σ`, conditioning `c = |m|/σ`, and exact `z = (x - m)/σ`:

- **Mean:** `|Δ| = |m̂ - m| ≤ γ_n A` with `γ_k = ku / (1 - ku)` and `A = mean(|xᵢ|) ≤ √(m² + σ²) ≤ |m| + σ`, so `|ρ| = |Δ|/σ ≤ ρ_max = γ_n(c + 1)` (conservative by `≤ √2` vs. `γ_n√(1 + c²)`).
- **Pass 2 & Variance:** `Σ(xᵢ - m - Δ)² = nσ² + nΔ²` exactly. Accounting for subtraction (`2` factors in square), squaring (`1`), sequential sum (`n - 1`), and division by `n` (`1`) on non-negative terms gives `v̂ = σ²(1 + ρ²)(1 + θ')` with `|θ'| ≤ γ_{n+3}` (valid with or without FMA contraction).
- **Quotient Identity:** With `F = (1 + δ₇)(1 + δ₈) / [(1 + δ_s) √((1 + ρ²)(1 + θ'))]`,
  $$\hat{z} - z = (z - \rho)(F - 1) - \rho$$
- **Direct Bound `|F - 1| ≤ η̃`:** Let `g = 2u + s + γ_{n+3}/2` and `η̃ = g(1 + ε₁) + ρ_max²/2` with `ε₁ = 10⁻¹³` (`2 ≤ n ≤ 500`):
  - *Upper bound:* Since `√(1 + ρ²) ≥ 1` and `1 + θ' ≥ 1 - γ_{n+3}`, `F ≤ (1 + u)² / [(1 - s)√(1 - γ_{n+3})]`. At `n = 500`, higher-order overhead is dominated by `3γ²/8 ≈ 1.2e-27` (`≈ 4.3e-14` of `g`, well below `ε₁ = 10⁻¹³`), so `F - 1 ≤ g(1 + ε₁) ≤ η̃`.
  - *Lower bound:* Using `(1 - u)² ≥ 1 - 2u`, `(1 + s)⁻¹ ≥ 1 - s`, and convexity of the tangent-line inequality `(1 + x)^{-1/2} ≥ 1 - x/2` for **all `x > -1`** (covering both `θ' < 0` and `θ' ≥ 0`, as well as `ρ² ≥ 0`), the four lower-bounding factors `1 - 2u`, `1 - s`, `1 - γ_{n+3}/2`, and `1 - ρ_max²/2` each lie in `(0, 1]` whenever `ρ_max²/2 < 1`. Applying `∏aᵢ ≥ 1 - Σ(1 - aᵢ)` gives `1 - F ≤ 2u + s + γ_{n+3}/2 + ρ_max²/2 = g + ρ_max²/2 ≤ η̃`. When `ρ_max²/2 ≥ 1`, `F > 0` gives `1 - F < 1 ≤ ρ_max²/2 < η̃`.
  - Therefore `|F - 1| ≤ η̃` directly for all `ρ_max ≥ 0` and `2 ≤ n ≤ 500`, yielding the pre-registered single-implementation bound:
    $$|\hat{z} - z| \le B(c, z, n) = \rho_{\max} + (|z| + \rho_{\max})\tilde{\eta}$$
  - For two distinct implementations both satisfying A1–A6, `|ẑ₁ - ẑ₂| ≤ T(c, z, n) = B₁ + B₂`. `B` and `T` stay strictly distinct: `T` bounds implementations whose operation order differs and never excuses a nonzero C++-vs-mirror difference.
  - No empirical data enters the bound.

### 2.2 Domain Lemma (`D_math`)
**Lemma.** Let `2 ≤ n ≤ 500`, `min ≠ max`, and let **every prior amount `xᵢ` and the current amount `x`** satisfy either `0` or `2⁻³⁹⁰ ≤ |·| ≤ 2⁵⁰⁰`. Set `g = 2⁻⁴⁴²`.
1. **Grid:** Every nonzero amount in `D_math` is a multiple of `g` (`ulp(2⁻³⁹⁰) = 2⁻⁴⁴²`). Every partial sum `Ŝ` is either `0` or a multiple of `g` with `|Ŝ| ≥ g`, and monotone RN keeps `|Ŝ| ≤ k·2⁵⁰⁰` (`k·2⁵⁰⁰` exact for `k ≤ 500`). Dividing by `n ≤ 500 < 2⁹` gives `m̂ = 0` or `|m̂| > 2⁻⁴⁵¹` (hence `m̂` is a multiple of `2⁻⁵⁰³`), with `|m̂| ≤ 2⁵⁰⁰`.
2. **Deviations:** For every prior `xᵢ` and current `x` in `D_math`, `x - m̂` is a multiple of `2⁻⁵⁰³` with `|x - m̂| ≤ 2⁵⁰¹`. Because `2⁻⁵⁰³` is representable and rounding is monotone, any nonzero difference rounds to `|fl(x - m̂)| ≥ 2⁻⁵⁰³`, so each nonzero `d̂ᵢ² ≥ 2⁻¹⁰⁰⁶` (strictly normal).
3. **Nonzero Variance & Flag Semantics:** Since `min ≠ max`, `m̂` cannot equal both extremes, so some `d̂ᵢ ≠ 0`. Thus `Q̂ ≥ 2⁻¹⁰⁰⁶`, `v̂ > 2⁻¹⁰¹⁵` (normal), and `pop_std ≥ 2⁻⁵⁰⁸ > 0` (normal). Inside `D_math`, the `!(pop_std > 0.0)` fallback is unreachable and `entity_amount_history_sufficient` is `true` iff `n ≥ 2 ∧ min ≠ max`.
4. **No Overflow or Underflow on Output:** `Q̂ < 500·2¹⁰⁰²(1 + O(nu)) < 2¹⁰¹²`, `pop_std ≤ 2⁵⁰¹(1 + tiny) < 2⁵⁰²`, and `|ẑ| < 2⁵⁰¹ / 2⁻⁵⁰⁸ = 2¹⁰⁰⁹ < 2¹⁰²⁴`. For the final numerator:
   - *Exact zero numerator (`x == m̂`):* `x - m̂` evaluates to `+0.0`, and `(+0.0) / pop_std` gives `+0.0` (exact branch, `z_exact` handled via `B_row > 0`).
   - *Nonzero numerator:* `|fl(x - m̂)| ≥ 2⁻⁵⁰³`, so `|ẑ| ≥ 2⁻⁵⁰³ / 2⁵⁰² = 2⁻¹⁰⁰⁵ ≫ 2⁻¹⁰²²` (strictly normal, no underflow).
5. **Model Validity:** Every nonzero intermediate and output is normal, so `fl(a ∘ b) = (a ∘ b)(1 + δ)` holds at every step and `B(c, z, n)` / `T(c, z, n)` hold for all `c` inside `D_math`.

---

## 3. Recorded Step 3 Findings & Carry-Forwards

### Findings
- **F1 (Superseded Flat Rule):** The prior `1e-9 / c ≤ 1e4` rule in `rev1.9_decision_register.md` A1 is inconsistent with the derivation (`2ρ_max ≈ 1.11e-9 > 1e-9` at `n = 500, c = 1e4`). Rejected; no tolerance frozen until Step 5.
- **F2 (Parity vs. Forward Error):** C++ visitor vs. Python sequential mirror is a determinism (bit-identity) claim; `T = B₁ + B₂` bounds differing operation orders only.
- **F3 (Oracle Definition):** Analysis oracle is exact rational arithmetic on binary64 inputs; `math.fsum` wording in register A1 is struck (deferred to post-Step 5 register edit).
- **F4 (Domain Lemma & Scope):** `D_math` (including current amount `x`) is established; code enforces finiteness only, with no bound claimed outside `D_math`.
- **F5 (`freq_*` Exactness — Proposed Rule for Step 5):** At `α = 1.0` on the pinned table, only the final division rounds; intended DEC-4 rule is exact equality (removing the `1e-12` loophole), to be frozen in Step 5.

### Carry-Forwards into Steps 4 & 5
1. **Validation status:** Bound is hand-proved and hand-reviewed; Step 5 performs independent falsification and freezes DEC-4.
2. **B1 (Runtime FP environment):** Sample runtime MXCSR with `librdkafka` / `libstdc++` / UCRT DLLs loaded.
3. **Code scope:** Production code enforces "finite", not `D_math`; no claim outside `D_math`.
4. **Latent contraction risk:** `-ffp-contract=fast` would emit FMA on a future FMA-capable `-march`; forward bound still holds, bit-parity (R1) would not.
5. **DEC-3:** Replay tie-break order remains unresolved (Step 4 real-data leg compares both CSV order and ascending `TransactionID` order).
6. **Post-Step 5 register edits:** Strike `fsum` wording in A1, reconcile DEC-4 summary row, drop `1e-9 / c ≤ 1e4` (F1), and record F5 / DEC-4a.
7. **Provenance:** Which binary produced prior Kafka topics remains the owner's launch record.
8. **Single vs. two-implementation bounds:** Keep `B(c, z, n)` and `T = B₁ + B₂` distinct throughout Steps 4–5.