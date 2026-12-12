# Step 2 Audit Record — `amount_zscore_vs_entity_history` (Source & Test-Harness Audit)

- **Audit Phase:** Step 2 of 5 (Numerical & Binary-Level Audit for DEC-4)
- **Repository Baseline:** `HEAD 30a5370` (zero staged/unstaged changes under `services/feature-engine-cpp/`)
- **Status:** **CLOSED** (source-level parity and call-path wiring verified; binary codegen, runtime FP state, and numerical error bounds deferred to Steps 3–5)

---

## 1. Purpose & Discrepancy Resolved

Step 2 audited the local working tree against the committed source to resolve two open questions raised during DEC-4 review:
1. Whether production serving and the Python/C++ golden parity suite exercise the visitor path (`computeAmountZscoreVsEntityHistory`) or only the vector helper (`computeAmountZscoreFromPriors`).
2. Whether the Python reference implementation uses compensated summation (`math.fsum()`) or sequential binary64 accumulation matching C++.

---

## 2. Local Source Grep & Call-Path Verification (`services/feature-engine-cpp`)

Read-only grep across `services/feature-engine-cpp` for `computeAmountZscoreFromPriors` and `computeAmountZscoreVsEntityHistory` established:

- **Implementation definitions (`src/features/behavioral/amount_zscore_vs_entity_history.cpp`):**
  - Line `8`: `computeAmountZscoreFromPriors(const std::vector<double>& prior_amounts, ...)` (vector helper API).
  - Line `54`: `computeAmountZscoreVsEntityHistory(const entity::EntityAmountHistory& history, ...)` (visitor API).
- **Production call site (`src/pipeline/feature_pipeline.cpp`):**
  - Line `83`: calls `features::behavioral::computeAmountZscoreVsEntityHistory(amounts_, key, txn.dt, ...)`. Production uses the visitor path directly.
- **Golden parity harness (`tests/parity/test_python_cpp_parity.cpp`):**
  - Zero direct calls to either z-score function; constructs `FeaturePipeline` and calls `process(...)`, confirming that the golden parity test exercises the production visitor path rather than bypassing it through the vector helper.
- **Unit & benchmark coverage:**
  - `tests/unit/behavioral/test_amount_zscore_vs_entity_history.cpp`: exercises both `computeAmountZscoreVsEntityHistory` (lines `46, 80, 90, 92, 106, 110, 114, 123–124, 135, 156, 190, 217–218, 231, 269, 281, 304, 309, 312, 388, 413`) and `computeAmountZscoreFromPriors` (lines `143, 158, 272, 284, 326–327, 386, 411`), including direct visitor-vs-helper cross-checks (`156–158`, `269–272`, `281–284`, `386–388`, `411–413`) and the out-of-domain underflow fallback test (`3.0e-200`, line `135`).
  - `benchmarks/bench_amount_zscore.cpp` (lines `104, 115`) and `benchmarks/bench_feature_components.cpp` (lines `342, 352, 376, 378, 390`) also exercise and cross-check both paths.

---

## 3. Python vs. C++ Arithmetic & Semantic Inspection

Inspection of `experiments/amount_zscore/reference/feature_reference_engine.py` alongside `src/features/behavioral/amount_zscore_vs_entity_history.cpp` and `EntityAmountHistory` established:

- **Summation order (key correction to earlier drafts):** `feature_reference_engine.py` does **not** use `math.fsum()` or Python's built-in `sum()`. Both Python and C++ execute the same sequential oldest-to-newest binary64 accumulation (`total += x`, `mean = total / count`, `d = x - mean`, `squared_dev += d * d`, `sqrt(squared_dev / count)`, `(current - mean) / pop_std`, population std `ddof = 0`).
- **Role classification:** `feature_reference_engine.py` is explicitly a C++ behavioral mirror (**M**), not an independent contract-only reference (**I**) or an exact-arithmetic oracle (**O**).
- **Window & tie semantics:** Both retain up to `K_HIST = 500` strict priors (`prior_dt < current_dt`) plus the trailing equal-`dt` tie run (`trailing_tie_count` / suffix skip on `dt >= current_dt`).
- **Fallback semantics:** Both return `amount_zscore_vs_entity_history = 0.0` and `entity_amount_history_sufficient = false` when fewer than 2 strict priors exist, when `min == max` (exact zero-variance check), or when `!(pop_std > 0.0)` (underflow guard).

---

## 4. Scope Boundaries (Handed Off to Steps 3–5)

Source inspection alone does **not** establish:
1. Compiler optimization flags, absence of FMA/x87/reassociation in the linked binaries, or symbol-level call-site binding (verified in **Step 3**, `docs/validation/amount_zscore_step3_audit.md`).
2. Mathematical error-bound validity or domain lemma (reviewed in **Step 3**, falsification in **Step 4/5**).
3. Runtime MXCSR state, `std::sqrt` vs. `math.sqrt` equivalence, Java/JSON/C++/Python float parsing parity, or tie-order provenance under DEC-3 (deferred to **Step 4**).

