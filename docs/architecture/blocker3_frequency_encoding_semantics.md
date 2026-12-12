# Blocker #3 Resolution — Frequency-Encoding Value Semantics

**Status:** DRAFT recommendation, pending approval. Not yet implemented.
Resolves both axes (Form, State) of the frequency-encoding blocker only.

---

## 1. State: Frozen Table vs. Online Count

### 1.1 Working through the specific questions asked

**How would Python reconstruct C++'s online state for batch evaluation?**
Badly, is the honest answer. If C++ increments counts as a streaming
process, faithful offline reconstruction isn't a batch `groupby` — it's a
transaction-by-transaction sequential replay: sort by `transaction_dt`,
iterate, maintain a running dict per field, and read off the count *before*
incrementing for the current row's value. That's structurally the same kind
of stateful, ordered algorithm the entity-history behavioral features
already require — except now it's needed for six additional fields, doubling
the surface area where a Python/C++ implementation can diverge on ordering,
tie-breaking, or off-by-one boundary handling ("< T" vs "≤ T"), each of which
is exactly the class of bug the point-in-time-correctness principle exists
to prevent.

**Does online state create a meaningful training-serving semantic
difference?** Yes, and it's not cosmetic. Online counting requires the live
system's counters to be pre-loaded ("warmed up") with TRAIN's accumulated
state before scoring its first real transaction — if C++ starts counting
from zero at process startup instead, every early live transaction sees
artificially low frequency values relative to what the model was trained
against, which is a training-serving skew bug hiding behind a design choice
that looks correct at a glance. A frozen table has no such warm-up
dependency: it's complete and correct from the first request, by
construction.

**If frozen, how is staleness handled?** It isn't corrected — and for this
project, that's not a defect to work around, it's the honest behavior you
want. As the live population's true category frequencies drift away from
what TRAIN saw, the frozen table increasingly describes "how common this
value was, as of TRAIN" rather than "how common it is now." That is exactly
the kind of quiet, unmonitored staleness a real production frequency-encoded
feature would exhibit between retrains — this project doesn't need to
invent an artificial staleness scenario; using a frozen table *is* the
realistic one.

**Is a frozen table compatible with retraining/version boundaries?**
Cleanly — a table is fit once per (TRAIN population, feature-contract
version) pair and versioned as its own artifact. When a challenger is
trained, its frequency table is refit and gets its own version identifier,
paired 1:1 with that model version. This maps directly onto the project's
reproducibility requirements (methodology item 11) without inventing new
machinery.

**New categories after TRAIN fitting?** Both approaches need an explicit
unseen-category rule (§2 below) — online counting doesn't avoid this, it
just relocates the "first observation" case from "absent from the table" to
"counter starts at zero," which isn't actually simpler, just differently
shaped.

**Leakage / temporal-evaluation concerns?** Frozen: structurally
leakage-free, by construction, once — not something re-verified per
transaction. Online: not inherently leaky if implemented correctly, but
every additional line of custom sequential-replay logic, in two languages,
is additional surface area for a point-in-time bug, not a reduction in it.

### 1.2 A cost the prompt didn't ask about directly, but matters here

Online counting is also a second, ungated adaptation channel running
alongside the project's actual retraining process. The whole methodology is
built around the idea that adaptation happens through an evidence-gated
retraining decision (methodology item 8) — not silently, continuously,
underneath a nominally-frozen model. If frequency encodings kept updating
online between retrains, a performance change during the drift demo would be
ambiguous: is it P(Y|X) shift (the thing you want to demonstrate), or is it
because the frequency-encoded feature itself silently changed meaning
underneath an unchanged model? That's a confound the project's central demo
should want to avoid, not accept for free.

### 1.3 Decision: **Frozen table.** Status: **Locked.**

No further empirical validation is needed to lock the mechanism — this is a
structural design choice, not something dataset inspection would overturn.

**Main downside:** the feature becomes measurably "wrong," in the literal
sense of no longer describing the current population, as time moves away
from TRAIN. This is deliberate here and must be documented as a chosen
limitation, not something a future reader should mistake for an oversight.

**Why online was rejected:** it roughly doubles the parity-testing and
point-in-time-correctness surface area for a benefit that doesn't serve this
project's specific goals, and it introduces an adaptation channel that
actively undermines the "adaptation only through the gated retraining
process" story that's central to what this project is trying to
demonstrate.

---

## 2. Form: Raw Count vs. Normalized Rate vs. Smoothed Rate

### 2.1 Definitions, precisely

- **Raw count:** `count(v)` — non-negative integer, unbounded (up to `|TRAIN|`).
- **Normalized rate:** `count(v) / N`, where `N = |TRAIN|` — float in `[0, 1]`.
- **Smoothed rate (additive/Laplace):** `(count(v) + α) / (N + α·K)`, where `K` is the number of distinct category levels in TRAIN for that field and `α` is a fixed smoothing constant. Float in `(0, 1)`.

Smoothing here means additive smoothing over the *category population*, not
target/label-informed smoothing. Folding the fraud label into this
encoding (target encoding) would turn a pure P(X) feature into something
closer to a P(Y|X) signal — a materially different, leakier feature that the
contract already declined to adopt for Draft 1 (§C, target encoding
rejected). Smoothing here must not become a backdoor into that.

### 2.2 Working through the specific questions asked

- **Numerical stability across windows:** raw count's scale is an artifact
  of `|TRAIN|`, not a meaningful quantity — a challenger retrained on a
  differently-sized TRAIN window produces counts on an entirely different
  scale, making raw counts non-comparable across model versions. Rate and
  smoothed rate are scale-invariant and directly comparable across retrains.
- **Dependence on total transaction volume:** raw count scales linearly
  with `|TRAIN|` by construction — this is the same problem as above, stated
  directly. Both rate forms remove it.
- **Rare categories:** a category seen twice in TRAIN has a raw
  rate of `2/N` — statistically that's a near-meaningless estimate, no more
  reliable than noise at that sample size. Smoothing shrinks small-sample
  estimates toward the population's implied prior, which is the standard,
  principled fix for exactly this instability — not cosmetic, genuinely
  reduces variance for the high-cardinality fields this project cares about
  (`addr1` in particular is likely to have a long tail of rare values).
- **Unseen categories:** a value absent from the table is unambiguous under
  any of the three forms — every category *in* the table has `count(v) ≥ 1`
  by construction, so `0` (raw/rate) or the smoothed floor `α/(N+α·K)`
  (smoothed) can only ever mean "never observed in TRAIN," never "observed
  but happened to round to zero." Smoothing has one genuine edge here: the
  unseen floor is strictly less than any TRAIN-observed category's value
  (since `count(v) ≥ 1 > 0`), so a rare-but-real category and a genuinely
  unseen one remain distinguishable without needing a separate flag — under
  plain rate, a category with `count(v)=0`-equivalent unseen value and one
  with a legitimately tiny rate could in principle sit close together with
  no structural guarantee of separation.
- **Usefulness as a model feature:** rate forms are directly comparable
  across fields with very different cardinalities (e.g. `addr1` likely has
  far more distinct values than `card5`) — raw counts across such fields
  live on incomparable scales. Smoothing additionally improves reliability
  for the sparse end of the distribution, which is where frequency encoding
  is weakest as a raw or plain-rate signal.
- **Reproducibility:** identical across all three, given a fixed TRAIN
  population and a documented formula. Smoothing adds exactly one
  hyperparameter (`α`) to record and version — a small, well-supported
  addition given the project already requires recording hyperparameters for
  every experiment (methodology item 11).
- **Python/C++ parity:** raw count needs no floating-point tolerance at all
  (integer equality). Rate and smoothed rate both need a documented
  floating-point tolerance for the single division involved — ordinary,
  well-understood, not a new risk class. Smoothed rate's only added parity
  requirement is that `N`, `K`, and `α` are read from the same versioned
  fitted-table artifact by both implementations, never independently
  recomputed — which is already required for `count(v)` under any form, so
  this isn't new complexity, just two more numbers living in the same place.
- **Interaction with temporal drift / misleading signals:** none of the
  three forms materially changes the *shape* of whatever drift signal this
  feature would show over time — raw count, rate, and smoothed rate are all
  monotonic transforms of the same underlying TRAIN-fit frequency
  information (rate is a linear rescale of count; smoothing is a mild,
  deterministic shrinkage that preserves rank order except among the
  smallest counts). This dimension does not favor any form over another,
  and per the task's own instruction, it isn't being used to justify the
  choice below — the choice is made entirely on the numerical/robustness/
  parity grounds above.

### 2.3 Decision: **Smoothed rate.** Formula locked; `α` value Draft.

`freq(v) = (count(v) + α) / (N + α·K)`, default `α = 1` for initial
implementation.

**Status:** the functional form is **Locked** — it doesn't depend on
anything not already known. The specific value of `α` is **Draft**, pending
empirical selection during dataset exploration, consistent with how the
project already treats other numeric thresholds (e.g., the retraining
fraud-count minimum, methodology item 8) — asserted defaults get used, not
asserted as permanent universal constants. `α = 1` is a standard,
defensible starting point, not a claimed-optimal value.

**Main downside:** one extra hyperparameter to justify and version, and a
small, deliberate distortion of the raw empirical frequency for rare
categories — this must be documented clearly enough that nobody later
mistakes `freq_card5` for "the exact empirical TRAIN frequency" when writing
up results.

**Why raw count was rejected:** its scale is an artifact of `|TRAIN|` size,
not real information, and it isn't comparable across model versions with
differently-sized TRAIN windows — a genuine defensibility problem given this
project's champion/challenger comparison methodology.

**Why plain (unsmoothed) rate was rejected:** it isn't flawed, but it's
dominated by smoothed rate at essentially no extra cost — one parameter buys
real variance reduction for exactly the high-cardinality, long-tail fields
this project is encoding. The task's own instruction not to pick a policy
merely because it's easier to implement weighs against choosing the simpler
option here without a stronger reason than convenience, and there isn't one.

---

## 3. Interaction With the Already-Locked Missingness Rule (Blocker #1)

The per-field placeholder token (feature contract §D, "Entity-key
null-component handling") is treated as an ordinary category value for
frequency-encoding purposes: it is included in the field's TRAIN vocabulary,
receives its own `count(placeholder)`, contributes to `N` and `K` like any
real value, and gets its own smoothed-rate frequency value. No special
casing is needed at this layer — a transaction with a missing `card5`
simply asks "how common is a missing `card5` in TRAIN," which the same
formula already answers deterministically.

---

## 4. Exact Deterministic Rule (for the contract)

> **Historical rule — superseded in part:** This section records the original
> full-TRAIN fitted-table semantics. The TRAIN-row feature-generation rule was
> subsequently superseded by the point-in-time expanding-count requirement
> locked in `feature_contract.md` §C (Revision 1.5). The frozen full-TRAIN
> table remains the serving reference for VALIDATION, FINAL HOLDOUT, and live
> inference. See the Revision 1.5 correction addendum below.

- **Fitting population / cutoff:** TRAIN (`W0+W1`) only. VALIDATION (`W2`)
  and FINAL HOLDOUT (`W3`) never contribute to fitting.
- **Current-transaction exclusion:** structural, not per-row — the table is
  fit once on the static TRAIN population before any transaction is scored,
  so no transaction (in TRAIN or otherwise) ever contributes to its own
  encoded value.
- **Formula:** `freq(v) = (count(v) + α) / (N + α·K)`, where `N = |TRAIN|`
  for that field, `K` = distinct TRAIN category levels for that field
  (placeholder token counted as one level), `count(v)` = TRAIN occurrences
  of value `v` (or the placeholder token, for the missing case), `α` =
  documented smoothing constant, default `1`, Draft pending empirical
  tuning.
- **Unknown-category behavior:** a value absent from the fitted table
  receives `α / (N + α·K)` — the same formula's zero-count case, not a
  separate ad hoc constant.
- **Missing-value behavior:** the Blocker #1 placeholder token is a normal
  vocabulary entry under this rule (§3 above) — no separate rule needed.
- **State:** frozen. Fit once per `(TRAIN population, feature-contract
  version)` pair; not updated online; not refit on VALIDATION/HOLDOUT.
- **Retraining/versioning:** the fitted table carries its own
  `frequency_table_version`, distinct from `feature_contract_version` (which
  versions the rule/formula) and from the model version. Any change to the
  TRAIN population used for a model version requires refitting and
  re-versioning the table; a model version and its paired table version must
  always be used together. Whether a future retraining event reuses the
  original fixed TRAIN window or extends it with newly labeled data is a
  separate, not-yet-decided retraining-policy question (V2 scope), not
  resolved by this rule.
- **Python/C++ parity:** both implementations read `N`, `K`, `α`, and every
  `count(v)` from the identical versioned fitted-table artifact — neither
  side recomputes any of these independently from raw data at inference
  time. The only computation performed by either side is the division
  above; parity is verified via a documented floating-point tolerance
  (exact magnitude to be fixed when the parity test is written), consistent
  with the contract's existing allowance for justified tolerance over exact
  bitwise equality.

---

## Addendum (Revision 1.5 correction) — Status of the Model-Usefulness Number

A later correctness review found that the frozen full-TRAIN table, while
correct for serving (VALIDATION/HOLDOUT/live), is **not** point-in-time
correct when also used to source TRAIN's own model-fitting features —
early-TRAIN rows would see later-TRAIN occurrences. Feature contract §C
(revision 1.5) now locks TRAIN-row features as a point-in-time expanding
count instead, separate from the frozen serving table.

**Was the existing model-usefulness experiment's feature generation
non-PIT?** Yes, on the TRAIN side. `freq_encoding_suitability_check.py`
built TRAIN features by applying the single full-TRAIN-fit lookup to every
TRAIN row (`train_vals.map(freq_lookup)`), including rows whose own
`count(v)` the fit itself incorporated. VALIDATION features were **not**
affected — VALIDATION was always scored against a table fit entirely prior
to it, which is correct regardless of this issue.

**Can `PR-AUC=0.0958` / naive baseline `0.0384` / lift `≈2.49x` still be
treated as valid project evidence?** Partially, and only for what it
actually tested. The number reflects a model *fit* on leaky TRAIN features
and *evaluated* on clean VALIDATION features — the evaluation side is
sound, but the fit side isn't, so the figure may be optimistic by an
unknown, unmeasured amount. It remains usable as **directional**
evidence that the six frequency features carry real signal (the mechanism
of the leak — mild look-ahead within a population-frequency estimate, no
label involved — makes a large inflation unlikely, but "unlikely" is not
"measured"). It should **not** be cited as a clean, final confirming number
in any write-up, README, or evaluation table without the caveat above.

**What must be rerun before this number is usable as clean evidence:**
regenerate TRAIN-side frequency features using the point-in-time expanding
count now locked in §C, refit the same untuned logistic regression, and
recompute PR-AUC on the same (unchanged, already-correct) VALIDATION split.
Not performed in this revision — no new experimentation was run per this
turn's scope.