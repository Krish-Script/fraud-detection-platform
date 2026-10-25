# Feature Contract — Draft 1

**Status:** DRAFT — not an implementation specification. Sections marked DRAFT are subject to change upon further dataset feasibility validation. Section A is locked. Section C's design is substantially locked against real IEEE-CIS TRAIN/VALIDATION data — all six fields retained, form and serving-state locked; TRAIN-row feature construction corrected to point-in-time expanding counts, distinct from the frozen serving table (revision 1.5); `α`'s specific value remains DRAFT, pending model-level (not just distributional) validation. Section D is locked: the composite entity key (`card1+card2+card3+card5+addr1`), including its null-component handling, is resolved as feasible, and all six behavioral features (`amount_zscore_vs_entity_history`, `entity_amount_history_sufficient`, `txn_count_1h`, `txn_count_24h`, `entity_has_prior_txn`, `time_since_entity_last_txn_seconds`) are locked in definition and window, along with the capped-history guardrail mechanism; `K_HIST`'s specific value (default 500) remains DRAFT, pending empirical tuning. Section B.3's production-input derivation sub-rule remains locked as before. The four entity-key null-placeholder literal values (for `card2`, `card3`, `card5`, `addr1`) are now also LOCKED as of Revision 1.7, fixed via a Stage 2 domain-profiling experiment against the real TRAIN/VALIDATION population — see §D. Device/identity novelty (§D.4, referenced from §B.3) is untouched by this resolution and remains fully unresolved. Revision 1.8 additionally locks the `addr2` missing-value placeholder for frequency encoding as `-5`; this is separate from the composite entity key.

**Depends on:** `experiments/stage1_dataset_viability/decision_record.md` (Option B locked)

**Purpose:** Bridge document between the Stage 1 dataset viability decision and the Stage 2 pipeline implementation. Establishes temporal split boundaries, candidate synthetic-shift carriers, a draft high-cardinality encoding strategy, and draft engineered-feature definitions, with explicit call-outs of what remains unresolved.

---

## A. Temporal Splits — LOCKED

Primary evaluation is **temporal**, not random. No random train/test splitting is used anywhere in this project for the primary evaluation.

| Split | Windows | `TransactionDT` range (seconds) | Elapsed days | Row count |
|---|---|---|---|---|
| TRAIN | W0 + W1 | 86,400 – 7,306,520 | 1.0 – 84.6 | 295,270 |
| VALIDATION | W2 | 7,306,535 – 11,246,605 | 84.6 – 130.2 | 147,635 |
| FINAL HOLDOUT | W3 | 11,246,665 – 15,811,131 | 130.2 – 183.0 | 147,635 |

Rules:

- W3 (FINAL HOLDOUT) is **untouched** during development, feature iteration, model selection, threshold tuning, and retraining-eligibility experiments. It is evaluated exactly once, at the end of development, for the final reported result.
- VALIDATION (W2) may be reused repeatedly during development. Repeated use is a documented, accepted source of possible optimistic bias per the project's locked methodology — not something this contract attempts to correct.
- All point-in-time features (see Section D) must respect transaction-time ordering: for a transaction at time T, only information with a timestamp strictly less than T may contribute to that transaction's feature vector, in both offline (training/validation/holdout) and live (Kafka streaming) computation.
- Any synthetic drift injected per Section B is applied consistently with this split structure and must be clearly labeled as injected wherever it appears in documentation, code, or results — never presented as naturally observed.

---

## B. Synthetic Shift Carrier Features — DRAFT / TO BE VALIDATED

The candidates below are **evidence-backed starting points from the Stage 1 decision record, not approved carriers.** Each requires further validation before being written into the synthetic-injection procedure. None of them may be assumed suitable without the checks listed.

The synthetic regime's purpose is to demonstrate a **meaningful change in the relationship between transaction characteristics and fraud** — P(Y|X) — while keeping the overall fraud rate, P(Y), approximately controlled. It must not merely reshuffle category frequencies; a carrier that only changes population composition without changing conditional fraud behavior does not satisfy the demo's purpose.

### B.1 `ProductCD`

- **Stage 1 evidence:** Genuine (non-artifact) P(X) drift (PSI 0.38–0.47, JS 0.064–0.077), independently corroborated by P(Y|X) lift instability in categories H, R, S (lift swings of roughly 1.75x–4.7x across windows, not explained by the population trend).
- **Possible role:** A low-cardinality (5-category), fully-observed field is easy to reason about and easy to condition a synthetic rule on (e.g., "after the injected changepoint, category H's conditional fraud rate shifts").
- **Must be validated before use:**
  - Confirm categories H, R, S have sufficient volume in both TRAIN and VALIDATION windows to support a believable before/after contrast without collapsing sample sizes.
  - Confirm that a `ProductCD`-conditioned rule can be combined with other fields (see B.3) without recreating a pattern indistinguishable from the *natural* drift already observed — the synthetic scenario needs to be a clearly distinguishable, documented departure, not an amplification of what's already there.
- **P(Y)-controllability:** Favorable. Because `ProductCD` is low-cardinality and fully observed, a rule can be scoped to a specific category so its effect on the *overall* fraud rate is boundable and calibratable, unlike a rule spanning a large or sparsely-populated segment.

### B.2 `card_type` (`card6`)

- **Stage 1 evidence:** `credit` shows a persistent lift swing (1.4x → 2.25x → 1.93x) not explained by the population trend. `missing` was investigated and **invalidated** (W0 n=7, W1 n=2) — it is not usable as evidence or as a carrier.
- **Possible role:** Binary-ish structural split (credit / debit / missing); could combine with `ProductCD` for a two-factor synthetic rule.
- **Must be validated before use:**
  - Confirm `credit` vs `debit` volumes are stable and large enough in every split to avoid recreating the small-N problem seen in the `missing` category.
  - Because `card_type=missing` was already shown to be an unreliable evidence source, it must not be used as a synthetic carrier either, for the same reason.
- **P(Y)-controllability:** Moderate. `credit`/`debit` are large, roughly balanced populations, so a conditional rule here has predictable, boundable impact on overall P(Y) — but exact bounding needs a volume check first.

### B.3 Identity / device-related fields

- **Stage 1 evidence:** `has_identity_info=True` (a transaction has a matching row in `train_identity.csv`) is upgraded to well-powered supporting evidence — large, stable samples in every window (W0=60,931; W1=27,217; W2=26,904; W3=29,181) and the largest, most persistent lift swing observed (1.36x → 3.08x → 2.91x → 2.69x).
- **Explicit caveat:** `has_identity_info=True` is **not** equivalent to a "new device" feature. It only indicates that *some* identity/device data was captured for the transaction — it carries no notion of novelty, recency, or change relative to a given entity's history. Treating it as a device-novelty signal would misrepresent what was actually measured in Stage 1.
- **Must be validated before use as a "new device" carrier:**
  - `train_identity.csv` must be inspected directly — specifically `DeviceType`, `DeviceInfo`, and the `id_01`–`id_38` fields — to determine whether any field or combination of fields could support a **defensible, point-in-time novelty definition** (e.g., "this device/id-fingerprint has not been seen before, as of transaction time T, for this entity").
  - This inspection has not yet been performed. Until it has, no device-novelty feature exists — only the coarser `has_identity_info` presence flag, which remains usable as a synthetic carrier in its own right (see below), separately from any device-novelty claim.
  - A device-novelty definition additionally requires an entity key to define "seen before, for this entity." Section D's entity-key feasibility is now resolved (`card1+card2+card3+card5+addr1`, locked), so this is no longer a blocking dependency for device-novelty — but a device-novelty feature still separately requires the `train_identity.csv` inspection above, which has not yet been performed. Until that inspection is done, `has_identity_info` presence (not novelty) should be used as the carrier instead.
- **P(Y)-controllability:** Favorable for `has_identity_info` as a presence flag (large, stable population, well-powered in every split). Not yet assessable for a true novelty feature, pending the investigation above.

**Production-input derivation — LOCKED.**

`has_identity_info` (offline, dataset-artifact definition above) is distinct
from two live-pipeline concepts, which must not be conflated with it or with
each other:

- `identity_metadata_present` — a boolean carried on the Kafka
  `transaction.events` payload, sourced from whatever assembles the event
  (in this project, the transaction replay simulator; in a hypothetical real
  deployment, an actual identity/device capture payload, which this project
  does not build). For every historical transaction, this value is derived
  by the same `TransactionID` → `train_identity.csv` lookup used to define
  `has_identity_info` — the replay simulator faithfully replays that
  historical fact rather than computing anything new.
- `identity_info_present` — the corresponding field on `feature.vector`,
  produced by the C++ engine as a direct, uncomputed pass-through of
  `identity_metadata_present`.

Both are required, non-nullable booleans — this signal has no missingness of
its own (presence-or-absence of a matching identity row is a fully known
historical fact for every transaction), and it needs no point-in-time
windowing, since it is an intrinsic property of the transaction event's own
submission rather than an aggregate over history.

**Explicit assumption, not a verified fact:** treating `train_identity.csv`
match/no-match as equivalent to "device/identity telemetry was captured for
this transaction" assumes the original Vesta data collection's two-file
split reflects a real capture-success/failure distinction, not merely an
artifact of how the dataset was packaged for public release. This has not
been independently verified against primary documentation. The feature is
retained in the live pipeline on this assumption plus its independent Stage
1 statistical backing — not on a verified production-realism claim.

This resolution does not touch device/identity novelty (§D.4), which remains
fully unresolved and must not be conflated with presence.

### B.4 Explicitly excluded from consideration

`card5` and `amount_bucket` (with the exception of the `very_high` tier) are **not** proposed as synthetic carriers. `card5`'s Stage 1 signal was classified as a metric artifact; the general `amount_bucket` tiers were classified as wave-riding, not independent P(Y|X) evidence. `amount_bucket=very_high` did show independent, trend-opposing lift movement and remains a candidate for combination with B.1–B.3 rather than as a standalone carrier, given its relatively small population share.

---

## C. High-Cardinality Categorical Encoding — Design Substantially LOCKED; α remains DRAFT

**Scope, all six fields retained — LOCKED:** `card1`, `card2`, `card3`, `card5`, `addr1`, `addr2`. Validated against real IEEE-CIS TRAIN (W0+W1, 295,270 rows) / VALIDATION (W2, 147,635 rows) data. No field was removed: `card3` and `addr2` show extreme dominant-category concentration (88.3% and 87.9% of TRAIN rows respectively share one value, producing a fully collapsed interquartile range at every tested α) and are flagged as carrying materially less discriminative information for the majority-category population than the other four fields — but this is a documented characteristic, not a disqualification. No field-level ablation exists to show either field fails to contribute to the model, and removing them on distributional shape alone, absent that evidence, would not be a defensible decision. `card5` shows comparable concentration (50.9%) but retains a non-collapsed IQR and is not subject to the same caveat. `card1`, `card2`, `addr1` show low concentration (2.4%–11.1%) and no caveat.

`card4` is explicitly **excluded from this group**. Stage 1 classified `card4` as a genuine low-cardinality categorical (small fixed set of card networks), not an ID-like field — it does not have the sparsity or cardinality problem this section addresses, and encoding it the same way as `card1`/`card5` would be a mismatch between feature type and treatment. `card4` is handled as an ordinary categorical feature (e.g., direct categorical encoding), not covered further here.

This is explicitly **not** the same binning used in the Stage 1 diagnostic (top-K + "other," fit once on the reference window, used only to compute PSI/JS for a viability check). That binning was a diagnostic convenience for drift measurement and is not carried into production feature representation.

Target encoding is **not** adopted. It is not ruled out permanently, but it introduces a materially harder leakage-safety problem (it uses the label, not just the category), and no case for it has been made that the smoothed-rate approach below doesn't already address — smoothing here is over the category population only and must not be conflated with, or drift toward, label-informed encoding.

**Definition — LOCKED except where marked DRAFT:**

- **Formula — LOCKED:** for a given field and value `v`, `freq(v) = (count(v) + α) / (N + α·K)`.
  - `count(v)` — the number of TRAIN transactions where this field equals `v` (or equals the per-field missing-value placeholder token, for the missing case).
  - `N` — the total number of TRAIN transactions for this field, i.e. `|TRAIN| = |W0+W1| = 295,270` for the fitted table this contract's validation used; recomputed per refit against whatever TRAIN population a given model version is trained on.
  - `K` — the number of distinct category levels observed in TRAIN for this field, including the per-field missing-value placeholder token as one level.
  - `α` — additive-smoothing constant. **DRAFT — see below.**
- **α — DRAFT, explicitly not locked:** current working/default value is `α = 1`. This is a working default, not an empirically proven optimum. Dataset validation (TRAIN/VALIDATION, real data) showed α has negligible effect on five of six fields' distributions across the tested range `{0, 0.5, 1, 5, 10}`, and a real but bounded shrinkage effect on `card1` specifically (~25% reduction in `train_freq_std` from α=0 to α=10) — but no evidence was generated comparing model-level (predictive) performance across different α values; the only α-comparison evidence available is distributional (spread/IQR), which is an insufficient basis to lock a specific value. `α=1` remains subject to later model-level validation (an α-swept comparison of predictive performance, not yet performed) before any promotion to Locked. Do not treat `α=1` as final on the strength of this revision.
- **Training-time fitting — LOCKED:** the table is fit on TRAIN (W0+W1) only. It is not refit on VALIDATION or FINAL HOLDOUT data, and it is not fit on the full dataset — fitting on the full dataset would leak future category-frequency information backward into early transactions and forward information into later ones, violating point-in-time correctness.
- **Point-in-time requirement — LOCKED, corrected this revision:** this applies differently to SERVING rows (VALIDATION, FINAL HOLDOUT, live) versus TRAIN's own rows, and the two must not be conflated.
  - **Serving (VALIDATION/HOLDOUT/live):** the fitted table is computed once, entirely from the static TRAIN population, before any of these transactions is scored. Since TRAIN precedes all of them in the temporal split, this is correct as originally stated — no change here.
  - **TRAIN rows, for model-fitting purposes:** applying the full-TRAIN-fit table to TRAIN's own rows is **not** point-in-time correct — an early-TRAIN transaction's `count(v)` would be influenced by later-TRAIN transactions, violating the project's strict rule that only strictly-prior information may contribute to a transaction's features, which explicitly applies to offline training construction and explicitly states that temporal row splitting alone does not prevent leakage. Corrected rule: **TRAIN-row features used to fit or locally evaluate a model are computed via a point-in-time expanding count** — TRAIN rows processed in `TransactionDT` order, each row's `count(v)`/`N`/`K` reflecting only strictly-prior TRAIN rows, never itself or any later TRAIN row.
  - This expanding-count procedure is a one-time, offline, **Python-only** step confined to constructing the training pipeline's feature matrix. It produces no versioned serving artifact, is never consumed by the C++ engine, and is never serialized into `feature.vector`. It does not alter, replace, or reopen the frozen-table serving mechanism above, which remains exactly as locked.
  - Known limitation, documented not solved here: the earliest TRAIN rows have little or no prior history, producing high-variance/edge-case (small or zero `N`/`K`) expanding-count estimates — an expected cold-start characteristic of this construction, not a defect requiring a fix in this revision.
- **Current-transaction exclusion — LOCKED:** for serving rows, structurally guaranteed as before — a scored transaction is never the transaction contributing to its own encoded value, since the frozen table is fit prior to and independent of any scoring event. For TRAIN rows, guaranteed by the expanding count above — a row's own occurrence is never counted into its own `count(v)`.
- **State — frozen, LOCKED:** the fitted table is a static artifact, fit once per `(TRAIN population, feature-contract version)` pair, and used unchanged for scoring until explicitly refit. Online running counts were evaluated and rejected: they require Python to reconstruct C++'s streaming state via a custom, ordered, transaction-by-transaction replay (materially larger parity-testing and point-in-time-correctness surface area than a shared static table), they introduce a live-system warm-up dependency that a frozen table doesn't have, and they create a second, ungated adaptation channel operating outside this project's evidence-gated retraining process. Frozen-table staleness between retrains is treated as realistic production behavior to be demonstrated, not a defect to engineer around.
- **Unseen-category behavior — LOCKED:** a value absent from the fitted table receives `α / (N + α·K)` — the same formula's zero-count case, not a separate ad hoc constant. Because every vocabulary entry has `count(v) ≥ 1` by construction, this floor is always strictly less than any TRAIN-observed category's value, keeping "genuinely unseen" and "rare but observed" distinguishable without a separate flag. Validated on real data: VALIDATION-row unseen rates ranged from 0.01% (`card2`, `card3`, `card5`, `addr2`) to 1.61% (`card1`, the field with by far the largest vocabulary, `K=11,096`) — low across all six fields, none approaching a magnitude that would threaten the table's generalization.
- **Interaction with the null-placeholder rule — LOCKED:** the per-field placeholder token (§D, "Entity-key null-component handling") is an ordinary vocabulary entry under this rule — it is counted into `N`/`K`, receives its own `count()`, and its own smoothed-rate value, with no special-casing needed at this layer.
- **`addr2` missing-value handling — LOCKED (Revision 1.8):** For frequency encoding, a missing `addr2` value is mapped to the dedicated placeholder token `-5` before vocabulary counts and frequency values are computed. This token is an ordinary vocabulary entry: it contributes to `N` and `K`, has its own `count(v)`, and receives its own smoothed frequency value. This placeholder is specific to frequency encoding and does not add `addr2` to the composite entity key (§D).
- **Reproducibility / retraining / versioning — LOCKED:** the fitted table carries its own `frequency_table_version`, distinct from `feature_contract_version` (which versions the rule/formula, above) and from the model version. Any change to the TRAIN population used for a given model version requires refitting and re-versioning the table; a model version and its paired table version must always be used together — mixing them is a correctness violation. Whether a future retraining event reuses the original fixed TRAIN window or extends it with newly labeled data is a separate, not-yet-decided retraining-policy question (V2 scope), not resolved by this rule.
- **Python/C++ parity, shared-artifact requirement — LOCKED:** both implementations read `N`, `K`, `α`, and every `count(v)` from the identical versioned fitted-table artifact — neither side recomputes these independently from raw data at inference time. The only computation performed by either implementation is the division above; parity is verified via a documented floating-point tolerance (magnitude to be fixed when the parity test is written), per the project's existing allowance for justified tolerance over exact bitwise equality.

**Model-usefulness validation (supporting evidence, not a parity/correctness rule) — CAVEATED this revision:** a single untuned logistic regression using only these six frequency features (α=1) scored `PR-AUC=0.0958` on VALIDATION against a naive positive-rate baseline of `0.0384` (lift ≈2.49x). This establishes the combined feature set carries real, non-random signal — it does not establish that this is the optimal representation, that any individual field (including `card3`/`addr2`) contributes positively on its own, or that the result is statistically stable (single run, no resampling). **Additionally:** this number's TRAIN-side features were generated via the full-TRAIN-frozen-table method (pre-correction), not the point-in-time expanding count now locked above. The VALIDATION-side scoring is unaffected (VALIDATION was always scored against the correctly-prior-only frozen table) and the PR-AUC figure remains directionally informative, but it should not be cited as clean confirming evidence until recomputed with point-in-time-correct TRAIN features — see `blocker3_frequency_encoding_semantics.md` for the exact status of this number and what must be rerun before it's used as project evidence.

---

## D. Engineered Behavioral Features — LOCKED (entity-key FEASIBLE)

All three groups below use the composite entity key (`card1+card2+card3+card5+addr1`, feature contract §D "Entity-key null-component handling," unchanged) and its already-locked null-placeholder rule. None are frozen-table features — each is computed fresh per transaction from true prior history, since a per-entity temporal fact has no static-artifact equivalent. TRAIN, VALIDATION, HOLDOUT, and live scoring all use the identical rule below; there is no separate TRAIN-only construction method for these three groups (unlike §C's frequency encoding — different feature class, not a reopening of that distinction).

**Entity-key null-component handling — LOCKED.**

When constructing the composite pseudo-entity key (`card1 + card2 + card3 + card5 + addr1`) for a transaction:

- If a component field is null, substitute a fixed, field-specific placeholder token in that field's position. Component order and position are otherwise unchanged.
- **Concrete placeholder values — LOCKED, Revision 1.7:** `card2` → `-1`, `card3` → `-2`, `card5` → `-3`, `addr1` → `-4`. These are literal integer constants, fixed once and versioned alongside this contract (see Changelog, Revision 1.7). The same literal constants must be used by the Python reference implementation and the C++ serving implementation; parity must be verified when both implementations are present. They are not to be inferred or re-derived independently by any implementation.
- Placeholder tokens are distinct per field, so that two transactions differing only in *which* component is missing are never merged into the same entity solely on that basis.
- No transaction is dropped from entity-key construction or entity-grouped feature computation on account of a missing key component. Every transaction receives a composite key under this rule.
- Every transaction additionally carries a boolean attribute, `entity_key_has_missing_component`, true if any of the five key components was null at construction time. This attribute must be available wherever entity-grouped feature values are evaluated, including for cohort-based analysis.
- `entity_key_has_missing_component` provides a ready-made stratification variable for cohort-based analysis — e.g., examining collision or fragmentation behavior separately for the `= true` vs. `= false` populations — consistent with this project's existing cohort-based analysis conventions. This is a general-purpose analytical use of the flag; it is not evidence that entity-key feasibility is unresolved. The composite entity key's overall feasibility is already resolved (LOCKED, entity-key FEASIBLE — see this section's heading, above).
- This rule resolves missingness representation only, as a decision distinct from the composite entity key's already-resolved overall feasibility. It does not itself make any claim about collision or fragmentation behavior specific to degraded (missing-component) keys — the `entity_key_has_missing_component` flag exists so that such behavior remains observable and stratifiable if ever investigated, not because feasibility itself is an open question.

**Evidence for the concrete values — Stage 2 domain profiling, not a universal-domain claim:** a profiling script was run against the real IEEE-CIS transaction data using this contract's own locked TRAIN/VALIDATION `TransactionDT` boundaries (§A). TRAIN and VALIDATION row counts and `TransactionDT` ranges matched this contract's §A table exactly. Observed non-null ranges: `card2` 100–600 (TRAIN), 100–600 (VALIDATION); `card3` 100–231 (TRAIN), 100–229 (VALIDATION); `card5` 100–237 (TRAIN), 100–237 (VALIDATION); `addr1` 100–540 (TRAIN), 104–536 (VALIDATION). Zero negative non-null values and zero zero-values were observed for any of the four fields in either split. This confirms the four chosen placeholder values (`-1`, `-2`, `-3`, `-4`) do not collide with any value observed in this project's TRAIN or VALIDATION population. It is scoped evidence, not a theoretical or universal claim about the IEEE-CIS field domains generally, and it says nothing about FINAL HOLDOUT (untouched here, per §A) or any value outside the profiled population. The specific digits `-1` through `-4` are a fixed design choice made once negative integers were confirmed safe as a category — the profiling establishes that category-level safety, not that these four particular digits were themselves derived from the data.

**PIT semantics are identical across stages; available history differs — LOCKED.** The rule below is one definition, applied to whatever prior history actually exists at scoring time — it is not four different feature definitions. Concretely: a TRAIN transaction is only influenced by strictly-earlier TRAIN transactions (no VALIDATION/HOLDOUT data exists yet, temporally); a VALIDATION transaction is influenced by strictly-earlier TRAIN and strictly-earlier VALIDATION transactions; a FINAL HOLDOUT transaction is influenced by TRAIN, VALIDATION, and strictly-earlier HOLDOUT transactions; a live transaction is influenced by whatever transactions have actually been previously observed by the running system. This is a direct consequence of strict same-entity PIT ordering applied to the temporal splits in Section A — not a separate construction method, and not analogous to §C's TRAIN-only expanding-count correction (that correction exists specifically because §C's serving artifact is a frozen population-level table fit once on TRAIN; §D's features have no such frozen artifact to leak through).

**Universal PIT rule, all three groups:** a transaction at `TransactionDT_current` may only be influenced by same-entity transactions with `TransactionDT_prior < TransactionDT_current` (strict; ties excluded). The current transaction never contributes to its own history.

### D.1 `amount_zscore_vs_entity_history` — LOCKED
- **Historical population:** the entity's prior transactions (strict PIT, above), capped to the most recent `K_HIST` prior transactions by `TransactionDT`. `K_HIST` default **500** — **DRAFT** (working default, not empirically tuned).
- **Formula:** `z = (TransactionAmt_current − mean(prior_amounts)) / std(prior_amounts)`, prior_amounts = TransactionAmt of the capped population.
- **Fallback — LOCKED:** if fewer than 2 eligible prior transactions, OR `std(prior_amounts) == 0` (degenerate/zero-variance history): `amount_zscore_vs_entity_history = 0.0` and `entity_amount_history_sufficient = false`. Otherwise `entity_amount_history_sufficient = true`.
- **Numerical safeguard:** no epsilon added to a nonzero std — the zero-variance case is fully absorbed by the fallback above, not a separate near-zero clamp.

### D.2 `txn_count_1h`, `txn_count_24h` — LOCKED
- **Counting rule:** for the current transaction, count of same-entity prior transactions (strict PIT, above) with `TransactionDT_current − TransactionDT_prior ≤ W`, `W ∈ {3600, 86400}` seconds. Inclusive boundary, unbounded population (not subject to the `K_HIST` cap — window size is the natural bound).
- **No fallback needed:** absence of qualifying history is `0`, a valid, unambiguous count — no sentinel or flag required.

### D.3 `time_since_entity_last_txn` — LOCKED
- **Value:** `TransactionDT_current − TransactionDT_prior` (seconds) for the single most recent strictly-prior same-entity transaction.
- **No-history representation — LOCKED:** `entity_has_prior_txn: boolean`, plus `time_since_entity_last_txn_seconds`. When no prior transaction exists: `entity_has_prior_txn = false`, `time_since_entity_last_txn_seconds = -1` (reserved sentinel; a valid gap is always ≥1 given strict-tie exclusion, so `-1` is never a legitimate value). Consumers must check the boolean, not infer absence from the sentinel alone.

### Extreme entity-size / collision guardrail — LOCKED (mechanism); cap value DRAFT
- Applies only to D.1 (the only group using unbounded-population aggregation; D.2/D.3 are self-bounding by window/recency). The `K_HIST=500` cap above **is** this guardrail — introduced because the feasibility experiment showed a 41x gap between P99 (121) and max (5,009) entity size, a concrete computational-bound and blended-population risk, not because a cap was merely suggested. Observed extreme entity size is not treated as confirmed identity collision — no such claim is made.

---

## E. Contract Principles

- Point-in-time correctness is mandatory, for every feature, in both offline and live computation.
- Offline and online feature definitions must be identical — no logic that exists in one path and not the other.
- Python is the reference implementation; C++ must achieve parity against shared reference test cases, with either exact numeric agreement or an explicitly defined and justified floating-point tolerance.
- No future information may enter a transaction's feature vector, under any circumstances, including via aggregate/rolling statistics.
- Feature definitions and encoding table versions must be reproducible and recorded alongside every experiment, per the project's reproducibility requirements.
- Draft decisions in this document may only be promoted to locked implementation decisions after the specific feasibility validations called out above (entity-key viability, identity-field inspection, frequency-encoding dataset-suitability check) have actually been performed — not on the basis of this document alone.

---

## Changelog

**Revision 1.8 — `addr2` frequency-encoding missing-value placeholder locked.** Locked the dedicated `addr2` frequency-encoding missing-value placeholder as `-5`, separate from the composite entity-key placeholders in Section D. TRAIN profile: 295,270 rows, 32,799 missing values, zero negative non-null values, minimum non-null value 10. VALIDATION profile: 147,635 rows, 17,899 missing values, zero negative non-null values, minimum non-null value 10. These results support `-5` as a candidate that does not collide with the profiled non-null values; FINAL HOLDOUT was not checked. This revision does not add `addr2` to the composite entity key.

**Revision 1.7** — Resolved the previously-undefined entity-key
null-component placeholder *values* (distinct from the missingness-handling
*policy*, resolved in Revision 1.1). Concrete literal constants fixed:
`card2`→`-1`, `card3`→`-2`, `card5`→`-3`, `addr1`→`-4`, based on a Stage 2
domain-profiling experiment against the real TRAIN/VALIDATION population
(see §D, "Entity-key null-component handling — LOCKED", evidence
paragraph). No negative non-null values or zero values were observed for
any of the four fields in either split; the profiled `TransactionDT`
ranges and row counts matched §A exactly. This closes the gap where this
contract and `blocker1_entity_key_null_handling.md` both referenced a
locked null-handling rule and distinct per-field placeholder tokens
without ever specifying their numeric values. The missingness-handling
*policy* itself (per-field placeholder + `entity_key_has_missing_component`)
is unchanged from Revision 1.1 — this revision fixes only the literal
values, not the policy or the entity-key composition.

**Revision 1.6** — Resolved the status contradiction between this document's
top-level Status line and Section D's own content: entity-key overall
feasibility (the composite key `card1+card2+card3+card5+addr1`) is confirmed
resolved/locked, and all six behavioral features (§D.1–D.3, plus the
extreme-entity-size guardrail) are locked in definition and window — bringing
the Status line in line with Section D's existing `LOCKED (entity-key
FEASIBLE)` header, which already reflected this. No feature definition,
window, or the entity-key formula changed in this revision. Also added an
explicit PIT stage-availability clarification to Section D: the same PIT
rule applies at every stage (TRAIN/VALIDATION/HOLDOUT/live), while the
population of eligible prior transactions differs by stage as a direct
consequence of the temporal splits — this was previously implicit, not
previously mis-stated. `K_HIST=500` remains DRAFT, unchanged.

**Revision 1.5** — Corrected a point-in-time violation in Section C: the
frozen full-TRAIN table is correct for serving (VALIDATION/HOLDOUT/live) but
was incorrectly also implied to source TRAIN's own model-fitting features,
letting early-TRAIN transactions see later-TRAIN occurrences. TRAIN-row
features for model fitting now use a point-in-time expanding count
(offline, Python-only; never touches C++ or `feature.vector`). The frozen
serving table, all six retained fields, smoothed-rate formula, and α-Draft
status are unchanged. The existing model-usefulness figure (PR-AUC≈0.0958,
lift≈2.49x) is flagged as computed under the pre-correction method on its
TRAIN side and not yet re-validated — see `blocker3_frequency_encoding_semantics.md`.

**Revision 1.1** — Locked entity-key null-component handling (Section D). Added
per-field placeholder rule, the `entity_key_has_missing_component` flag, and
its C++-side implementation boundary. Entity-key overall validity remains a
separate, unresolved open question — this revision does not touch it.

**Revision 1.2** — Locked `identity_info_present` production-input derivation
(Section B.3). Distinguished `has_identity_info` (offline dataset-artifact),
`identity_metadata_present` (live event field, Java-sourced, replay-derived),
and `identity_info_present` (C++ output, pure pass-through) as three named
concepts mapping to the same historical value. Documented, as an explicit
unverified assumption rather than fact, that the dataset's two-file split
corresponds to a real capture-success/failure distinction. Device/identity
novelty (§D.4) untouched.

**Revision 1.3** — Locked frequency-encoding form and state (Section C):
smoothed-rate formula `(count(v)+α)/(N+α·K)` with frozen-table fitting on
TRAIN only; `α`'s specific value remains Draft pending empirical tuning.
Added `frequency_table_version` as a versioning axis distinct from
`feature_contract_version` and model version. Documented why online running
counts were rejected (parity/point-in-time surface area, ungated adaptation
channel). The dataset-suitability check for frequency encoding itself
(whether it's the right representation at all, pending Stage 2 value-
distribution inspection) remains Draft and unresolved by this revision.

**Revision 1.4** — Dataset-suitability check for Section C performed against
real IEEE-CIS TRAIN (295,270 rows) / VALIDATION (147,635 rows) data. All six
fields (`card1`, `card2`, `card3`, `card5`, `addr1`, `addr2`) retained —
none removed. `card3` and `addr2` documented as carrying a real
concentration limitation (88.3%/87.9% of TRAIN rows share one value,
collapsed IQR) that does not, on current evidence, justify removal absent
field-level ablation. Model-usefulness check (single untuned logistic
regression, six features, α=1) showed real signal (PR-AUC 0.0958 vs. naive
baseline 0.0384) — supporting evidence, not proof of optimality.
`α=1` remains explicitly **DRAFT**: distributional (not model-level)
evidence across α ∈ {0, 0.5, 1, 5, 10} does not by itself justify locking a
specific value.