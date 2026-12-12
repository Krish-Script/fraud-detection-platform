# Feature Contract — Draft 1

**Status:** DRAFT — not an implementation specification. Sections marked DRAFT are subject to change upon further dataset feasibility validation. Section A is locked. Section C's design is substantially locked against real IEEE-CIS TRAIN/VALIDATION data — all six fields retained, form and serving-state locked; TRAIN-row feature construction corrected to point-in-time expanding counts, distinct from the frozen serving table (revision 1.5); `α`'s specific value remains DRAFT, pending model-level (not just distributional) validation. Section D is locked: the composite entity key (`card1+card2+card3+card5+addr1`), including its null-component handling, is resolved as feasible, and all six behavioral features (`amount_zscore_vs_entity_history`, `entity_amount_history_sufficient`, `txn_count_1h`, `txn_count_24h`, `entity_has_prior_txn`, `time_since_entity_last_txn_seconds`) are locked in definition and window, along with the capped-history guardrail mechanism; `K_HIST`'s specific value (default 500) remains DRAFT, pending empirical tuning. Section B.3's production-input derivation sub-rule remains locked as before. The four entity-key null-placeholder literal values (for `card2`, `card3`, `card5`, `addr1`) are now also LOCKED as of Revision 1.7, fixed via a Stage 2 domain-profiling experiment against the real TRAIN/VALIDATION population — see §D. Device/identity novelty (§D.4, referenced from §B.3) is untouched by this resolution and remains fully unresolved. Revision 1.8 additionally locks the `addr2` missing-value placeholder for frequency encoding as `-5`; this is separate from the composite entity key. Revision 1.9 is document/offline-only with respect to serving behavior: it fixes the offline TRAIN expanding-count construction, adds numerical-comparison, model-input and evaluation controls, predefines the monitoring segments (§F), and adds a §D.4 stub; it changes no serving definition, and `feature_contract_version` remains `"1.8"`. `K_HIST` (default 500) and `α` (working default 1) remain DRAFT.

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

`card4` is explicitly **excluded from this group**. Stage 1 classified `card4` as a genuine low-cardinality categorical (small fixed set of card networks), not an ID-like field — it does not have the sparsity or cardinality problem this section addresses, and encoding it the same way as `card1`/`card5` would be a mismatch between feature type and treatment. `card4` is carried on `feature.vector` as its raw string (`null` iff the source is `null`; inter-service contract §3) and is encoded model-side as a categorical feature. That encoding is a property of the model version, not of the frozen frequency table and not of `feature.vector`. It maps the exact, non-null `card4` strings observed in the model's TRAIN data — no case-folding, no trimming — in sorted order to integer codes `0 … m−1`. A `null` value, and any string absent from that TRAIN vocabulary, are both mapped to missing (`NaN`) before the model sees them. The vocabulary, the mapping and this missing-value rule are recorded in the model spec and the experiment record, and one shared function applies them in training and in inference.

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
  - **TRAIN-row expanding-count definition — LOCKED (Revision 1.9).** For a TRAIN row `r` with `TransactionDT = t_r`, let `P(r)` be the set of TRAIN rows `s` with `t_s < t_r`. The comparison is strict: rows with equal `TransactionDT`, including `r` itself, are excluded, so the result does not depend on the processing order of tied rows. Field values are taken after the same missing-value mapping used for the frozen table (`card2`→`-1`, `card3`→`-2`, `card5`→`-3`, `addr1`→`-4`, `addr2`→`-5`; `card1` has no placeholder and a missing `card1` is an error). Then, for each field `F`:
    - `N_r = |P(r)|`;
    - `count_r(F, v)` = the number of rows in `P(r)` whose `F` equals `v`;
    - `K_r(F)` = the number of distinct levels of `F` among rows in `P(r)` (a placeholder is a level only if it occurs in `P(r)`);
    - `freq_r(F) = (count_r(F, v_r) + α) / (N_r + α·K_r(F))`, where `v_r` is `r`'s own value and `α` is the same value used for the frozen table;
    - a value that does not occur in `P(r)` receives `α / (N_r + α·K_r(F))`, the same zero-count case as the serving rule.
  - **Zero-prior rule — LOCKED, provisional (Revision 1.9).** If `N_r = 0` (no strictly-prior TRAIN row exists; then `K_r = 0` and the denominator is `0`), all six `freq_r` values for `r` are `NaN`. This rule applies only to this offline expanding-count construction. It does not apply to §D (see "Cold-start behavior is feature-specific" in §D). `NaN` is never serialised: this construction is offline and Python-only, and the frozen table always has `N = n_train_rows ≥ 1`, so no serving row can produce it. The number of TRAIN rows with `N_r = 0` is measured and reported by the builder; if it is more than a handful, this rule is revisited.
  - **Remaining known limitation, documented not solved.** For small `N_r` the expanding-count estimates are high-variance, and `K_r(F)` (levels seen so far) is smaller than the frozen table's `K` (the full TRAIN vocabulary). TRAIN-fit values and serving values are therefore on different scales early in TRAIN. The zero-prior rule removes only the undefined `0/0` case, not this effect (see the distribution diagnostic below).
- **Current-transaction exclusion — LOCKED:** for serving rows, structurally guaranteed as before — a scored transaction is never the transaction contributing to its own encoded value, since the frozen table is fit prior to and independent of any scoring event. For TRAIN rows, guaranteed by the expanding count above — a row's own occurrence is never counted into its own `count(v)`.
- **State — frozen, LOCKED:** the fitted table is a static artifact, fit once per `(TRAIN population, feature-contract version)` pair, and used unchanged for scoring until explicitly refit. Online running counts were evaluated and rejected: they require Python to reconstruct C++'s streaming state via a custom, ordered, transaction-by-transaction replay (materially larger parity-testing and point-in-time-correctness surface area than a shared static table), they introduce a live-system warm-up dependency that a frozen table doesn't have, and they create a second, ungated adaptation channel operating outside this project's evidence-gated retraining process. Frozen-table staleness between retrains is treated as realistic production behavior to be demonstrated, not a defect to engineer around.
- **Unseen-category behavior — LOCKED:** a value absent from the fitted table receives `α / (N + α·K)` — the same formula's zero-count case, not a separate ad hoc constant. Because every vocabulary entry has `count(v) ≥ 1` by construction, this floor is always strictly less than any TRAIN-observed category's value, keeping "genuinely unseen" and "rare but observed" distinguishable without a separate flag. Validated on real data: VALIDATION-row unseen rates ranged from 0.01% (`card2`, `card3`, `card5`, `addr2`) to 1.61% (`card1`, the field with by far the largest vocabulary, `K=11,096`) — low across all six fields, none approaching a magnitude that would threaten the table's generalization.
- **Interaction with the null-placeholder rule — LOCKED:** the per-field placeholder token (§D, "Entity-key null-component handling") is an ordinary vocabulary entry under this rule — it is counted into `N`/`K`, receives its own `count()`, and its own smoothed-rate value, with no special-casing needed at this layer.
- **`addr2` missing-value handling — LOCKED (Revision 1.8):** For frequency encoding, a missing `addr2` value is mapped to the dedicated placeholder token `-5` before vocabulary counts and frequency values are computed. This token is an ordinary vocabulary entry: it contributes to `N` and `K`, has its own `count(v)`, and receives its own smoothed frequency value. This placeholder is specific to frequency encoding and does not add `addr2` to the composite entity key (§D).
- **Reproducibility / retraining / versioning — LOCKED:** the fitted table carries its own `frequency_table_version`, distinct from `feature_contract_version` (which versions the rule/formula, above) and from the model version. Any change to the TRAIN population used for a given model version requires refitting and re-versioning the table; a model version and its paired table version must always be used together — mixing them is a correctness violation. Whether a future retraining event reuses the original fixed TRAIN window or extends it with newly labeled data is a separate, not-yet-decided retraining-policy question (V2 scope), not resolved by this rule.
- **Python/C++ parity, shared-artifact requirement — LOCKED:** both implementations read `N`, `K`, `α`, and every `count(v)` from the identical versioned fitted-table artifact — neither side recomputes these independently from raw data at inference time. The only computation performed by either implementation is the division above; parity is verified under the exact-equality rule in §E (Revision 1.9): `freq_*` values must be exactly equal on the pinned table at `α = 1.0`, because the only rounding operation is the final division.
- **Train/serving distribution difference — measured, not assumed (Revision 1.9).** Before a model fitted on expanding-count TRAIN features is described as validated, the following label-free description must be recorded: for each `freq_*` field, the 1st, 5th, 25th, 50th, 75th, 95th and 99th percentiles of (a) the expanding-count values on TRAIN rows, reported separately for each tenth of TRAIN by row count in `TransactionDT` order, and (b) the frozen-table values on VALIDATION rows. The description is descriptive only. No feature, model or threshold is tuned against it. Any burn-in exclusion, weighting or other change to TRAIN-row construction motivated by it requires its own contract revision before the next VALIDATION evaluation, and counts as an additional VALIDATION use in the §E ledger.

**Model-usefulness validation (supporting evidence, not a parity/correctness rule) — CAVEATED this revision:** a single untuned logistic regression using only these six frequency features (α=1) scored `PR-AUC=0.0958` on VALIDATION against a naive positive-rate baseline of `0.0384` (lift ≈2.49x). This establishes the combined feature set carries real, non-random signal — it does not establish that this is the optimal representation, that any individual field (including `card3`/`addr2`) contributes positively on its own, or that the result is statistically stable (single run, no resampling). **Additionally:** this number's TRAIN-side features were generated via the full-TRAIN-frozen-table method (pre-correction), not the point-in-time expanding count now locked above. The VALIDATION-side scoring is unaffected (VALIDATION was always scored against the correctly-prior-only frozen table) and the PR-AUC figure remains directionally informative, but it should not be cited as clean confirming evidence until recomputed with point-in-time-correct TRAIN features — see `blocker3_frequency_encoding_semantics.md` for the exact status of this number and what must be rerun before it's used as project evidence. **Status update (Revision 1.9):** the like-for-like recompute described above is scheduled under a recorded configuration. Until a figure with an experiment record is written into this section, `PR-AUC=0.0958`, the `0.0384` baseline and the `≈2.49x` lift retain the caveat above and must not be cited without it.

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

**Universal PIT rule, all three groups:** a transaction at `TransactionDT_current` may only be influenced by same-entity transactions with `TransactionDT_prior < TransactionDT_current` (strict; ties excluded).
The current transaction never contributes to its own history.

**Cold-start behavior is feature-specific — LOCKED (Revision 1.9, clarification).** The `NaN`-on-zero-prior rule in §C applies only to the offline expanding-count frequency construction. The §D features keep their own locked cold-start behavior and must not inherit it: D.1 → `amount_zscore_vs_entity_history = 0.0` with `entity_amount_history_sufficient = false`; D.2 → count `0`; D.3 → `entity_has_prior_txn = false` and `time_since_entity_last_txn_seconds = -1`. No §D output is ever `NaN`.

### D.1 `amount_zscore_vs_entity_history` — LOCKED
- **Historical population:** the entity's strictly-prior transactions (strict PIT, above), capped to the `K_HIST` most recent of them, where "most recent" follows the processing order `(TransactionDT, emission order)`. Transactions with equal `TransactionDT` are ordered by the order in which the replay emitted them (inter-service contract §5.3). The tie order matters only when the `K_HIST`-th and `(K_HIST+1)`-th most recent strict priors have equal `TransactionDT`; every other D.1–D.3 output is independent of the relative order of tied transactions. The replay's ordering rule for equal `TransactionDT` is stated in inter-service §5.3 once established. Offline implementations must use the same total order. **Open dependency:** the replay's tie rule has not been verified (decision register DEC-3, OPEN); until it is, parity is not claimed for the rows where this tie matters (20 rows on TRAIN+VALIDATION, 16 of them value-sensitive). `K_HIST` default **500** — **DRAFT** (working default, not empirically tuned).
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

### D.4 Device / identity novelty — UNRESOLVED

No device or identity novelty feature is defined. The references to §D.4 in the Status line, in §B.3 and in the inter-service contract (§3) point here. `identity_info_present` (presence, §B.3) is the only identity-derived signal and must not be described as novelty. Defining D.4 requires the `train_identity.csv` inspection listed in §B.3 and a point-in-time novelty definition, followed by its own revision.

---

## E. Contract Principles

- Point-in-time correctness is mandatory, for every feature, in both offline and live computation.
- Offline and online feature definitions must be identical — no logic that exists in one path and not the other.
- **Reference implementation, arithmetic profile and parity (Revision 1.9).**
  - **Arithmetic profile `P` (normative).** D.1 is evaluated in IEEE-754 binary64 with round-to-nearest-even, no extended precision, no FMA contraction and no reassociation. It uses the strictly-prior amounts only, at most `K_HIST`, ordered oldest→newest. If `n < 2` or exact `min == max`, the output is `+0.0` with the flag false. Otherwise `sum` is accumulated sequentially, `mean = sum/n`, `Q = Σ(x − mean)²` is accumulated sequentially, `pop_std = sqrt(Q/n)` with a correctly rounded square root; if `!(pop_std > 0)` the fallback applies; else `z = (x − mean)/pop_std`.
  - **Mirror `M`.** The committed Python implementation `feature_reference_engine.py` (SHA-256 `fd5ad506ccf849088b32e3a6c75636a8a9f3356af5a081f32f46cb4fa6de4c34`) of `P`.
  - **Tier-1 (gating, LOCKED).** The C++ engine must be bit-identical to `M` for every field: double value bits including the sign of zero, flag, integers, booleans and strings. Every offline builder whose output feeds a model must also be bit-identical to `M` on the shared cases. Tier-1 holds for an audited binary (GCC 16.2.0 MSYS2 UCRT64, `-O3 -DNDEBUG -std=c++20`, `-march=nocona`, no FMA instructions in the inspected objects); a change of compiler, flags or architecture requires a re-run of the R1 differential check (Step 4, `docs/validation/amount_zscore_step4_results.md`). A Tier-1 difference is a defect.
  - **`freq_*` (gating, LOCKED).** Exactly equal on the pinned frequency table at `α = 1.0`; only the final division rounds. Any difference is a defect.
  - **Exact oracle `O`.** Exact rational arithmetic on the binary64 inputs. `O` is never `M` and never a different floating-point summation order. Normative precision: mean, `Q` and `z²` exactly in rationals; `z` is enclosed by integer-square-root bounds `[z_lo, z_hi]` with at least 256 significant bits (at least 77 decimal digits, never fewer than 60). A verdict on `err ≤ B_row` is issued only if both interval ends fall on the same side of `B_row`; otherwise the precision doubles, up to 2048 bits; otherwise the result is UNDECIDED, which is a STOP and never a pass.
  - **`B_row` (PROVISIONAL, non-gating).** On `D_math` (`2 ≤ n ≤ 500`, `min ≠ max`, current and prior amounts 0 or in `[2⁻³⁹⁰, 2⁵⁰⁰]`), a single implementation conforming to `P` satisfies `|ẑ − z_exact| ≤ B_row = ρ_max + (|z| + ρ_max)·η̃`, with `γ_k = ku / (1 − ku)`, `ρ_max = γₙ(c + 1)`, `η̃ = g(1 + 1e-13) + ρ_max²/2`, `g = 2u + s + γ_{n+3}/2`, `s = 2u`, `u = 2⁻⁵³`, `c = |mean|/σ`, all evaluated in exact rationals. `B_row` is hand-derived and not independently validated. It is reported as evidence and gates nothing. Before it can be frozen it requires an independent human derivation review, a mechanical exact-rational check of the inequality chain over a parameter grid, and an adversarial search (small `n`, large `c`, extremal rounding).
  - **Pairwise envelope `2·B_row`.** For an implementation that conforms to the Step 3 audit assumptions A1–A6 (`docs/validation/amount_zscore_step3_audit.md`) but differs from another in operation order, `|ẑ₁ − ẑ₂| ≤ 2·B_row`. It is a sanity envelope only and is never an excuse for a Tier-1 difference. Where `ρ_max ≫ 1` the envelope is vacuous and a row in that regime tests nothing.
  - **One rule table.** One table and one comparison function are used by every comparison, with no override; every report records the table's hash. Tolerances change only by contract revision.
  - **Caveat B3.** Bare JSON `-0` is widened to `+0.0` by Jackson and nlohmann. The Java producer emits `-0.0`, so only non-Java producers are exposed; the practical impact is likely nil because amounts are positive.
  - **Caveat B1.** MXCSR and `_controlfp_s` were sampled at 13 discrete lifecycle points (2 C++ non-Kafka, 6 C++ Kafka-DLL, 5 Python UCRT), without continuous `gdb` instruction tracing and with unconnected local Kafka handles.
- No future information may enter a transaction's feature vector, under any circumstances, including via aggregate/rolling statistics.
- Feature definitions and encoding table versions must be reproducible and recorded alongside every experiment, per the project's reproducibility requirements.
- Draft decisions in this document may only be promoted to locked implementation decisions after the specific feasibility validations called out above (entity-key viability, identity-field inspection, frequency-encoding dataset-suitability check) have actually been performed — not on the basis of this document alone.
- **Model-input boundary (Revision 1.9).** A model's inputs are a subset of the `feature.vector` fields. Never inputs: `schema_version`, `feature_contract_version`, `frequency_table_version`, `transaction_id`, `transaction_dt`, `computed_at_utc`, any label, and any field not carried on `feature.vector` (`ProductCD`, `card6`, and so on). The input list for each model version, with its categorical preprocessing and missing-value handling, is frozen in that version's model spec before its first VALIDATION evaluation; any change creates a new model version. One shared function applies preprocessing in training and in inference, and no other transformation is applied.
- **Split-use controls (Revision 1.9).** (a) Offline tooling must not load FINAL HOLDOUT rows (any column, including labels) unless invoked with an explicit final-evaluation switch, used once. Every evaluation on VALIDATION, including diagnostics and ablations, is entered in an experiment ledger with its full configuration, so repeated use is countable (methodology lock 7).
- **VALIDATION-label gate (Revision 1.9).** (b) Offline tooling does not load VALIDATION labels unless an explicit switch is passed. The switch is used only after the stream-parity gate for the feature set in use is recorded as passed in the ledger, or after a written waiver naming the reason. Constructing VALIDATION features without labels is unrestricted.
- **Point-in-time property tests (Revision 1.9).** Every offline feature builder must pass: (a) *truncation invariance* — for a chosen time `T`, recomputing after deleting every row with `TransactionDT > T` leaves every vector for rows with `TransactionDT ≤ T` bit-identical (same equality as Tier-1 in the parity bullet above); (b) *tie exclusion* — inserting a copy of a row at the same `TransactionDT` and same entity leaves that row's D.1–D.3 values and §C expanding-count values bit-identical.

**Disclosure — Stage 1 and W3 (Revision 1.9).** The Stage 1 viability analysis (`experiments/stage1_dataset_viability/decision_record.md`) computed aggregate label statistics (fraud rate, segment lift) over all four equal-count windows, including W3. Specifically, the W3 `has_identity_info=True` sample was 29,181, with a lift of 2.69. The Stage 1 summary also reported a `very_high` fraud rate of 5.3109%. No model was fit or evaluated on any window in Stage 1. §A's statement that W3 is untouched therefore refers to model development and evaluation, not to those Stage 1 aggregates. These figures are aggregate historical findings, not evidence of production performance. The final report must state this.

---

## F. Predefined Monitoring Segments — Revision 1.9

**F.1 `amount_bucket` — Stage 1 definition, unchanged.** `TransactionAmt` in fixed buckets `[0,50]` → `low_<=50`, `(50,200]` → `medium_50-200`, `(200,500]` → `high_200-500`, `(500,∞)` → `very_high_>500` (right-closed, lowest included), as defined by `AMOUNT_BUCKET_EDGES`, `AMOUNT_BUCKET_LABELS` and `pd.cut(..., right=True, include_lowest=True)` in `experiments/stage1_dataset_viability/dataset_viability.py`. All four buckets are monitored and none is elevated above the others.

**F.2 `identity_info_present`** (`true`/`false`) — the recorded substitute for the spec's `new_device` segment.

**F.3 Availability.** F.1 and F.2 are computable from `feature.vector` fields (`transaction_amt`, `identity_info_present`). Stage 1 also predefined `product_cd` and `card_type`; they are not on the live path and their availability to the evaluator is undecided pending the delayed-label feed. They are neither adopted nor dropped here.

**F.4 Use.** Reporting segments, distinct from model inputs. In Milestone 6 they are descriptive only: results are reported with `n` and `n_fraud` per cell, with no segment-level decision, gate or retraining signal. Cells with fewer than `MIN_FRAUD_PER_CELL` = 30 fraud rows (**DRAFT**, fixed before any VALIDATION evaluation and not changed afterwards) are reported but marked not interpretable. Segment signals in V2 follow methodology lock 3 only.

---

## Changelog

**Versioning convention:** Document revisions and `feature_contract_version` are independent. Every changelog revision must explicitly state whether it is **serving-affecting** or **non-serving**.

- **Serving-affecting:** Changes to feature definitions, formulas, windows, placeholders, null rules, tie rules, or parity-locked computations. Requires a `feature_contract_version` bump.
- **Non-serving:** Documentation-only clarifications or edits that do not change serving behavior. Does not require a version bump.

The current serving `feature_contract_version` remains `"1.8"`.

**Revision 1.9 — NON-SERVING. Offline construction made exact; numerical-comparison, model-input and evaluation controls added; monitoring segments predefined.** Defined the TRAIN expanding-count construction exactly, including `N=0 → NaN` for the six frequency features only (§C, provisional); required a measured train/serving distribution description (§C); specified the model-side `card4` encoding rule (§C); stated that §C's zero-prior rule does not apply to §D (§D); stated the `K_HIST` cap-boundary tie order generically, with the replay's tie rule an open dependency (§D.1); added a §D.4 stub for an already-referenced, still-unresolved section; replaced the §E parity bullet with the arithmetic profile, bit-identity (Tier-1) and exact `freq_*` rules, a provisional non-gating per-row error bound, and the retained B3/B1 caveats (§E); added the model-input boundary, the FINAL HOLDOUT switch and VALIDATION ledger, the VALIDATION-label gate, point-in-time property tests and the Stage 1/W3 disclosure (§E); predefined the monitoring segments with `MIN_FRAUD_PER_CELL = 30` DRAFT (§F). The §C parity bullet was reconciled with §E (frequency values: exact equality, not a tolerance). **No serving-affecting definition changed; `feature_contract_version` remains `"1.8"`** (inter-service contract §6). `K_HIST=500` and `α=1` remain DRAFT. This revision is identified by the git commit that introduces it; experiment records cite that commit together with `feature_contract_version`.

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