# Revision 1.9 — Decision Register (for review; nothing applied to the contract, no Kafka activity)

Scope of this document: the open decisions blocking a clean Revision 1.9, with my recommendation, evidence,
consequences of each alternative, and what each decision blocks. This register update (2026-12-09) edits only this
register. `feature_contract.md`, the C++ code, the artifacts and both Kafka topics are untouched.

Evidence tags: **[Certain]** = read directly from a file I can cite, or an observation recorded in a named result
file; **[Likely]** = first-order analysis or inference I have not run; **[Unknown]** = depends on something I cannot see.

Where my recommendation changed from an earlier draft, it is marked **REVISED** and I say why.

**Change note, 2026-12-09.** DEC-4 is rewritten to three comparison regimes (Tier-1 bit-identity, the provisional
per-row bound `B_row`, and the pairwise envelope `2·B_row`). DEC-3 stays OPEN. Appendix A1 is replaced by E-1″.
`MIN_FRAUD_PER_CELL` is fixed at 30 (DRAFT) in Appendix A4, so this register contains no unresolved placeholders.

**Change note, 2026-12-13.** Mirror `M` is corrected so that a null `addr2` is looked up as the placeholder `-5` in `FrequencyEncodingFeature`, as feature contract §C (Revision 1.8) and the C++ engine already specify. Scope of the change: `M` (`_null_placeholder_for`, a new constant `ADDR2_NULL_PLACEHOLDER`), a comment-only fix in `frequency_encoding.hpp`, a new parity table and scenario (`freq_table_C`, `frequency_addr2_null_placeholder_lookup`) in `generate_parity_vectors.py` with a regenerated `golden_vectors.json`, and the Milestone 6 test that compares the offline builder with `M`. The 14 existing parity scenarios keep byte-identical inputs and expected values; their fixtures never contained a `-5` entry, which is why the suite could not see the divergence. **The Step 4 D.1 z-score audit (`docs/validation/amount_zscore_step4_results.md`) is not invalidated:** D.1 does not read `addr2`, the corrected code path is reached only by `FrequencyEncodingFeature` with a null `addr2`, and a differential run of the old and new `M` over 20,000 random transactions (6,587 with a null `addr2`) differed in `freq_addr2` on those 6,587 rows and in no other field of any row. **Provenance:** the SHA-256 `fd5ad506…4c34` recorded in `feature_contract.md` (E-1″) and in the Step 4 results identifies the pre-correction `M` that Step 4 audited; this note does not rewrite it. The corrected `M` has git blob SHA-1 `5c9c70b0d65d350d534fd4356272d7de3255cbe8`. Going forward, tracked text files are identified by git blob SHA-1, or by an explicitly labeled LF-normalized SHA-256. `feature_contract.md` is not edited here, so its E-1″ pin still names the pre-correction file until a separately approved amendment updates it. `feature_contract_version` stays `"1.8"`.

**Change note, 2026-12-12.** DEC-3 is narrowed, not closed, into two statements: (a) the producer-side tie-break rule
for all future and scratch simulator runs, which is settled by committed code, and (b) the order of equal-`TransactionDT`
events in the existing `transaction.events` topic, which stays unverified pending a separately approved read-only E5.
The no-topic fingerprint shortcut is ruled out. Companion text for inter-service §5.3 is in Appendix A2 and has been
applied to `inter_service_data_contract.md`.

**Change note, 2026-12-20.** Milestone 6 Steps C and D are recorded. (1) DEC-3 stays OPEN for the historical producer
provenance of the existing `transaction.events` topic; the `r01` scratch replay, the 20/20 cap-boundary parity on it,
and the read-only E5 on the existing topic are recorded as passed sub-checks with their limits. (2) DEC-5 stays FROZEN
as policy; the stream-parity gate passed on `r01`, and the first VALIDATION evaluation was executed (ordinal 1,
`eval-20261220T112844Z-4e625c3f-v1`, one VALIDATION look consumed). (3) DEC-6 gains a note that Stage 1 aggregate label
statistics for the VALIDATION window were visible. No feature definition, threshold, hyperparameter or model artifact
changed. FINAL HOLDOUT is untouched.

---

## 1. Summary table

| ID | Question | Recommendation | Blocks Rev 1.9 approval? | Blocks implementation? |
|---|---|---|---|---|
| DEC-1 | Decouple `feature_contract_version` from the document revision (B-2)? | **APPROVED — Alternative A (B-2), prospective.** Current serving version remains `"1.8"` | Documentation only: inter-service §6 and feature-contract changelog convention | No code, artifact, test, Kafka or replay changes authorized |
| DEC-2 | Segment set: quartiles (Q) or Stage 1 `amount_bucket` (S)? | **REVISED → S.** Keep all four Stage 1 buckets verbatim; drop Q | Only §F | No. Under S the quartile script is not needed |
| DEC-3 | How does the replay order equal `TransactionDT` events? | **OPEN (historical producer provenance only).** (a) Committed producer rule `(TransactionDT asc, numeric TransactionID asc)`; the `r01` scratch replay verified against it. (b) Existing topic: order consistent with the rule and with CSV order (E5); producing program not established. Generic D-2′ retained | No | No. Blocks only naming a rule for the historical topic in D-2 / §5.3 |
| DEC-4 | Numerical comparison regimes | **Tier-1 bit-identity: LOCKED. `freq_*` exact: LOCKED. `B_row`: PROVISIONAL** (hand-derived, not independently validated, non-gating). No z-score tolerance frozen | Only E-1″'s `B_row` status, which is stated as provisional | No. Does not block E-1″ numbers or the comparison harness |
| DEC-5 | Fit before stream parity, or gate VALIDATION labels behind parity? | **FROZEN (policy).** Gate passed (`r01`); VALIDATION evaluation ordinal 1 executed 2026-12-20 | No | No. Further VALIDATION looks are ledgered; FINAL HOLDOUT stays sealed |
| DEC-6 | Where does the Stage 1 / W3 disclosure live? | **FROZEN.** §E note; §A stays unchanged | No. E-5 text is approvable (DEC-6 frozen) | No |
| DEC-7 | Which inter-service document is the source of truth? | **RESOLVED.** Consolidated Draft 2 approved; `inter_service_data_contract.md` is canonical. | No | No |
| DEC-8 | Is the `N=0 → NaN` rule acceptable as drafted? | Yes, provisional, with a measured row count | No (approve C-1 as provisional) | No |
| DEC-9 | Stale text in `blocker3` §4 | **RESOLVED.** Historical-rule pointer added below §4 heading; verified against Revision 1.5 correction addendum. | No | No |

---

## 2. Decisions in detail

### DEC-1 — Version decoupling (B-2 / U-5)

**Exact question.** `inter_service_data_contract.md` §6 says `feature_contract_version` "equals the contract's
revision number". Should it instead track only revisions that change a *serving* definition, so that
Revision 1.9 (offline construction, clarifications, evaluation controls) does not change the version the
engine, the artifact and every `feature.vector` carry?

**Decision — APPROVED. Alternative A (B-2), prospective rule.**

- `feature_contract_version` tracks serving-definition revisions, not document revisions.
- The current serving version remains `"1.8"`.
- Any serving-affecting change requires a version bump.
- Non-serving documentation revisions do not require a version bump.
- Every metric or experiment record must identify both the serving `feature_contract_version` and the feature-contract document commit.
- Serving-affecting changes include changes to formulas, windows, placeholders, null rules, tie rules, and parity-locked computations.
- D-2 is treated as clarification-only because the committed C++ already implements the described rule.

**Prerequisite:** DEC-7 is complete. The consolidated inter-service contract is the canonical document.

**Scope:** This approval authorizes documentation changes only. It does not authorize C++ changes, artifact regeneration, builds, tests, Kafka activity, replay, or changes to production topics.

**Evidence — where the version string lives today [Certain, committed source at bcb9182; your local tree may differ]:**

| Location | Role |
|---|---|
| `include/feature_engine/transport/feature_codec.hpp:36` | `kFeatureContractVersion = "1.8"` |
| `src/transport/feature_codec.cpp:279` | written into every `feature.vector` |
| `src/app/feature_engine_service.cpp:88, 98` | passed to the artifact loader; printed in the startup line |
| `src/reference_data/frequency_table_json.cpp:218–222` | rejects an artifact whose version differs (fatal condition 1) |
| `experiments/generate_frequency_table.py:55, 144, 302, 305, 421` | constant `"1.8"`; artifact field; the **label** `freq-c{VERSION}-a…`; the meta |
| Tests asserting `"1.8"` | `test_feature_codec.cpp:485, 769`; `test_replay_processor.cpp:81`; `test_frequency_table_json.cpp:238`; `test_generate_frequency_table.py:102, 120` |
| `validate_kafka_replay_v2.py` (F2, F4, F6) | requires `"1.8"` |
| Inter-service §5.7.2 | "Require `feature_contract_version` to equal `"1.8"`, the version implemented by the engine" |
| Inter-service §6 | "equals the contract's revision number" — **the only text that couples the two** |

Two texts already point toward decoupling:
- Inter-service §3 says the version is "bumped whenever a feature definition in the contract changes, not just when the wire schema changes".
- `frequency_table_json.hpp:40` says it "must equal the revision the running code implements".

Both describe *the revision the code implements*, not "the latest document revision".

**Consequences of each alternative.**

| Alternative | Consequences |
|---|---|
| **A. Adopt B-2 (recommended)** | No code, artifact or test change. Documentation changes: one row in inter-service §6, one convention in the feature-contract changelog (each revision marked serving-affecting or not). The version stops equalling the document revision, so an experiment record must cite the **document commit** as well (lock 11 already requires a code/commit identifier). Risk: a change wrongly labelled non-serving. Mitigation: define "serving-affecting" as anything the engine computes — formula, window, placeholder, null rule, tie rule, parity-locked arithmetic — and treat D-2 as a clarification only because the committed C++ already does what it says (below). |
| B. Bump to `"1.9"` | Change the constant in two places (C++ header and Python generator); update ~6 test and validator pins. Regenerate the artifact: the version is inside the file, so its bytes and SHA change and the label becomes `freq-c1.9-…`. A 1.9 engine **rejects** the current artifact. Existing topics then describe a superseded version (their F6/F7 evidence says `1.8`). Producing 1.9 vectors needs a producer and engine run, which is currently not authorised. **Effectively blocked by your constraints.** |
| C. Leave `feature_contract.md` at 1.8 and put the new text in a separate addendum | No version issue, but splits one construction across two documents and breaks "the contract is the source of truth". |
| D. Label the document "1.8.1" and still decouple | Cosmetic; still needs the §6 change. |

**D-2 classification evidence [Certain].** `EntityAmountHistory::priorAmounts` skips entries with
`dt ≥ current` (a suffix), then returns the last `min(end, kHist)` entries; `recordTransaction` retains `kHist`
plus the trailing equal-`dt` run. So the engine keeps the K_HIST most recently *recorded* strict priors. D-2
documents that and changes nothing.

**Blocks.** Revision label, L-1 and S-1 wording: yes. Other text: no. Step 3: no. Engine or artifact work: only
under alternative B.

---

### DEC-2 — Monitoring segments (B-1 / U-2) — **REVISED**

**Exact question.** Should the amount segmentation be TRAIN quartiles (Q), or the Stage 1 fixed buckets (S)?

**Recommendation.** **S: keep Stage 1's `amount_bucket` exactly as defined, all four buckets. Drop Q.** I
previously recommended Q. I now disagree with my own recommendation for the reasons below, and your concern was
correct.

**Evidence.**
- **[Certain]** `dataset_viability.py:161–162`: edges `[0, 50, 200, 500, ∞)`, labels `low_<=50`, `medium_50-200`, `high_200-500`, `very_high_>500`. The segment block is headed "fixed BEFORE any result is computed" and described as "independent of the observed data". It is built with `right=True, include_lowest=True`.
- **[Certain]** Stage 1 `summary.md`: `very_high_>500` is flagged in windows 2 (fraud rate 6.0842%, +128.5%) and 3 (5.3109%, +99.5%). `decision_record.md` records lift 1.0 → 1.58 → 1.54 as "the strongest observational pattern in the set", moving *against* the population trend. Feature contract §B.4 keeps it as a candidate synthetic carrier.
- **[Certain]** Methodology lock 10's example regime is "before: high transaction amount strongly correlates with fraud; after: … normal amount … the previous relationship weakens". That regime acts on the high-amount tail, which is exactly what the `very_high` bucket isolates.
- **[Likely]** A top quartile (`> e3`) would mix that tail with ordinary amounts. I cannot give the dilution size because the edges depend on the real data.
- **[Certain]** The `very_high` finding rests partly on window 3, which is the final holdout window (see DEC-6). That is a reason not to build the monitoring set *around* it. It is not a reason to discard the predefined buckets.

**Reasoning.**
1. Stage 1 already satisfied lock 3 ("defined BEFORE evaluation as part of the Stage 1 contract"). Replacing the definition after seeing Stage 1 results adds a second definition event.
2. The injected-drift parameters will be chosen *after* the segments are fixed. Keeping Stage 1's round-number edges means the injection cannot be tuned to the monitoring edges, and the demonstration stays defensible.
3. The post-hoc-selection risk comes from monitoring `very_high` *alone*. Monitoring all four predefined buckets, none elevated, avoids it.

**Consequences of each alternative.**

| Alternative | Consequences |
|---|---|
| **S (recommended)** | No dependency on the real data; §F becomes trivially approvable. Risk: `very_high` is a small cell, so power may be low. Evidence needed: `n` and `n_fraud` per bucket per window from Stage 1's existing `results/segment_drift.csv` (already on your disk; no new computation, and I have not been given those rows). Cells below `MIN_FRAUD_PER_CELL` = 30 fraud rows (DRAFT, fixed before any VALIDATION evaluation) are reported but marked not interpretable. |
| Q (quartiles) | Dilutes the high-amount tail. Creates a second amount definition. Needs the real-data script run. If both Q and S were monitored, that adds a redundant comparison (lock 3). |
| Defer all segments | Possible if Milestone 6 reports no segment cells. But you agreed to freeze before the first reported VALIDATION evaluation, and under S the freeze costs nothing. |

**`MIN_FRAUD_PER_CELL` = 30, DRAFT.** This is a working floor chosen to suppress interpretation of tiny cells, not
a statistically derived power threshold. It is fixed before any VALIDATION evaluation and is not tuned afterwards. Under
lock 8 the exact figure is to be determined experimentally and documented, and this value is that documented draft.

**Also decided here (so nothing is dropped silently).** `product_cd` and `card_type` were predefined in Stage 1
but are not carried on the live path (inter-service §1–§2). Whether the future delayed-label evaluator can see
them is undefined. I recommend §F *neither adopts nor drops them* and records that as an open item for when the
delayed-label feed is specified. `has_identity_info` (as `identity_info_present`) is adopted.

**Blocks.** §F only. Revised §F text is in Appendix A4.

---

### DEC-3 — Replay tie-break (U-1) — **OPEN (historical producer provenance only), updated 2026-12-20**

**Exact question.** In what order does the replay planner publish events with equal `TransactionDT`, both for
the run that produced the existing `transaction.events` and for any future scratch run?

**Status: OPEN, historical producer provenance only (updated 2026-12-20).**

- **(a) Producer rule: SETTLED by committed code.** Events are published in `(TransactionDT asc, numeric TransactionID asc)`
  order by `ReplayPlanner.java` (`ReplayPlanner.ORDER` with `CsvValues::compareCanonicalIds`), git blob
  `70eb03909660f435cd37639617c80170dd5fbb3f`. The file was **first committed** in `22d37c6e486df4cf2cc8365ec70d0caa5164114e`
  (2026-12-12), the only commit that touches it, and the blob is **unchanged** at the `r01` scratch-run commit `e1eea62` and
  at `05bb621`. `22d37c6` postdates the October 2026 creation of the existing topic, so this commit date says nothing about
  what produced that topic.
- **`r01` scratch replay: PASSED, scope limited to the scratch topic.** The simulator at `e1eea62` published 442,905
  TRAIN+VALIDATION rows to `m6scratch-events-r01`; the captured order equals the rule (`order.stream_equals_dt_id_rule: true`;
  `experiments/ledger/parity-r01.json`, LF sha256 `8e00e5cc2ccc56ffc63df0ffe6e88591138bd4027a5ef3c283960df6b4618d51`). On this
  scratch stream the 20 D.1 cap-boundary rows verify 20/20 (10 TRAIN, 10 VALIDATION; 16 value-sensitive: 10 TRAIN,
  6 VALIDATION). On this dataset CSV order and `(dt, id)` order coincide, so this check does not discriminate between those
  two rules.
- **(b) Existing `transaction.events` topic: consistent, provenance not established.** E5 (read-only, 2026-12-19,
  `experiments/diagnostics/e5_transaction_events_order.json`, sha256
  `480b8f33d4e390fe1a61f63b7c0333c3abdecbe23e74b63557db625846ed90f4`): 295,270 records, offsets 0..295,269, no gaps,
  duplicates or malformed rows; pre-scan and post-scan fingerprint
  `db290ebb73e09ad1cb9ff1b8650658067e097b9ca92bf0f61e4b0cf27c02a460`; observed order equals both raw CSV order and
  `(TransactionDT, numeric TransactionID)` order; all 9,192 multi-row tie groups ascend by numeric id. **E5 cannot
  distinguish CSV order from `(dt, id)` order, because they coincide on this data, and cannot identify which program
  produced the topic.** The report key `topic_matches_committed_producer_rule` means "consistent with". E5 covers TRAIN
  only; the topic holds no VALIDATION rows. The comparison with the 2026-11-04 fingerprint was a partial 12-of-64-hex match:
  partial evidence of no change, not byte-identity; the full 2026-11-04 digest is unrecoverable.
- **Consequence for results.** Because every tie group on the topic's TRAIN rows is ordered identically under either
  candidate rule, no TRAIN-row feature value depends on which rule produced the topic.
- **Remaining to close.** Which code produced the October topic. The LF-normalized SHA-256
  `3a2bf04a7354afd783fa9bbdd6d7d8d63eac30fd8c7904609c56c82a2c556b55` (which equals the LF sha256 of the committed
  `ReplayPlanner.java` at `22d37c6`, recomputed 2026-12-20) was measured on the working-tree file inspected in December 2026
  prior to commit `22d37c6`, **not** captured during the October 2026 replay; it therefore does not independently verify
  which source ran in October. The only recovered `Plan:` line (`csv already chronological=true`, 9,460 tied rows) is from a
  dry run.
- Generic D-2′ is retained. No named rule is added to D-2 for the historical topic. The consumer key stays
  `(transaction_dt, kafka_offset)`.

**What is established.**
- **[Certain]** Contract §5.3 defines the consumer key `(transaction_dt, kafka_offset)`. It defines no simulator tie-break until the companion text in Appendix A2 is applied.
- **[Certain]** The committed `ReplayPlanner.java` orders by `TransactionDT` ascending, then numeric `TransactionID` ascending via `CsvValues::compareCanonicalIds` (shorter string is smaller, otherwise lexicographic, valid for canonical decimal ids). The blob SHA-1 above was re-derived from the pushed tree. `ReplayPlannerTest`, `CsvValues` and `TransactionCsvReader` were inspected: the comparator behaves as described and nothing reorders or filters rows beyond the `TransactionDT` window.
- **[Certain]** The tie-break is a rule introduced by the project, described in the source as a "documented gap-fill". The contract did not define it.
- **[Certain]** Offline comparison on TRAIN+VALIDATION: CSV order and `(TransactionDT, TransactionID)` order produce identical sequences, 0 divergences.
- **[Certain]** `transaction.events` holds TRAIN only (offsets 0..295270). VALIDATION tie order cannot be read from it; for VALIDATION, statement (a) is the only source.
- **[Certain, clarified 2026-12-20]** The working-tree `ReplayPlanner.java` inspected in December 2026 (and committed unchanged in `22d37c6`) has LF-normalized SHA-256 `3a2bf04a7354afd783fa9bbdd6d7d8d63eac30fd8c7904609c56c82a2c556b55`, which differs from the earlier delivered copy (`5b313715a0a98c0450f75457b220b62ea539489b7b3908553926fe15edb01e18`; visible differences are Javadoc bullet markers only, not byte-diffed). Because this hash was measured in December 2026 rather than captured during the October 2026 replay, it does not independently prove what ran in October.
- **[Certain, reported]** The only recovered `Plan:` line (`csv already chronological=true, rows tied with previous dt=9460`) is from a dry run. No console log of the live replay was saved.

**Evidence status.**

| # | Evidence | Status |
|---|---|---|
| E1 | Replay-time `ReplayPlanner.java` against the delivered copy | **Inconclusive.** `3a2bf04a…` equals the committed `22d37c6` blob's LF sha256, but was measured on the December 2026 working tree rather than captured at October replay time; differs from earlier copy `5b313715…` (not byte-diffed) |
| E2 | `CsvValues`, `ReplayPlannerTest`, `TransactionCsvReader` | **Done.** Behaviour as described |
| E3 | Live-run `Plan:` console line | **Gap.** Dry-run line only |
| E4 | CSV order vs ascending `TransactionID` in equal-`dt` groups | **Done: 0 divergences.** The two candidate rules coincide on this data; this does not show which one was used |
| E5 | Read-only extraction of the `transaction_id` sequence inside equal-`dt` runs of `transaction.events` | **Done 2026-12-19.** Consistent with the committed rule and with CSV order; cannot separate them; TRAIN only |
| — | Recompute the topic fingerprint offline | **Ruled out.** `kafka-topic-fingerprint/v1` (`validate_kafka_replay_v2.py`, lines 79 and 253–304) hashes partition, offset, value length and the raw JSON value bytes, and the values contain publish-time fields, so it cannot be recomputed from the CSV |

**How much it matters [Certain by code reading plus measurement].** Tie order affects only D.1, and only when the
`K_HIST`-th and `(K_HIST+1)`-th most recent strict priors share a `TransactionDT`. D.2, D.3 and the §C expanding count
ignore it (strict `<`). The Step 4 B6 report records **20** such cap-boundary rows: **10 in TRAIN and 10 in VALIDATION**.
Of the 20, **16 are value-sensitive** (10 TRAIN, 6 VALIDATION; the tied priors have different amounts; max `|Δz|` = 0.003138, `TransactionID`
3177304; reported by the Milestone 6 builder and verified 20/20 on scratch run `r01`).
E5 can verify only the TRAIN-resident rows, because the topic holds TRAIN only.

**Classification note (confirmed 2026-12-13).** The simulator tie-break text in inter-service §5.3 documents the
committed Java producer rule (`(TransactionDT asc, numeric TransactionID asc)`), which can affect D.1 feature values at
cap boundaries; its effects are therefore not characterized as non-serving. Provenance of the existing
`transaction.events` topic remains unverified pending separately approved E5. This documentation clarification does not
itself change the C++ serving implementation or authorize a `feature_contract_version` bump; `"1.8"` is retained unless
a separately approved serving-contract change requires otherwise.

**Known discrepancy in committed code (not changed here).** The `ReplayPlanner` class comment says the tie-break "does not
change any feature value". That holds for D.2, D.3 and §C, but not for D.1 at the cap boundary (the 20 rows above). A
comment-only correction would change the blob SHA-1 recorded above; if it is made, update the reference in this section.

**Consequences of each alternative.**

| Alternative | Consequences |
|---|---|
| **Keep narrowed (adopted)** | (a) is stated precisely from code; (b) is not asserted. Parity claims on the existing topic's cap-boundary rows wait for E5. Scratch-topic runs use (a), so their parity against the offline builder (explicit order key `(TransactionDT, numeric TransactionID)`) is claimable. |
| Close DEC-3 now | Asserts that the existing topic follows the committed comparator, with the replay-time source hash unmatched and no live-run log. If wrong, the contract and the topic disagree on rows that change D.1. |
| Run E5 first, then close | Verifies (b) for the TRAIN-resident rows at the cost of one read-only topic scan and an explicit approval. Still does not cover VALIDATION, which relies on (a). |

**Blocks.** Revision 1.9 approval: no (D-2′ is generic). Milestone 6 builder, stream parity and the first VALIDATION
evaluation: no (completed). Naming a rule for the historical topic in D-2 / inter-service §5.3: yes.

---

### DEC-4 — Numerical comparison regimes (U-4)

**Exact question.** What agreement rules apply when the Python mirror, the exact oracle and the C++ engine output
are compared, and how are they applied consistently?

**Status.**
- **Tier-1 bit-identity: LOCKED.**
- **`freq_*` exactness: LOCKED.**
- **`B_row`: PROVISIONAL.** Hand-derived, not independently validated, non-gating.
- **No z-score tolerance is frozen.**
- **Remaining validation before `B_row` can freeze:** (1) independent human derivation review; (2) mechanical exact-rational check of the inequality chain over a parameter grid; (3) adversarial search (small `n`, large `c`, extremal rounding).

**Recommendation.** Three regimes with different rules, one rule table, no overrides. Gating decisions use only
what is locked.

**Normative arithmetic profile `P` (D.1).** IEEE-754 binary64, round-to-nearest-even, no extended precision, no FMA
contraction, no reassociation. Strict priors only, at most `K_HIST` = 500, ordered oldest→newest. Fallback
(`+0.0`, flag false) if `n < 2` or exact `min == max`. Sequential sum; `mean = sum/n`. Sequential `Σ(x − mean)²`.
`pop_std = sqrt(Σ/n)` with a correctly rounded square root. Fallback if `!(pop_std > 0)`. `z = (x − mean)/pop_std`.

**Mirror `M`** = the committed Python implementation `feature_reference_engine.py` of `P`
(SHA-256 `fd5ad506…4c34`). **Oracle `O`** = exact rational arithmetic on the binary64 inputs. `O` is never `M`, and
never a different floating-point summation.

**Regime 1 — Tier-1: bit-identity (LOCKED).**
- The C++ engine output must equal `M` bit for bit: double value bits (including the sign of zero), flag, integers, booleans, strings.
- Every offline builder whose output feeds a model must also be bit-identical to `M` on the shared cases. It follows profile `P`; it does not follow its own summation order.
- Tier-1 is a property of an **audited binary**: GCC 16.2.0 (MSYS2 UCRT64), `-O3 -DNDEBUG -std=c++20`, `-march=nocona`, no FMA instructions in the inspected objects. A change of compiler, flags or target architecture requires a re-run of the B4 R1 check before Tier-1 is relied upon again.
- Latent risk, recorded: `-ffp-contract=fast` combined with an FMA-capable `-march` would contract operations. Neither is set today.
- A Tier-1 difference is a defect. It is never excused by Regime 3.

**Regime 2 — `B_row`: single implementation against the oracle (PROVISIONAL, non-gating).**
- Statement: for rows in `D_math`, `|ẑ − z_exact| ≤ B_row`, where `ẑ` is one implementation conforming to `P` and `z_exact` is `O`.
- Formula: `B_row = ρ_max + (|z| + ρ_max)·η̃`, with `ρ_max = γₙ(c + 1)`, `η̃ = g(1 + 1e-13) + ρ_max²/2`, `g = 2u + s + γ_{n+3}/2`, `s = 2u`, `u = 2⁻⁵³`, `c = |mean|/σ`. Everything is evaluated in exact rationals.
- `D_math`: `2 ≤ n ≤ 500`, `min ≠ max`, and the current amount and every prior amount is 0 or lies in `[2⁻³⁹⁰, 2⁵⁰⁰]`. A grid argument shows that on `D_math` every nonzero intermediate is a normal number, so the standard rounding model applies.
- `B_row` is quantitative evidence and a regression indicator. It does not gate parity, promotion or any experiment. It is not frozen until the three validation items above are complete.

**Regime 3 — `2·B_row`: pairwise envelope (PROVISIONAL, non-gating).**
For two implementations that conform to A1–A6 (Step 3 audit assumptions A1–A6, `docs/validation/amount_zscore_step3_audit.md`) but differ in operation order, `|ẑ₁ − ẑ₂| ≤ 2·B_row` follows from the triangle inequality on Regime 2. It
is a sanity envelope for a future implementation that is not bit-identical to `M`. It is never an excuse for a
Tier-1 difference.

**Rule — `freq_*` (LOCKED, exact).**
- With `α = 1.0`, the integer additions and the multiplication in `(count + α)/(n + α·k)` are exact in binary64 for the observed count ranges. The single rounding is the final division.
- On the pinned frequency table, Python and C++ must produce **exactly equal** values. Any difference at all is a defect.
- No relative threshold is applied. A single-count error changes a value by at least 3.8×10⁻⁶ relative (largest count about 260,718 of 295,270), so an exactness rule would catch it in any case; the point of exactness is that there is nothing to tune.

**Rule — integers, booleans, strings:** exact.

**Oracle precision (normative, applies to every `O` computation).** Mean, `Q = Σ(x − mean)²` and `z²` are computed in
exact rationals. `z` is enclosed by integer-square-root bounds `[z_lo, z_hi]` with at least 256 significant bits
(at least 77 decimal digits; never fewer than 60). A verdict on `err ≤ B_row` is issued only when both interval ends
fall on the same side of `B_row`. Otherwise precision is doubled, up to 2048 bits. If the verdict is still undecided
at 2048 bits, the result is **UNDECIDED = STOP** and is investigated; it is never counted as a pass.

**Evidence from the audit [Certain: observations recorded in `docs/validation/amount_zscore_step4_results.md`, SHA-256 `a867da9f…9f31`; pre-registration SHA-256 `e82ae8e2…7bd8`; `libfeature_engine.a` SHA-256 `7e071442…7934`].**

- **Build.** GCC 16.2.0 MSYS2 UCRT64, Ninja, Release, `-O3 -DNDEBUG -std=c++20`, `-march=nocona`. No `-ffast-math`, `-Ofast` or `-ffp-contract` flags in the inspected generated rule. Inspected object code used scalar double instructions (`addsd`, `subsd`, `mulsd`, `divsd`, `sqrtsd`, `minsd`, `maxsd`) and contained no FMA instructions.
- **B6 domain.** 100% of audited real rows lie inside `D_math`; minimum observed `pop_std` 0.005.
- **B3 JSON round-trip.** 0 mismatches of 29,400 production-path forward tokens and 0 of 29,401 reverse conversions (PASS with 2 closed off-path STOP events on bare JSON `-0`; see Caveat B3).
- **B4 differential cases.** 1,217 cases (555 synthetic, 662 real), reported under the two regimes separately.
  - *Tier-1 (Regime 1, gating).* 0 violations of R1 and R6 across all 1,213 Class A+B rows, and 4 of 4 Class C probes bit-identical.
  - *Regime 2 (PROVISIONAL, non-gating).* 0 violations of R5 (`|ẑ − z_exact| ≤ B_row`, against the provisional `B_row`) across the 1,137 Class B rows that lie in `D_math`, a subset of the 1,217 B4 cases. Observed maximum `err/B_row` = 0.4653 (`n = 2`, `c = 220,069`, `TransactionID` 3301023), so the bound is tight to within about 2× in that corner and is not vacuous there. R5 is not a Tier-1 requirement.
- **B2 square root.** 1,378,961 square-root inputs: C++ and Python results bit-identical.
- **B5 stream.** 30,253 stream steps, 0 mismatches.
- **B1 floating-point state.** All 13 samples showed MXCSR `0x1f80` in C++ and `0x0008001f` in Python (the UCRT control-word encoding). See caveat B1 below.
- **Envelope check (follow-up).** The pairwise envelope was checked between the sequential implementation and an exactly-rounded-summation variant used as a diagnostic only (it is neither `M` nor `O`): 0 violations of `|z_seq − z_variant| ≤ 2·B_row` in 1,137 rows. The worst ratio was 0.1924 on the real row `real_c_[1e2,1e4)_3267519` (`n = 3`, `c = 240.81`, `z_exact = 0.707`, `|Δz| = 3.12e-14`, `2·B_row = 1.62e-13`). The row with the largest absolute difference, `|Δz| = 21.348`, is `outlier_1ulp_31937_n500_front` (`n = 500`, `c = 1.965e17`, `z_exact = −22.43`, `2·B_row = 1.30e12`, ratio 1.64e-11). **That row is in the regime where `ρ_max ≫ 1` and the envelope is vacuous.** It tests nothing about the bound; it shows only that an extremely ill-conditioned input (a single outlier at 1.965e17 times the spread) can move `z` substantially between summation orders. The informative result is the worst non-vacuous ratio, 0.1924. This supports the bound; it is not validation of it, because the check shares its author with the derivation.
- **Retention.** The existing `feature.vector` output topic has expired (earliest offset = latest offset = 295270). `transaction.events` is intact, offsets 0..295270. Any future scratch topic must have explicit retention set at creation and be dumped immediately.

**Retained caveats.**
- **B3 (negative zero).** Bare JSON `-0` is widened to `+0.0` by both Jackson and nlohmann. The Java producer emits `-0.0`, so only non-Java producers are exposed. Practical impact is **[Likely]** nil because transaction amounts are positive. The caveat stays in the record.
- **B1 (floating-point state).** MXCSR and `_controlfp_s` were sampled at 13 discrete lifecycle points (2 C++ non-Kafka, 6 C++ Kafka-DLL, 5 Python UCRT), without continuous `gdb` instruction tracing and with unconnected local Kafka handles. This is sampled-point verification, not proof that the state never changes between samples.

**Proposed consistent application (not yet implemented).**
- One table and one comparison function in the Python code, used by every comparison. No command-line override.
- The engine's JSON doubles round-trip exactly (inter-service §5.6; 100,000 random bit patterns × 8 fields in the codec tests), so the comparison is between identical decoded doubles.
- Every comparison report records the rule table's hash.
- Tolerances change only by contract revision.
- Existing C++ parity tests are untouched. The comparison is done in Python.

**Consequences of each alternative.**

| Alternative | Consequences |
|---|---|
| **Three regimes (recommended)** | The gate is exact (bit-identity) and needs no unvalidated analysis. The bound adds auditable quantitative evidence without gating. Costs: Tier-1 depends on the audited toolchain, so it needs a re-check when the toolchain changes; `B_row` needs the three validation steps before it can freeze. |
| A single flat relative tolerance on `z` | False failures where `z ≈ 0`, and silent acceptance where conditioning is poor. Inconsistent with the per-row derivation. Not adopted. |
| Gate on `B_row` now | Would make correctness depend on a bound nobody has independently checked. Not adopted. |

**Blocks.** E-1″'s numbers: no. Comparison harness implementation: no. The feature builder: no. A future change to a
`B_row`-dependent claim: yes, until `B_row` is validated and frozen.

---

### DEC-5 — Fit before parity, or gate VALIDATION labels (U-10) — FROZEN

**Exact question.** Should the baseline be fitted and evaluated before stream parity, or should the first use of
VALIDATION labels wait until parity has passed?

**Recommendation.** Neither extreme. **Build the offline features and fit on TRAIN now. Load VALIDATION labels
only after the parity gate has passed, or after a written waiver.**

**The key fact.** [Certain] `transaction.events` carries no `isFraud` field. Parity needs VALIDATION
**features** only, so it costs **none** of VALIDATION's evaluation value. VALIDATION is "spent" by its labels.

| Option | Consequences |
|---|---|
| (a) Fit and evaluate first | Fastest. If parity later shows the reference is wrong, the first metrics are superseded, but you have already seen them, and any fix decision could be influenced by them. At least two VALIDATION looks are recorded, which lock 7 permits but which is avoidable. |
| (b) Full parity first | Blocks all of Milestone 6 on scratch-topic approvals and a producer and engine run, even though TRAIN fitting needs no VALIDATION labels. |
| **(c) Label-gated (recommended)** | Step 3 builds TRAIN and VALIDATION features with labels excluded for VALIDATION. Fit on TRAIN. Run the scratch parity when approved. The first VALIDATION label load follows a recorded parity pass or an explicitly documented waiver. A reference defect then costs a feature rebuild and refit, not a VALIDATION look. |

**Costs of (c), stated plainly.**
- The first headline number depends on the scratch-topic procedure being approved and run, which is a calendar dependency I cannot estimate.
- TRAIN-only diagnostics are weaker evidence of generalisation.
- Stream parity covers the frozen-table and behavioural features only. The expanding-count TRAIN features are never serialised, so they are verified by tests (E-4) and not by stream.

**Status: FROZEN — label-gated VALIDATION evaluation.**

- TRAIN feature generation: allowed.
- TRAIN model fitting: allowed.
- VALIDATION feature generation without labels: allowed.
- VALIDATION label loading and evaluation: blocked until stream parity passes or an explicitly documented waiver is recorded.
- E-3b text: approvable now. The rule it states is the gate; loading VALIDATION labels remains blocked until stream parity passes or a written waiver is recorded.
- Step 3: not blocked.

**Execution record (2026-12-20).**
- **Gate.** The stream-parity gate **passed** for matrix `4e625c3f07fecd4b8d8804c7e5c49bc9e320610175e51fbd1373ebcd9c4629aa` on scratch run `r01`: gate record `experiments/ledger/gate-stream-parity-r01.json` (sha256 `3b76ac95ea919d9e1f7cb8dbd5bad2f03efd7456a22a9c2e351790192252fee2`) → `parity-r01` (LF sha256 `8e00e5cc2ccc56ffc63df0ffe6e88591138bd4027a5ef3c283960df6b4618d51`), commit `05bb621`. Scope: Tier-1 engine == M, bit-exact, for the audited toolchain; engine == offline matrix on every field except TRAIN `freq_*`; TRAIN `freq_*` claimed only as engine == M(frozen table); 20/20 cap-boundary rows.
- **Evaluation.** `training.evaluate` ran once on VALIDATION: `eval-20261220T112844Z-4e625c3f-v1` (file sha256 `ad094276f91c0e13582ee21dc2b382430d72a414d0ff68cb945778197b6974dc`), `validation_evaluation_ordinal 1`, code commit `05bb6210efa593b9dfa00a878eef35dd23236b08` (clean), model `966bede5e7f89d05f9e8cf95d8e5fcce7895f982de6c599ab62ef48420ea1a36`, `threshold null`. **One VALIDATION look is consumed.** Overall on VALIDATION (n = 147,635, 5,669 fraud, prevalence 3.8399%): ROC-AUC 0.7889, average precision 0.1643. Six predefined descriptive cells, all above the 30-fraud floor, reconcile to the overall counts. These numbers describe this model on this window only: there is no comparator, no threshold-dependent result, and they support no improvement, drift or retraining claim.
- **FINAL HOLDOUT.** Untouched. In ordinal 1 no FINAL HOLDOUT label field was indexed, parsed, retained or used (basis: source, a unit test and a label count equal to the VALIDATION row count; the CSV lines were tokenized as text; the ledger fields `final_holdout.*` are constants, not measurements). The final holdout stays sealed until development is complete and is evaluated once.
- **Not independently verified by the reviewer:** the raw topic dumps, describe files and cleanup snapshots from `r01`, the engine binary, the model bytes, and `prediction_vector_sha256`.
- **Standing rule.** Every further VALIDATION evaluation is a new ledger entry with the next ordinal. Repeated use is a possible source of optimistic bias (lock 7).

---

### DEC-6 — Stage 1 / W3 disclosure placement (U-6) — FROZEN

**Status: FROZEN — disclosure placed in §E.** The LOCKED §A section remains unchanged. E-5 text is approvable; this decision no longer blocks it.

**Addendum, 2026-12-20.** Stage 1 also computed aggregate label statistics for the window that corresponds to VALIDATION (for example the `very_high_>500` fraud rate 6.0842%, which equals the ordinal 1 cell rate). No VALIDATION model predictions or metrics existed before ordinal 1. This does not breach lock 7, which permits development use of VALIDATION, but VALIDATION must not be described as label-naive.

**Exact question.** Where does the note that Stage 1 computed aggregate label statistics for W3 live?

**Recommendation.** §A as a note, if you permit editing a LOCKED section for a disclosure that changes no rule.
Otherwise §E, as drafted. **[Certain]** `decision_record.md` reports W3 `has_identity_info` figures
(`W3=29,181`, lift 2.69), and Stage 1's summary reports a W3 `very_high` fraud rate of 5.3109%.

| Alternative | Consequences |
|---|---|
| §A note | Natural home, next to the "untouched" statement. Needs your edit permission. |
| §E note (as drafted) | Within what you authorised, but easy to miss. |
| No note | The "untouched" claim is not strictly accurate, which is an interview risk. |

**Blocks.** Nothing in Revision 1.9 approval. E-5 is ready.

---

### DEC-7 — Source-of-truth inter-service document (U-7) — RESOLVED

**Exact question.** Which version of `inter_service_data_contract.md` is current, so that B-2 edits the right
text?

**Decision.** **RESOLVED.** Consolidated Draft 2 approved; `inter_service_data_contract.md` is the canonical document.

**History.** [Certain] The earlier uploaded copy (created 2026-11-04) was Draft 1 followed by Draft 2 in one file: two
`feature.vector` examples (`draft-1` and `1.8`), two §4.1 lists, and §5.7 still headed "(D7, pending approval)"
although D7 was approved and implemented. B-2 was verified against text identical across both drafts (§3, §5.3,
§5.7.2, §6).

**Blocks.** Nothing further. B-2 application and the "internally consistent" claim are unblocked.

---

### DEC-8 — Zero-prior rule (`N=0 → NaN`) (U-8)

**Exact question.** Is `NaN` for the six frequency features when no strictly-prior TRAIN row exists acceptable
as drafted?

**Recommendation.** Yes, provisional, as you approved. [Certain] `N_r = 0` occurs only for rows sharing the
minimum TRAIN `TransactionDT` (86,400). The builder reports how many. If it is more than a handful, revisit.

| Alternative | Consequences |
|---|---|
| **NaN (provisional)** | Undefined 0/0 is made explicit; the model's native missing-value handling applies. |
| Drop those rows from fitting | Changes the fitting population silently. |
| Impute a value | Invents a number with no contract basis. |

**Blocks.** Nothing; C-1 is approvable as provisional.

---

### DEC-9 — Stale `blocker3` text (U-9)

**Exact question.** Should `blocker3_frequency_encoding_semantics.md` §4 be corrected?

**Decision.** **RESOLVED.** A "Historical rule — superseded in part" pointer was added immediately below the §4 heading and verified. It clarifies that the original full-TRAIN fitted-table semantics were superseded for TRAIN-row feature generation by the point-in-time expanding-count requirement locked in `feature_contract.md` §C (Revision 1.5). The frozen full-TRAIN table remains the serving reference for VALIDATION, FINAL HOLDOUT, and live inference.

The Revision 1.5 correction addendum remains unchanged.

**Scope.** Documentation-only. No implementation, artifact regeneration, or experiment rerun was performed.

**Blocks.** Nothing.

---

## 3. Which amendment sections can be approved independently

| Section | Status | Condition |
|---|---|---|
| C-1 expanding count and zero-prior rule | **Approvable now** (provisional) | DEC-8 measurement later. Serving-version labels follow the approved DEC-1 convention. |
| C-2 distribution diagnostic | **Approvable now** | — |
| C-3 `card4` encoding rule | **Approvable now** | — |
| C-4 status note | **Approvable now** | — |
| D-1 cold-start is feature-specific | **Approvable now** | — |
| D-3 §D.4 stub | **Approvable now** | — |
| E-2 model-input boundary | **Approvable now** | The per-version input list lives in the model spec |
| E-3a holdout switch and ledger | **Approvable now** | Split from E-3 (Appendix A3) |
| E-4 point-in-time property tests | **Approvable now** | — |
| D-2 | **Approvable as D-2′** (generic wording) | Generic wording retained. The rule for future runs is recorded in inter-service §5.3 (DEC-3 (a)); E5 ran 2026-12-19 (consistent with committed rule and CSV order on TRAIN; producing program remains unestablished, DEC-3 (b)) |
| E-1 | **Approvable as E-1″** (Appendix A1) | `B_row` is stated PROVISIONAL; nothing in E-1″ gates on it |
| E-3b VALIDATION-label gate | **Approvable now** | DEC-5 frozen; loading VALIDATION labels remains gated on stream parity or waiver (gate passed 2026-12-19 on `r01`; ordinal 1 executed 2026-12-20) |
| E-5 disclosure | **Approvable** | DEC-6 placement is §E |
| §F segments | **Approvable under Option S** | DEC-2 (Appendix A4); `MIN_FRAUD_PER_CELL` = 30 DRAFT |
| B-2 §6 row | **Approved; documentation updates recorded** | DEC-1 and DEC-7 |
| L-1 changelog, S-1 status line | **Wait last** | Written once the others settle. L-1 states that Revision 1.9 is non-serving, that `feature_contract_version` stays `"1.8"`, and names the document commit. `K_HIST` and `α` remain DRAFT. |
| B-3 model spec | Separate document | Not part of 1.9; gated by your D2 sub-specifications |

---

## Appendix — revised text for items whose recommendation changed

### A1 — E-1″ (replaces E-1 and E-1′)

> - **Reference implementation, arithmetic profile and parity (Revision 1.9).**
>   - **Arithmetic profile `P` (normative).** D.1 is evaluated in IEEE-754 binary64 with round-to-nearest-even, no extended precision, no FMA contraction and no reassociation. It uses the strictly-prior amounts only, at most `K_HIST`, ordered oldest→newest. If `n < 2` or exact `min == max`, the output is `+0.0` with the flag false. Otherwise `sum` is accumulated sequentially, `mean = sum/n`, `Q = Σ(x − mean)²` is accumulated sequentially, `pop_std = sqrt(Q/n)` with a correctly rounded square root; if `!(pop_std > 0)` the fallback applies; else `z = (x − mean)/pop_std`.
>   - **Mirror `M`.** The committed Python implementation `feature_reference_engine.py` (SHA-256 `fd5ad506…4c34`) of `P`.
>   - **Tier-1 (gating, LOCKED).** The C++ engine must be bit-identical to `M` for every field: double value bits including the sign of zero, flag, integers, booleans and strings. Every offline builder whose output feeds a model must also be bit-identical to `M` on the shared cases. Tier-1 holds for an audited binary (GCC 16.2.0 MSYS2 UCRT64, `-O3 -DNDEBUG -std=c++20`, `-march=nocona`, no FMA instructions in the inspected objects); a change of compiler, flags or architecture requires a re-run of the B4 R1 check. A Tier-1 difference is a defect.
>   - **`freq_*` (gating, LOCKED).** Exactly equal on the pinned frequency table at `α = 1.0`; only the final division rounds. Any difference is a defect.
>   - **Exact oracle `O`.** Exact rational arithmetic on the binary64 inputs. `O` is never `M` and never a different floating-point summation order. Normative precision (§2(c)): mean, `Q` and `z²` exactly in rationals; `z` is enclosed by integer-square-root bounds `[z_lo, z_hi]` with at least 256 significant bits (at least 77 decimal digits, never fewer than 60). A verdict on `err ≤ B_row` is issued only if both interval ends fall on the same side of `B_row`; otherwise the precision doubles, up to 2048 bits; otherwise the result is UNDECIDED, which is a STOP and never a pass.
>   - **`B_row` (PROVISIONAL, non-gating).** On `D_math` (`2 ≤ n ≤ 500`, `min ≠ max`, current and prior amounts 0 or in `[2⁻³⁹⁰, 2⁵⁰⁰]`), a single implementation conforming to `P` satisfies `|ẑ − z_exact| ≤ B_row = ρ_max + (|z| + ρ_max)·η̃`, with `ρ_max = γₙ(c + 1)`, `η̃ = g(1 + 1e-13) + ρ_max²/2`, `g = 2u + s + γ_{n+3}/2`, `s = 2u`, `u = 2⁻⁵³`, `c = |mean|/σ`, all evaluated in exact rationals. `B_row` is hand-derived and not independently validated. It is reported as evidence and gates nothing. Before it can be frozen it requires an independent human derivation review, a mechanical exact-rational check of the inequality chain over a parameter grid, and an adversarial search (small `n`, large `c`, extremal rounding).
>   - **Pairwise envelope `2·B_row`.** For an implementation that conforms to A1–A6 (Step 3 audit assumptions A1–A6, `docs/validation/amount_zscore_step3_audit.md`) but differs from another in operation order, `|ẑ₁ − ẑ₂| ≤ 2·B_row`. It is a sanity envelope only and is never an excuse for a Tier-1 difference. Where `ρ_max ≫ 1` the envelope is vacuous and a row in that regime tests nothing.
>   - **One rule table.** One table and one comparison function are used by every comparison, with no override; every report records the table's hash. Tolerances change only by contract revision.
>   - **Caveat B3.** Bare JSON `-0` is widened to `+0.0` by Jackson and nlohmann. The Java producer emits `-0.0`, so only non-Java producers are exposed; the practical impact is likely nil because amounts are positive.
>   - **Caveat B1.** MXCSR and `_controlfp_s` were sampled at 13 discrete lifecycle points (2 C++ non-Kafka, 6 C++ Kafka-DLL, 5 Python UCRT), without continuous `gdb` instruction tracing and with unconnected local Kafka handles.

### A2 — D-2′ (replaces D-2's tie-break sentence)

> - **Historical population:** the entity's strictly-prior transactions (strict PIT, above), capped to the `K_HIST` most recent of them, where "most recent" follows the processing order `(TransactionDT, emission order)`. Transactions with equal `TransactionDT` are ordered by the order in which the replay emitted them (inter-service contract §5.3). The tie order matters only when the `K_HIST`-th and `(K_HIST+1)`-th most recent strict priors have equal `TransactionDT`; every other D.1–D.3 output is independent of the relative order of tied transactions. The replay's ordering rule for equal `TransactionDT` is stated in inter-service §5.3 once established. Offline implementations must use the same total order. `K_HIST` default **500** — **DRAFT**.

Companion text for inter-service §5.3 (DEC-3 narrowed 2026-12-12, updated 2026-12-20 after E5; applied to `inter_service_data_contract.md`):

> **Simulator tie-break (producer side).** The simulator publishes events in `(transaction_dt` ascending, numeric `transaction_id` ascending`)` order: events with equal `transaction_dt` are ordered by numeric `transaction_id` (`CsvValues::compareCanonicalIds`; ids are canonical decimal strings). This is a simulator rule, not a Kafka property, and it is not the consumer's processing key, which remains `(transaction_dt, kafka_offset)`. It applies to simulator runs made with `ReplayPlanner.java` at git commit `22d37c6e486df4cf2cc8365ec70d0caa5164114e` (git blob `70eb03909660f435cd37639617c80170dd5fbb3f`) and to later runs that keep this comparator. It does not change any D.2, D.3 or §C value; it determines D.1 only where the `K_HIST`-th and `(K_HIST+1)`-th most recent strict priors share a `transaction_dt` (20 rows on TRAIN+VALIDATION). **The order of equal-`transaction_dt` events in the existing `transaction.events` topic (TRAIN, offsets 0..295270)** is **consistent with** this rule and with CSV order on its TRAIN rows (E5, 2026-12-19; the two coincide on this data); which program produced the topic is not established (decision register DEC-3).

### A3 — E-3 split

> - **Split-use controls (Revision 1.9).** (a) Offline tooling must not load FINAL HOLDOUT rows (any column, including labels) unless invoked with an explicit final-evaluation switch, used once. Every evaluation on VALIDATION, including diagnostics and ablations, is entered in an experiment ledger with its full configuration.
> - **VALIDATION-label gate (Revision 1.9).** (b) Offline tooling does not load VALIDATION labels unless an explicit switch is passed. The switch is used only after the stream-parity gate for the feature set in use is recorded as passed in the ledger, or after a written waiver naming the reason. Constructing VALIDATION features without labels is unrestricted.

### A4 — §F under Option S (replaces the Option Q text)

> ### F. Predefined monitoring segments (Revision 1.9)
> **F.1 `amount_bucket` — Stage 1 definition, unchanged.** `TransactionAmt` in fixed buckets `[0,50]` → `low_<=50`, `(50,200]` → `medium_50-200`, `(200,500]` → `high_200-500`, `(500,∞)` → `very_high_>500` (right-closed, lowest included), as defined by `AMOUNT_BUCKET_EDGES`, `AMOUNT_BUCKET_LABELS` and `pd.cut(..., right=True, include_lowest=True)` in `experiments/stage1_dataset_viability/dataset_viability.py`. All four buckets are monitored and none is elevated above the others.
> **F.2 `identity_info_present`** (`true`/`false`) — the recorded substitute for the spec's `new_device` segment.
> **F.3 Availability.** F.1 and F.2 are computable from `feature.vector` fields (`transaction_amt`, `identity_info_present`). Stage 1 also predefined `product_cd` and `card_type`; they are not on the live path and their availability to the evaluator is undecided pending the delayed-label feed. They are neither adopted nor dropped here.
> **F.4 Use.** Reporting segments, distinct from model inputs. In Milestone 6 they are descriptive only: results are reported with `n` and `n_fraud` per cell, with no segment-level decision, gate or retraining signal. Cells with fewer than `MIN_FRAUD_PER_CELL` = 30 fraud rows (**DRAFT**, fixed before any VALIDATION evaluation and not changed afterwards) are reported but marked not interpretable. Segment signals in V2 follow methodology lock 3 only.