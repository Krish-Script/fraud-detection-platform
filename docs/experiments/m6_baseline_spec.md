# Milestone 6 — Baseline Model Spec

**Status:** FROZEN for the first baseline run. Any change to this spec creates a new model version and a new ledger entry.
**Serving `feature_contract_version`:** `"1.8"`
**Feature-contract document commit (Revision 1.9):** `22d76b71ff0bde7cfe375d56c080b9ed089a6947`
**Governing documents:** `docs/architecture/feature_contract.md` (§C, §D, §E, §F), `docs/architecture/inter_service_data_contract.md`, `docs/architecture/rev1.9_decision_register.md` (DEC-3, DEC-4, DEC-5).

This spec fixes what the first baseline model consumes, how its features are built, how it is fitted, and what may be
evaluated and when. It is a companion to the feature contract, not an amendment to it.

---

## 1. Scope

- **In scope:** offline feature construction for TRAIN and VALIDATION; model fitting on TRAIN; a label-gated VALIDATION evaluation.
- **Out of scope:** decision thresholds; segment-level reporting beyond §F's descriptive cells; the live inference path; FINAL HOLDOUT in any form; drift detection; retraining.
- **Labels:** TRAIN labels may be loaded now. VALIDATION labels are loaded only after the gate in §7. FINAL HOLDOUT rows are never loaded.

## 2. Environment

| Package | Version |
|---|---|
| python | 3.11.7 |
| numpy | 2.2.6 |
| pandas | 2.3.2 |
| scikit-learn | 1.9.0 |
| joblib | 1.5.2 |
| pytest | 9.0.2 |
| fastapi | 0.135.3 |
| scipy | 1.17.0 |
| narwhals | 2.5.0 |
| threadpoolctl | 3.6.0 |
| pydantic | 2.12.5 |
| starlette | 1.0.0 |

These are pinned in `services/ml-service-python/requirements.txt`. That file is not a lockfile. The exact installed versions of
every transitive dependency are recorded with `pip freeze` in `services/ml-service-python/requirements.lock.txt`, and the
SHA-256 of that file goes into every ledger entry. The environment is not described as fully reproducible on the strength of the direct pins alone.

## 3. Inputs: the 16 model inputs

All inputs are fields of `feature.vector` (inter-service contract §2). Nothing else is an input.

| # | Input | Type at the model | Source construction |
|---|---|---|---|
| 1–6 | `freq_card1`, `freq_card2`, `freq_card3`, `freq_card5`, `freq_addr1`, `freq_addr2` | float64 | TRAIN rows: point-in-time expanding count (§C). VALIDATION rows: frozen table. |
| 7 | `transaction_amt` | float64 | pass-through |
| 8 | `card4` | float64 category code (`categorical_features=['card4']`) | §4 |
| 9 | `identity_info_present` | 0/1 | pass-through |
| 10 | `entity_key_has_missing_component` | 0/1 | derived from the four nullable key fields |
| 11 | `amount_zscore_vs_entity_history` | float64 | §D.1 under arithmetic profile P |
| 12 | `entity_amount_history_sufficient` | 0/1 | §D.1 |
| 13 | `txn_count_1h` | int | §D.2 |
| 14 | `txn_count_24h` | int | §D.2 |
| 15 | `entity_has_prior_txn` | 0/1 | §D.3 |
| 16 | `time_since_entity_last_txn_seconds` | int, `-1` sentinel kept | §D.3 |

**Never inputs:** `schema_version`, `feature_contract_version`, `frequency_table_version`, `transaction_id`, `transaction_dt`,
`computed_at_utc`, any label, and any field not carried on `feature.vector` (`ProductCD`, `card6`, and so on).
`transaction_dt` is excluded on purpose: a time-correlated input would let the model use the clock in place of behavior and hide drift.

## 4. Preprocessing (one shared function)

`features.model_input.build_model_frame` is the only place preprocessing happens, for training and for inference.

- Booleans become `0`/`1` (int8).
- `card4`: the exact non-null `card4` strings observed in the model's TRAIN data (no case-folding, no trimming), in sorted order, map to integer codes `0 … m−1`. A `null` value and any string absent from the TRAIN vocabulary map to `NaN`. The vocabulary is saved as JSON next to the model and its SHA-256 goes into the ledger.
- `NaN` in the six `freq_*` columns occurs only in TRAIN rows with no strictly-prior TRAIN row (§C zero-prior rule). The model's native missing-value handling applies. The builder reports how many such rows exist.
- `time_since_entity_last_txn_seconds` keeps its `-1` sentinel; `entity_has_prior_txn` is also an input.
- No scaling and no other transformation.
- The frame passed to the model is a 16-column pandas DataFrame with column names preserved, in the order of the table above.

## 5. Feature construction

- **Builder:** `services/ml-service-python/features/offline_builder.py`, driven by `features.build_offline_features`. It is deterministic and uses no randomness.
- **Processing order:** an explicit parameter, `--order dt_id` for this baseline: `(TransactionDT ascending, numeric TransactionID ascending)`. This is the committed simulator rule (decision register DEC-3 (a); `ReplayPlanner.java` at commit `22d37c6e486df4cf2cc8365ec70d0caa5164114e`, blob `70eb03909660f435cd37639617c80170dd5fbb3f`). The order matters only for D.1 at the `K_HIST` cap boundary.
- **DEC-3 status carried into this baseline:** the order of equal-`TransactionDT` events in the existing `transaction.events` topic is unverified (DEC-3 (b)). This baseline does not depend on that topic. Any parity claim on the cap-boundary rows against the existing topic waits for the separately approved E5 check.
- **Cap-boundary report:** every build reports the number of cap-boundary rows (`K_HIST`-th and `(K_HIST+1)`-th most recent strict priors share a `TransactionDT`), split by TRAIN and VALIDATION, and how many are value-sensitive. The Step 4 record shows 20 rows, 10 in TRAIN and 10 in VALIDATION, of which 16 were value-sensitive; the builder's TRAIN/VALIDATION breakdown of those 16 is recorded in the ledger.
- **Frozen table:** loaded only with its SHA-256 pin. The artifact is `freq-c1.8-a1-dd3be4cac0ce` and its digest is recorded in the ledger.
- **`K_HIST`:** 500 (DRAFT, unchanged). **`α`:** 1.0 (DRAFT, unchanged; taken from the frozen table).
- **Windowing:** rows outside TRAIN+VALIDATION are counted by `TransactionDT` and dropped without parsing or retaining any other field.
- **Distribution diagnostic (C-2):** before the model is described as validated, `python -m features.frequency_diagnostic` records, label-free, the percentiles 1, 5, 25, 50, 75, 95 and 99 (`numpy.percentile`, linear, NaN excluded and counted) of each of the six `freq_*` columns for the ten equal-count tenths of TRAIN (rows in processing order; row `i` of `n` goes to tenth `⌊10i/n⌋`; these are expanding-count values) against the same percentiles over all VALIDATION rows (frozen-table values). It is descriptive; nothing is tuned against it. Its output file is created exclusively and carries the `matrix_sha256` it was computed from.

## 6. Model

`sklearn.ensemble.HistGradientBoostingClassifier`, scikit-learn 1.9.0, no tuning. Every parameter is written out so the record does not depend on library defaults.

| Parameter | Value |
|---|---|
| `loss` | `'log_loss'` |
| `learning_rate` | `0.1` |
| `max_iter` | `100` |
| `max_leaf_nodes` | `31` |
| `max_depth` | `None` |
| `min_samples_leaf` | `20` |
| `l2_regularization` | `0.0` |
| `max_features` | `1.0` |
| `max_bins` | `255` |
| `categorical_features` | `['card4']` |
| `interaction_cst` | `None` |
| `monotonic_cst` | `None` |
| `warm_start` | `False` |
| `early_stopping` | `False` |
| `scoring` | `'loss'` (unused while `early_stopping=False`) |
| `validation_fraction` | `0.1` (unused while `early_stopping=False`) |
| `n_iter_no_change` | `10` (unused while `early_stopping=False`) |
| `tol` | `1e-07` |
| `class_weight` | `None` |
| `random_state` | `42` |
| `verbose` | `0` |

`random_state` is fixed even though early stopping is off, because the histogram binning computes bin thresholds from a
random sample of at most 200,000 rows and TRAIN has 295,270.

## 7. Fit and evaluation protocol (DEC-5)

1. **Allowed now:** build TRAIN and VALIDATION features without labels; load TRAIN labels; fit on TRAIN. `training/train_baseline.py` does the fit. It imports only `load_train_labels`, computes no metric, refuses to run if the environment differs from the lockfile or the matrix differs from its builder report, and writes the model under `models/<run_id>/` (gitignored) and one ledger entry with `evaluation: null`.
2. **TRAIN-only metrics** (in-sample) may be recorded for debugging. They are not evidence of generalization and are not cited as results.
3. **VALIDATION labels** are loaded only through `features.label_gate.load_validation_labels`, which requires a gate record: a JSON object with `"gate": "stream_parity"` and either `"status": "passed"` with the `"ledger_entry"` that recorded the pass, or `"status": "waiver"` with a non-empty `"reason"`. Without it, no VALIDATION label is read.
4. **Evaluation (only after step 3):** average precision (PR-AUC) against the VALIDATION positive rate, and ROC-AUC. No threshold. The SHA-256 of the VALIDATION prediction vector is recorded. `training/evaluate.py` is the only code that reads VALIDATION labels. It verifies the model, vocabulary, matrix, builder report and lockfile against the fit's ledger entry, computes and hashes the predictions, and only then asks the label gate for labels. It also reports the predefined segments of feature contract §F (`amount_bucket`, four fixed buckets; `identity_info_present`), each with `n` and `n_fraud`; a cell with fewer than `MIN_FRAUD_PER_CELL` = 30 fraud rows is reported and marked not interpretable. No segment-level decision is made.
5. **Every VALIDATION evaluation**, including diagnostics and ablations, is a ledger entry with its full configuration, so repeated use is countable and the optimistic bias from reusing VALIDATION is acknowledged (methodology lock 7). Each evaluation is a new ledger file that references the fit entry and carries its ordinal among the evaluation entries in the ledger directory; the fit entry is never edited.
6. **FINAL HOLDOUT** is never loaded. There is no code path for its labels or rows in this milestone.
7. The `0.0958` PR-AUC figure and its `0.0384` baseline keep the caveat in feature contract §C and are not cited without it.

## 8. Experiment ledger

One JSON file per run, created exclusively (never overwritten), at `experiments/ledger/<run_id>.json`, tracked in git. A model binary is never committed.

Each entry records:

- dataset file SHA-256s (transaction CSV, identity CSV) and the TRAIN/VALIDATION split boundaries (§A);
- `feature_contract_version` `"1.8"` and the Revision 1.9 document commit above;
- `frequency_table_version`, the artifact SHA-256, `α`, `K_HIST`, and the processing order key;
- the builder's git commit (marked when the tree had uncommitted changes), the builder's report file, `matrix_sha256` and the matrix file SHA-256;
- the input list, the preprocessing spec, and the SHA-256 of the `card4` vocabulary;
- seed `42`, all hyperparameters from §6, and library versions with the lockfile SHA-256;
- the cap-boundary and zero-prior counts from the builder report;
- the gate record and the label-load events (TRAIN: when; VALIDATION: gate reference);
- evaluation window, metrics, and the SHA-256 of the prediction vector (only after step 3 of §7);
- the model file SHA-256 and the UTC timestamp.

## 9. Known limitations that apply to this baseline

- **Train/serving scale difference.** TRAIN rows use expanding counts and VALIDATION rows use the frozen table. Early in TRAIN the two are on different scales (§C). The diagnostic in §5 measures this; it does not remove it.
- **Mirror `M` and `freq_addr2` (corrected).** Before 2026-12-13 the committed Python mirror `M` treated a null `addr2` as an unseen value, while the contract (Revision 1.8) and the C++ engine look up the `-5` placeholder. `M` was corrected in a standalone change (git blob SHA-1 of the corrected file: `5c9c70b0d65d350d534fd4356272d7de3255cbe8`). Any run record that cites `M` by the older SHA-256 `fd5ad506…4c34` refers to the pre-correction file. The offline builder always followed the contract, and its parity test against `M` now includes null-`addr2` rows.
- **Stream parity is not yet established** for any model input. The VALIDATION-label gate in §7 depends on it.
- **JSON negative zero and floating-point-state caveats** (feature contract §E, B3 and B1) apply unchanged.
- **Reproducibility of the lockfile** depends on the environment in which it was frozen; the lockfile hash is the record.
