# Stage 1 Dataset Viability — Decision Record

**Status:** LOCKED
**Decision:** Option B — natural drift insufficient; proceed with controlled synthetic regime change
**Dataset:** IEEE-CIS (`train_transaction.csv`, `train_identity.csv`), 590,540 rows, 394 columns
**Experiment:** `experiments/stage1_dataset_viability/dataset_viability.py`, v1.0.0

---

## 1. Decision

The real IEEE-CIS dataset does **not** contain sufficient natural temporal variation to support the project's flagship demonstration — a scenario where P(Y) stays approximately flat while P(Y|X) shifts. Natural label drift in this dataset is too large and not independently controllable, which would undermine the specific narrative point the demo is designed to make (a model going wrong without an obvious change in fraud rate).

The project proceeds to Stage 2 with a **controlled, explicitly documented synthetic concept shift**, per the already-locked methodology (Section 10, project instructions). Natural-data findings are retained as a secondary, honestly-labeled empirical exhibit — evidence that the monitoring pipeline detects genuine signal in real data — not as the basis for the flagship demo.

This decision does not reopen or modify the locked architecture or methodology.

---

## 2. Evidence

### P(X) — Feature / Input Drift

| Feature | PSI (flagged windows) | JS divergence | Missingness change | Classification |
|---|---|---|---|---|
| `ProductCD` | 0.38–0.47 (W1, W2, W3) | 0.064–0.077 | None (False all windows) | **Genuine, modest.** Low-cardinality (5 fixed categories), so PSI is not a binning artifact here. JS is the more conservative and trustworthy magnitude estimate; both metrics agree drift exists, disagree only on scale. |
| `card5` | 0.31–0.36 (W2, W3) | 0.026–0.033 (below minor threshold) | None (False all windows) | **Artifact.** PSI's Σ(q−p)·ln(q/p) formulation is highly sensitive to movement in low-probability bins. `card5` has 2,109 (W2) and 2,182 (W3) transactions landing outside the reference window's top-20 categories — roughly 1.4–1.5% of each window, not the majority of it. A small absolute increase in this "other" bucket produces a large PSI value while JS, which is bounded and dampens rare-bin contributions, stays near-zero. No independent corroboration elsewhere in the evidence base. |
| `R_emaildomain`, `addr2` | Minor (W1–W2, W1 respectively) | Not flagged | Not investigated in detail | Minor, unpursued. Consistent with expected background variation at N≈147K per window; not corroborated elsewhere. |
| All 12 pre-registered numeric features | 1 minor flag / 36 tests | — | — | Essentially flat. |

**Note on `n_comp_categories_not_in_reference_topk`:** this field counts *transactions* landing outside the reference top-K, not distinct new categories. The 2,109 / 2,182 figures for `card5` are row counts (~1.4–1.5% of window volume), not category counts.

### P(Y) — Label / Prior Drift

Reference (W0) fraud rate: 2.63%. Risk ratio vs. reference: 1.55 (W1), 1.46 (W2), 1.31 (W3) — all p ≈ 0. Effect size is large and directionally consistent (elevated throughout, decaying from W1 toward W3), not merely a significance artifact of N=590K.

**This magnitude of natural P(Y) movement is the primary reason Option B was selected**: it is too large to treat as "approximately flat," which the flagship demo's narrative requires.

### P(Y|X) — Supporting Evidence for Concept Drift

Evaluated via four segments, predefined before any results were computed: `amount_bucket`, `product_cd`, `card_type`, `has_identity_info`. Raw relative-change-vs-reference figures were re-expressed as **lift** (segment fraud rate ÷ same-window population fraud rate) to separate segment-specific movement from segments simply riding the population-level P(Y) trend.

| Segment / value | Sample size | Lift pattern | Classification |
|---|---|---|---|
| `product_cd` = H, R, S | Full window populations | Lift swings 1.75–4.7x across windows, does not track population trend | Supporting evidence — corroborates the independently-detected `ProductCD` P(X) signal |
| `product_cd` = C | Full window populations | Lift stable ~3.1–3.8x across all windows | Wave-riding — high baseline risk, not drift |
| `card_type` = credit | Full window populations | Lift 1.4x → 2.25x → 1.93x, persistent swing | Supporting evidence |
| `amount_bucket` = very_high (>500) | Full window populations | Lift rises (1.0 → 1.58 → 1.54) *opposite* the declining population trend | Supporting evidence — strongest observational pattern in the set, since it moves against the population trend rather than with it |
| `amount_bucket` = low/medium/high | Full window populations | Lift roughly flat | Wave-riding |
| `has_identity_info` = True | W0=60,931; W1=27,217; W2=26,904; W3=29,181 | Lift 1.36 → 3.08 → 2.91 → 2.69 | **Upgraded to well-powered supporting evidence.** Large, stable sample in every window rules out small-N artifact. Largest and most persistent lift swing in the entire segment analysis. |
| `card_type` = missing | W0=7, W1=2, W2=819, W3=743 | N/A | **Invalidated.** W0/W1 reference cells are too small (7 and 2 observations) to support any rate estimate. The originally reported −100% / −90.6% relative changes are artifacts of a near-empty denominator, not signal. Excluded from the evidence base. |

---

## 3. Interpretation

- P(X): weak overall. One genuine, modest signal (`ProductCD`); one metric artifact correctly identified and excluded (`card5`); no other feature shows corroborated drift.
- P(Y): substantial and real, but its magnitude and lack of independent control are precisely why it cannot anchor the flagship demo.
- P(Y|X): four segments across three independent families (`ProductCD`, `card_type`, `amount_bucket`, `has_identity_info`) show lift movement not explained by the population trend. This is **hypothesis-level, supporting evidence for concept drift — not proof.** No retraining or performance-degradation claim is made or implied by this record.

## 4. Limitations

- This experiment evaluated a pre-registered subset of features (12 numeric, 13 categorical/ID-like), not all 394 raw columns; anonymized V-columns were excluded by design and were not individually tested.
- PSI is demonstrably unreliable for high-cardinality, top-K-binned features in this dataset (`card5` case); any future PSI-based monitoring on similar features should carry a JS or equivalent cross-check by default, not as an afterthought.
- Segment-level evidence is observational and correlational. No causal mechanism for any observed lift shift has been established.
- `card_type = missing` illustrates a general risk: any segment analysis must check sample size before trusting a reported rate change. No other segment in this analysis was found to have the same issue, but this was verified after the fact, not prevented by design.
- Natural-data findings here do not license any claim that concept drift has been observed or proven in this dataset.

## 5. Next Step

Proceed to Stage 2A: draft feature contract, incorporating this record's corroborated P(Y|X) evidence as candidate (not approved) synthetic-shift carrier features. See `docs/architecture/feature_contract.md`.