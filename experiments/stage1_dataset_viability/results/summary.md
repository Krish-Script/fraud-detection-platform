# Stage 1 Dataset Viability -- Summary

Rows (full transaction file): 590,540
Columns (full transaction file): 394

## Temporal Windows

| window_id | n_rows | elapsed_days_min | elapsed_days_max |
|---|---|---|---|
| 0 | 147,635 | 1.0 | 35.0 |
| 1 | 147,635 | 35.0 | 84.6 |
| 2 | 147,635 | 84.6 | 130.2 |
| 3 | 147,635 | 130.2 | 183.0 |

## P(X) -- Feature Drift (triage counts, not proof)

- Numeric features tested: 12
- Numeric PSI >= major (0.25) in >=1 window: 0
- Numeric PSI >= minor (0.1) in >=1 window: 1
- Categorical/ID-like features tested: 13
- Categorical PSI >= major in >=1 window: 5
- Categorical PSI >= minor in >=1 window: 3
- Categorical JS divergence flagged (> 0.1): 0
- Note: Counts are triage signals against documented convention thresholds, not proof of meaningful drift. See the detailed CSVs for which features and windows are involved.

## P(Y) -- Label / Prior Drift

- Reference window fraud rate: 2.6335%

| window_id | fraud_rate | risk_ratio_vs_ref | p_value_vs_ref |
|---|---|---|---|
| 1 | 4.0681% | 1.545 | 0.00e+00 |
| 2 | 3.8399% | 1.458 | 0.00e+00 |
| 3 | 3.4545% | 1.312 | 0.00e+00 |

Note: A change in fraud rate is evidence of P(Y) drift only. It does not by itself establish concept drift.

## P(Y|X) -- Predefined Segment Evidence

- Segments evaluated: amount_bucket, product_cd, card_type, has_identity_info
- Segment x window combinations flagged (|relative change| > 30%): 29

| segment | value | window_id | fraud_rate | relative_change |
|---|---|---|---|---|
| amount_bucket | high_200-500 | 1 | 5.4791% | 58.3% |
| amount_bucket | low_<=50 | 1 | 4.4187% | 70.6% |
| amount_bucket | medium_50-200 | 1 | 3.5361% | 43.1% |
| amount_bucket | high_200-500 | 2 | 4.7096% | 36.1% |
| amount_bucket | low_<=50 | 2 | 4.4405% | 71.4% |
| amount_bucket | very_high_>500 | 2 | 6.0842% | 128.5% |
| amount_bucket | low_<=50 | 3 | 3.9577% | 52.8% |
| amount_bucket | very_high_>500 | 3 | 5.3109% | 99.5% |
| product_cd | C | 1 | 12.7627% | 48.6% |
| product_cd | H | 1 | 14.3830% | 622.0% |
| product_cd | R | 1 | 10.2781% | 796.0% |
| product_cd | S | 1 | 8.8925% | 184.2% |
| product_cd | C | 2 | 12.6493% | 47.3% |
| product_cd | H | 2 | 9.2971% | 366.7% |
| product_cd | R | 2 | 6.3660% | 455.0% |
| product_cd | S | 2 | 7.4864% | 139.3% |
| product_cd | C | 3 | 13.0155% | 51.5% |
| product_cd | H | 3 | 6.0270% | 202.6% |
| product_cd | R | 3 | 4.6578% | 306.1% |
| product_cd | S | 3 | 5.4754% | 75.0% |
| card_type | credit | 1 | 9.1722% | 141.2% |
| card_type | missing | 1 | 0.0000% | -100.0% |
| card_type | credit | 2 | 8.5175% | 124.0% |
| card_type | missing | 2 | 2.6862% | -90.6% |
| card_type | credit | 3 | 6.6677% | 75.4% |
| card_type | missing | 3 | 2.0188% | -92.9% |
| has_identity_info | True | 1 | 12.5363% | 249.6% |
| has_identity_info | True | 2 | 11.1916% | 212.1% |
| has_identity_info | True | 3 | 9.2869% | 159.0% |

Note: Segment-level fraud-rate shifts are hypothesis-generating evidence for concept drift, not proof. No retraining decision should be based on this Stage 1 script.

## Missingness Drift

- Feature x window combinations flagged (|delta| > 5%): 21

## Limitations

- This is a viability check, not a production drift-monitoring result.
- P(X) results cover a pre-registered subset of features, not all ~394 raw columns; the anonymized V-columns are excluded from the interpretable feature contract and were not individually tested.
- The 'new_device' example segment from the project spec is not implemented: IEEE-CIS has no persistent entity key, so 'new' cannot be defined without an identity-resolution heuristic that is out of scope here. 'has_identity_info' is used as a structurally related substitute.
- Identity-based segments only cover rows present in train_identity.csv; check identity coverage in the profile output before trusting has_identity_info-based results.
- P-values are reported for context only; given the dataset size, statistically significant p-values are expected even for small, practically unimportant effects. Effect sizes (PSI, JS, KS statistic, risk ratio) are the primary evidence.
- Equal-count (quantile) windows were used instead of equal-duration calendar windows, to preserve statistical power per window given fraud is a minority class. Window durations are therefore uneven -- see temporal_windows for actual day ranges.
- Categorical 'n_comp_categories_not_in_reference_topk' counts values outside the reference window's top-K categories, not strictly values never seen in the reference window at all.
