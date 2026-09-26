"""
Stage 2 — Frequency-Encoding Dataset Suitability Check
========================================================

Validates whether point-in-time smoothed-rate frequency encoding of
card1, card2, card3, card5, addr1, addr2 (feature contract §C, form/state
locked in revision 1.3) is empirically sound against the actual IEEE-CIS
dataset. This is a ONE-OFF EXPLORATION SCRIPT, not pipeline code — it does
not belong in the C++ engine, the Java gateway, or the Python inference
service. Nothing here is imported by application code.

WHAT THIS DOES NOT DO
----------------------
- Does not touch FINAL HOLDOUT (W3). It is split off and never loaded again.
- Does not fit anything on VALIDATION (W2) — VALIDATION is scored against
  the TRAIN-frozen table only, exactly as production would.
- Does not tune alpha against anything other than TRAIN/VALIDATION.
- Does not reopen the frozen-vs-online decision (locked, feature contract
  §C) — this script assumes a frozen table and checks the *representation*
  (form), not the *state* mechanism.

REQUIRED INPUT
--------------
train_transaction.csv from the IEEE-CIS Fraud Detection dataset (Kaggle),
containing at minimum: TransactionID, TransactionDT, isFraud, card1, card2,
card3, card5, addr1, addr2.

USAGE
-----
    python freq_encoding_suitability_check.py --transaction-csv /path/to/train_transaction.csv \\
        --output-dir /path/to/output

Outputs a JSON report and a few CSV tables to --output-dir. Nothing here
prints fabricated numbers — if you run this without the real file, it will
fail loudly (FileNotFoundError), not produce placeholder output.
"""

import argparse
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.stats import ks_2samp
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score

FIELDS = ["card1", "card2", "card3", "card5", "addr1", "addr2"]
ALPHAS = [0, 0.5, 1, 5, 10]
RARE_COUNT_THRESHOLD = 5  # a category with <= this many TRAIN occurrences is "rare"
RANDOM_SEED = 42


# ---------------------------------------------------------------------------
# Temporal split — equal-count quantile windows, per locked methodology
# ("Windowing approach: equal-count quantile windows rather than calendar
# windows, to preserve statistical power for the minority fraud class").
# W0+W1 = TRAIN, W2 = VALIDATION, W3 = FINAL HOLDOUT.
# This script computes the split itself rather than assuming a specific
# TransactionDT cutoff, since this script has no access to Stage 1's
# original computed boundaries.
# ---------------------------------------------------------------------------
def temporal_quantile_split(df: pd.DataFrame, dt_col: str = "TransactionDT"):
    df = df.sort_values(dt_col, kind="mergesort").reset_index(drop=True)
    n = len(df)
    q = n // 4
    w0 = df.iloc[0:q]
    w1 = df.iloc[q : 2 * q]
    w2 = df.iloc[2 * q : 3 * q]
    w3 = df.iloc[3 * q :]  # FINAL HOLDOUT — returned only to report its size, never analyzed further
    train = pd.concat([w0, w1], ignore_index=True)
    validation = w2.reset_index(drop=True)
    holdout_size = len(w3)
    del w3  # explicit: FINAL HOLDOUT is not retained past this point
    return train, validation, holdout_size


# ---------------------------------------------------------------------------
# Locked Blocker #1 rule: per-field, position-specific missing-value
# placeholder. Applied identically here as it must be in Python/C++.
# ---------------------------------------------------------------------------
def apply_missing_placeholder(series: pd.Series, field_name: str) -> pd.Series:
    placeholder = f"__MISSING_{field_name.upper()}__"
    return series.astype("object").where(series.notna(), placeholder).astype(str)


# ---------------------------------------------------------------------------
# Frequency table fitting — TRAIN only, per locked feature contract §C.
# ---------------------------------------------------------------------------
def fit_frequency_table(train_series: pd.Series, alpha: float):
    counts = train_series.value_counts()
    n = len(train_series)
    k = counts.shape[0]

    def freq_lookup(value):
        c = counts.get(value, 0)
        return (c + alpha) / (n + alpha * k)

    unseen_value = alpha / (n + alpha * k)
    return counts, n, k, freq_lookup, unseen_value


# ---------------------------------------------------------------------------
# PSI (population stability index) on the encoded feature's own value
# distribution, TRAIN vs VALIDATION. This measures P(X) drift on the
# *engineered feature*, not the raw category — per methodology, this is
# NOT evidence of concept drift by itself and must not be treated as such.
# ---------------------------------------------------------------------------
def psi(expected: np.ndarray, actual: np.ndarray, bins: int = 10) -> float:
    edges = np.quantile(expected, np.linspace(0, 1, bins + 1))
    edges = np.unique(edges)
    if len(edges) < 3:
        return float("nan")  # degenerate — too little spread to bin meaningfully
    e_counts, _ = np.histogram(expected, bins=edges)
    a_counts, _ = np.histogram(actual, bins=edges)
    e_pct = np.clip(e_counts / max(e_counts.sum(), 1), 1e-6, None)
    a_pct = np.clip(a_counts / max(a_counts.sum(), 1), 1e-6, None)
    return float(np.sum((a_pct - e_pct) * np.log(a_pct / e_pct)))


def analyze_field(train: pd.DataFrame, validation: pd.DataFrame, field: str, report_alpha: float):
    train_vals = apply_missing_placeholder(train[field], field)
    val_vals = apply_missing_placeholder(validation[field], field)

    counts, n, k, freq_lookup, _ = fit_frequency_table(train_vals, report_alpha)

    # --- Cardinality ---
    singleton_count = int((counts == 1).sum())
    rare_count = int((counts <= RARE_COUNT_THRESHOLD).sum())
    cardinality = {
        "distinct_values_train": int(k),
        "train_rows": int(n),
        "singleton_category_count": singleton_count,
        "singleton_category_proportion_of_K": singleton_count / k if k else None,
        "rare_category_count": rare_count,
        "rare_category_proportion_of_K": rare_count / k if k else None,
        "count_distribution_percentiles": {
            str(p): float(np.percentile(counts.values, p)) for p in [1, 5, 25, 50, 75, 95, 99] # type: ignore
        },
        "count_min": int(counts.min()),
        "count_max": int(counts.max()),
    }

    # --- TRAIN vs VALIDATION: unseen categories ---
    train_vocab = set(counts.index)
    val_unique = val_vals.unique()
    unseen_values = [v for v in val_unique if v not in train_vocab]
    val_is_unseen = val_vals.isin(unseen_values)
    unseen_stats = {
        "distinct_validation_values": int(len(val_unique)),
        "distinct_unseen_in_train": int(len(unseen_values)),
        "validation_rows_total": int(len(val_vals)),
        "validation_rows_with_unseen_value": int(val_is_unseen.sum()),
        "validation_row_unseen_rate": float(val_is_unseen.mean()),
    }

    # --- alpha sensitivity ---
    alpha_sensitivity = {}
    for a in ALPHAS:
        _, n_a, k_a, lookup_a, unseen_val_a = fit_frequency_table(train_vals, a)
        train_freqs = train_vals.map(lookup_a).astype(float)
        val_freqs = val_vals.map(lookup_a).astype(float)
        alpha_sensitivity[str(a)] = {
            "unseen_category_value": float(unseen_val_a),
            "train_freq_std": float(train_freqs.std()),
            "train_freq_iqr": float(np.percentile(train_freqs, 75) - np.percentile(train_freqs, 25)),
            "validation_freq_std": float(val_freqs.std()),
            "psi_train_vs_validation": psi(train_freqs.values, val_freqs.values), # type: ignore
        }

    # --- drift inspection at the reporting alpha ---
    train_freqs_report = train_vals.map(freq_lookup).astype(float)
    val_freqs_report = val_vals.map(freq_lookup).astype(float)
    ks_stat, ks_p = ks_2samp(train_freqs_report, val_freqs_report)
    drift = {
        "alpha_used_for_this_block": report_alpha,
        "ks_statistic": float(ks_stat), # type: ignore
        "ks_p_value": float(ks_p), # type: ignore
        "psi": psi(train_freqs_report.values, val_freqs_report.values), # type: ignore
        "note": (
            "This is P(X) drift on the ENGINEERED FEATURE, evaluated for "
            "informational purposes only. It is not evidence of concept "
            "drift (P(Y|X)) and must not be used to select alpha."
        ),
    }

    return {
        "field": field,
        "cardinality": cardinality,
        "unseen_category_stats": unseen_stats,
        "alpha_sensitivity": alpha_sensitivity,
        "drift_inspection": drift,
        "train_freq_values_for_modeling": train_freqs_report,
        "validation_freq_values_for_modeling": val_freqs_report,
    }


def model_usefulness_check(train_features: pd.DataFrame, train_labels: pd.Series,
                            val_features: pd.DataFrame, val_labels: pd.Series):
    """
    Single, non-tuned baseline: logistic regression on the six frequency
    features only, class-balanced, no hyperparameter search. Purpose is
    feature-suitability signal, not model selection.
    """
    clf = LogisticRegression(class_weight="balanced", max_iter=1000, random_state=RANDOM_SEED)
    clf.fit(train_features, train_labels)
    val_pred = clf.predict_proba(val_features)[:, 1]

    pr_auc = average_precision_score(val_labels, val_pred)
    naive_baseline_pr_auc = float(val_labels.mean())  # PR-AUC of a random/constant classifier under imbalance

    return {
        "model": "LogisticRegression(class_weight='balanced'), 6 frequency features only, no tuning",
        "validation_pr_auc": float(pr_auc),
        "naive_baseline_pr_auc_positive_rate": naive_baseline_pr_auc,
        "lift_over_naive_baseline": float(pr_auc / naive_baseline_pr_auc) if naive_baseline_pr_auc else None,
    }


def classify_field(result: dict) -> str:
    """
    Deterministic classification per field, stated here so the rule is
    documented and auditable rather than an eyeballed judgment call.

    - unsuitable: >90% singleton categories (near-ID-like, frequency
      encoding degenerates to a near-constant floor for most rows), OR
      >50% of VALIDATION rows land on unseen categories (table doesn't
      generalize).
    - marginal: 50-90% singleton categories, OR 10-50% VALIDATION unseen
      rows, OR near-zero spread in TRAIN freq values (train_freq_std at
      alpha=1 below a fixed low-information threshold).
    - useful/well-behaved: none of the above triggers.

    This function does not know what "looks good" — it only applies the
    thresholds above. Fields aren't hand-picked after seeing results.
    """
    card = result["cardinality"]
    unseen = result["unseen_category_stats"]
    singleton_prop = card["singleton_category_proportion_of_K"] or 0
    unseen_row_rate = unseen["validation_row_unseen_rate"]
    spread_a1 = result["alpha_sensitivity"]["1"]["train_freq_std"]

    if singleton_prop > 0.90 or unseen_row_rate > 0.50:
        return "unsuitable"
    if singleton_prop > 0.50 or unseen_row_rate > 0.10 or spread_a1 < 1e-4:
        return "marginal"
    return "useful"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--transaction-csv", required=True, type=Path,
                         help="Path to IEEE-CIS train_transaction.csv")
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument("--report-alpha", type=float, default=1.0,
                         help="alpha used for the headline drift/model-usefulness sections (default 1.0)")
    args = parser.parse_args()

    if not args.transaction_csv.exists():
        print(f"ERROR: {args.transaction_csv} does not exist. This script requires the real "
              f"IEEE-CIS train_transaction.csv — it will not fabricate results.", file=sys.stderr)
        sys.exit(1)

    args.output_dir.mkdir(parents=True, exist_ok=True)

    usecols = ["TransactionID", "TransactionDT", "isFraud"] + FIELDS
    df = pd.read_csv(args.transaction_csv, usecols=usecols)

    train, validation, holdout_size = temporal_quantile_split(df)
    print(f"TRAIN rows: {len(train)} | VALIDATION rows: {len(validation)} | "
          f"FINAL HOLDOUT rows (excluded, not loaded further): {holdout_size}")

    report = {
        "dataset_rows_total": int(len(df)),
        "train_rows": int(len(train)),
        "validation_rows": int(len(validation)),
        "final_holdout_rows_excluded": int(holdout_size),
        "report_alpha": args.report_alpha,
        "fields": {},
    }

    train_feature_cols = {}
    val_feature_cols = {}

    for field in FIELDS:
        result = analyze_field(train, validation, field, args.report_alpha)
        train_feature_cols[f"freq_{field}"] = result.pop("train_freq_values_for_modeling")
        val_feature_cols[f"freq_{field}"] = result.pop("validation_freq_values_for_modeling")
        result["classification"] = classify_field(result)
        report["fields"][field] = result
        print(f"[{field}] classification={result['classification']} "
              f"K={result['cardinality']['distinct_values_train']} "
              f"singleton_prop={result['cardinality']['singleton_category_proportion_of_K']:.3f} "
              f"val_unseen_row_rate={result['unseen_category_stats']['validation_row_unseen_rate']:.4f}")

    train_features_df = pd.DataFrame(train_feature_cols)
    val_features_df = pd.DataFrame(val_feature_cols)
    report["model_usefulness"] = model_usefulness_check(
        train_features_df, train["isFraud"], val_features_df, validation["isFraud"]
    )

    # Overall recommendation is intentionally NOT computed here — that's a
    # judgment call over the per-field classifications and model result,
    # made by a human (or a follow-up review turn) reading this report, not
    # auto-decided by a threshold buried in a script.

    with open(args.output_dir / "frequency_encoding_suitability_report.json", "w") as f:
        json.dump(report, f, indent=2, default=str)

    # Per-field alpha sensitivity as a flat CSV for easy inspection
    rows = []
    for field, result in report["fields"].items():
        for a, stats in result["alpha_sensitivity"].items():
            rows.append({"field": field, "alpha": a, **stats})
    pd.DataFrame(rows).to_csv(args.output_dir / "alpha_sensitivity.csv", index=False)

    print(f"\nWrote report to {args.output_dir / 'frequency_encoding_suitability_report.json'}")
    print(f"Wrote alpha sensitivity table to {args.output_dir / 'alpha_sensitivity.csv'}")


if __name__ == "__main__":
    main()