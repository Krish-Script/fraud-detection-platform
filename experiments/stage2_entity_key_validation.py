"""
Stage 2 — Composite Entity-Key Feasibility Experiment
=======================================================

Evaluates the proposed pseudo-entity key `card1 + card2 + card3 + card5 +
addr1` against the real IEEE-CIS TRAIN/VALIDATION split: cardinality,
singleton rate, per-transaction point-in-time history availability (any /
within 1h / within 24h), and a descriptive fraud-rate comparison by prior
history. This is a ONE-OFF EXPLORATION SCRIPT — not pipeline code, not
imported by application code, does not implement any behavioral feature.

WHAT THIS DOES NOT DO
----------------------
- Does not touch FINAL HOLDOUT (W3). It is split off and never loaded again.
- Does not redesign the entity-key null-handling policy (locked, feature
  contract §D) — it is applied exactly as already specified.
- Does not decide window sizes for behavioral features — it only measures
  whether 1h/24h prior-history windows would have anything to work with.
- Does not draw a feasibility conclusion. It prints and writes numbers only.

POINT-IN-TIME METHOD
---------------------
TRAIN and VALIDATION are concatenated (each row tagged with its split
first) into one population and sorted by TransactionDT. For every row,
"history" is computed against the SAME entity's OTHER rows in this
population using strict inequality on TransactionDT (ties, i.e. identical
TransactionDT, are never counted as prior — verified via a searchsorted
side='left' construction, not a positional/rank shortcut). Because TRAIN
is, by construction of the temporal split, entirely earlier than
VALIDATION, this single combined computation automatically gives:
  - TRAIN rows: history drawn only from earlier TRAIN rows (VALIDATION rows
    cannot be earlier than any TRAIN row after a correct temporal split).
  - VALIDATION rows: history drawn from earlier TRAIN rows AND earlier
    VALIDATION rows, never later ones.
No row ever contributes to its own history. FINAL HOLDOUT is never part of
this population.

REQUIRED INPUT
--------------
train_transaction.csv from the IEEE-CIS Fraud Detection dataset, containing
at minimum: TransactionID, TransactionDT, isFraud, card1, card2, card3,
card5, addr1.

USAGE
-----
    python entity_key_feasibility_check.py --transaction-csv /path/to/train_transaction.csv \
        --output-dir /path/to/output
"""

import argparse
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ENTITY_FIELDS = ["card1", "card2", "card3", "card5", "addr1"]
SECONDS_1H = 3600
SECONDS_24H = 86400


# ---------------------------------------------------------------------------
# Temporal split — equal-count quantile windows, per locked methodology.
# W0+W1 = TRAIN, W2 = VALIDATION, W3 = FINAL HOLDOUT (excluded, never loaded
# again). Mirrors freq_encoding_suitability_check.py's split exactly.
# ---------------------------------------------------------------------------
def temporal_quantile_split(df: pd.DataFrame, dt_col: str = "TransactionDT"):
    df = df.sort_values(dt_col, kind="mergesort").reset_index(drop=True)
    n = len(df)
    q = n // 4
    w0 = df.iloc[0:q]
    w1 = df.iloc[q : 2 * q]
    w2 = df.iloc[2 * q : 3 * q]
    w3 = df.iloc[3 * q :]  # FINAL HOLDOUT — size reported only, never analyzed
    train = pd.concat([w0, w1], ignore_index=True)
    validation = w2.reset_index(drop=True)
    holdout_size = len(w3)
    del w3
    return train, validation, holdout_size


# ---------------------------------------------------------------------------
# Locked null-component placeholder rule (feature contract §D) — applied
# exactly as already specified, not redesigned here. Field-specific,
# position-specific tokens; no transaction dropped for a missing component.
# ---------------------------------------------------------------------------
def apply_missing_placeholder(series: pd.Series, field_name: str) -> pd.Series:
    placeholder = f"__MISSING_{field_name.upper()}__"
    return series.astype("object").where(series.notna(), placeholder).astype(str)


def build_entity_key(df: pd.DataFrame) -> pd.Series:
    parts = [apply_missing_placeholder(df[f], f) for f in ENTITY_FIELDS]
    key = parts[0]
    for p in parts[1:]:
        key = key.str.cat(p, sep="|")
    return key


# ---------------------------------------------------------------------------
# Point-in-time history computation. For every row, against its own entity
# group, strictly-prior TransactionDT only (ties excluded via side='left').
# ---------------------------------------------------------------------------
def compute_pit_history(df: pd.DataFrame) -> pd.DataFrame:
    df = df.reset_index(drop=True)
    n = len(df)
    dt_all = df["TransactionDT"].to_numpy()

    history_count = np.zeros(n, dtype=np.int64)
    had_any_prior = np.zeros(n, dtype=bool)
    had_prior_within_1h = np.zeros(n, dtype=bool)
    had_prior_within_24h = np.zeros(n, dtype=bool)

    for _, group_positions in df.groupby("entity_key", sort=False).indices.items():
        idx_arr = np.asarray(group_positions)
        dt = dt_all[idx_arr]
        order = np.argsort(dt, kind="mergesort")
        dt_sorted = dt[order]

        # Count of strictly-earlier entries for each (sorted) position.
        # side='left' places a value before any equal entries, so exact
        # TransactionDT ties correctly get history_count 0 relative to
        # each other (neither is "strictly earlier" than the other).
        strict_count = np.searchsorted(dt_sorted, dt_sorted, side="left")
        has_prior = strict_count > 0
        prior_pos = np.clip(strict_count - 1, 0, None)
        most_recent_prior_dt = np.where(has_prior, dt_sorted[prior_pos], np.nan)
        gap = dt_sorted - most_recent_prior_dt  # NaN where no prior, else >= 0

        within_1h = has_prior & (gap <= SECONDS_1H)
        within_24h = has_prior & (gap <= SECONDS_24H)

        orig_positions = idx_arr[order]
        history_count[orig_positions] = strict_count
        had_any_prior[orig_positions] = has_prior
        had_prior_within_1h[orig_positions] = within_1h
        had_prior_within_24h[orig_positions] = within_24h

    return pd.DataFrame(
        {
            "history_count": history_count,
            "had_any_prior": had_any_prior,
            "had_prior_within_1h": had_prior_within_1h,
            "had_prior_within_24h": had_prior_within_24h,
        },
        index=df.index,
    )


def cardinality_stats(entity_keys: pd.Series) -> dict:
    counts = entity_keys.value_counts()
    singleton = int((counts == 1).sum())
    k = counts.shape[0]
    return {
        "distinct_entities": int(k),
        "total_transactions": int(len(entity_keys)),
        "singleton_entity_count": singleton,
        "singleton_entity_proportion": (singleton / k) if k else None,
        "transactions_per_entity_percentiles": {
            str(p): float(np.percentile(counts.values, p)) for p in [1, 5, 25, 50, 75, 95, 99] # type: ignore
        },
        "transactions_per_entity_max": int(counts.max()) if k else None,
        "transactions_per_entity_mean": float(counts.mean()) if k else None,
    }


def prior_flag_rates(hist: pd.DataFrame) -> dict:
    n = len(hist)
    if n == 0:
        return {"any_prior_rate": None, "prior_within_1h_rate": None,
                "prior_within_24h_rate": None, "history_count_percentiles": None}
    return {
        "any_prior_rate": float(hist["had_any_prior"].mean()),
        "prior_within_1h_rate": float(hist["had_prior_within_1h"].mean()),
        "prior_within_24h_rate": float(hist["had_prior_within_24h"].mean()),
        "history_count_percentiles": {
            str(p): float(np.percentile(hist["history_count"].values, p)) # type: ignore
            for p in [1, 5, 25, 50, 75, 90, 95, 99]
        },
    }


def fraud_rate_by_history(hist: pd.DataFrame, is_fraud: pd.Series) -> dict:
    d = hist.copy()
    d["isFraud"] = is_fraud.to_numpy()
    overall_rate = float(d["isFraud"].mean()) if len(d) else None

    def rate_and_lift(mask: pd.Series) -> dict:
        subset = d.loc[mask, "isFraud"]
        n = int(len(subset))
        if n == 0:
            return {"n": 0, "fraud_rate": None, "lift_vs_split": None}
        rate = float(subset.mean())
        return {
            "n": n,
            "fraud_rate": rate,
            "lift_vs_split": (rate / overall_rate) if overall_rate else None,
        }

    return {
        "split_overall_fraud_rate": overall_rate,
        "with_any_prior": rate_and_lift(d["had_any_prior"]),
        "without_any_prior": rate_and_lift(~d["had_any_prior"]),
        "with_prior_within_1h": rate_and_lift(d["had_prior_within_1h"]),
        "with_prior_within_24h": rate_and_lift(d["had_prior_within_24h"]),
        "note": (
            "Descriptive only - not a causal or concept-drift claim. A "
            "difference here reflects, at most, correlation between prior "
            "entity activity and fraud in this dataset/window, consistent "
            "with the project's existing lift convention (segment rate / "
            "split rate), not a controlled comparison."
        ),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--transaction-csv", required=True, type=Path)
    parser.add_argument("--output-dir", required=True, type=Path)
    args = parser.parse_args()

    if not args.transaction_csv.exists():
        print(f"ERROR: {args.transaction_csv} does not exist. This script requires the real "
              f"IEEE-CIS train_transaction.csv — it will not fabricate results.", file=sys.stderr)
        sys.exit(1)

    args.output_dir.mkdir(parents=True, exist_ok=True)

    usecols = ["TransactionID", "TransactionDT", "isFraud"] + ENTITY_FIELDS
    df = pd.read_csv(args.transaction_csv, usecols=usecols)

    train, validation, holdout_size = temporal_quantile_split(df)
    print(f"TRAIN rows: {len(train)} | VALIDATION rows: {len(validation)} | "
          f"FINAL HOLDOUT rows (excluded, not loaded further): {holdout_size}")

    train = train.copy()
    validation = validation.copy()
    train["entity_key"] = build_entity_key(train)
    validation["entity_key"] = build_entity_key(validation)

    # Explicit split marker set BEFORE concatenation/re-sorting, so rows can
    # be correctly attributed back to TRAIN vs VALIDATION after the combined
    # population is sorted by TransactionDT for the history computation.
    train["split"] = "TRAIN"
    validation["split"] = "VALIDATION"

    combined = pd.concat([train, validation], ignore_index=True)
    combined = combined.sort_values("TransactionDT", kind="mergesort").reset_index(drop=True)
    combined_hist = compute_pit_history(combined)

    is_train = (combined["split"] == "TRAIN").to_numpy()
    is_val = (combined["split"] == "VALIDATION").to_numpy()

    report = {
        "train_rows": int(len(train)),
        "validation_rows": int(len(validation)),
        "final_holdout_rows_excluded": int(holdout_size),
        "entity_fields": ENTITY_FIELDS,
        "history_window_boundaries_seconds": {"within_1h": SECONDS_1H, "within_24h": SECONDS_24H},
        "cardinality": {
            "train": cardinality_stats(train["entity_key"]),
            "validation": cardinality_stats(validation["entity_key"]),
            "train_plus_validation_combined": cardinality_stats(combined["entity_key"]),
        },
        "point_in_time_history": {
            "train": prior_flag_rates(combined_hist.loc[is_train]),
            "validation": prior_flag_rates(combined_hist.loc[is_val]),
        },
        "fraud_rate_by_history": {
            "train": fraud_rate_by_history(combined_hist.loc[is_train].reset_index(drop=True),
                                            combined.loc[is_train, "isFraud"].reset_index(drop=True)),
            "validation": fraud_rate_by_history(combined_hist.loc[is_val].reset_index(drop=True),
                                                 combined.loc[is_val, "isFraud"].reset_index(drop=True)),
        },
    }

    print(f"[TRAIN] distinct entities={report['cardinality']['train']['distinct_entities']} "
          f"singleton_prop={report['cardinality']['train']['singleton_entity_proportion']:.4f} "
          f"any_prior_rate={report['point_in_time_history']['train']['any_prior_rate']:.4f}")
    print(f"[VALIDATION] distinct entities={report['cardinality']['validation']['distinct_entities']} "
          f"singleton_prop={report['cardinality']['validation']['singleton_entity_proportion']:.4f} "
          f"any_prior_rate={report['point_in_time_history']['validation']['any_prior_rate']:.4f}")

    with open(args.output_dir / "entity_key_feasibility_report.json", "w") as f:
        json.dump(report, f, indent=2, default=str)

    print(f"\nWrote report to {args.output_dir / 'entity_key_feasibility_report.json'}")


if __name__ == "__main__":
    main()