"""
Stage 1 -- Dataset Viability Experiment (IEEE-CIS)

Purpose
-------
Determine whether the real IEEE-CIS fraud dataset contains enough temporal
variation to justify the project's drift-monitoring / adaptive-retraining
methodology, BEFORE any pipeline code is built.

This script evaluates three distinct signals across temporal windows:
  P(X)    -- input/feature drift (label-free)
  P(Y)    -- fraud-prevalence / prior drift (uses isFraud, unmodified)
  P(Y|X)  -- supporting evidence for concept drift, via a small set of
             segments that were defined BEFORE any results were computed

This is a VIABILITY check, not a benchmark and not a drift detector for the
production system. It does not train a model, does not touch Kafka/Java/C++/
inference/retraining code, and does not inject synthetic drift.

Expected local layout
----------------------
data/raw/ieee-cis/train_transaction.csv
data/raw/ieee-cis/train_identity.csv        (optional; used for one segment)

experiments/stage1_dataset_viability/dataset_viability.py   <- this file
experiments/stage1_dataset_viability/results/                <- outputs

Design notes / assumptions (documented per project's "ambiguous -> choose
simplest defensible approach, document, proceed" rule)
----------------------------------------------------------------------------
1. TransactionDT is assumed to be elapsed SECONDS from an arbitrary reference
   point (per public IEEE-CIS documentation), not a calendar timestamp. The
   script sanity-checks this assumption against the actual max value and
   warns if it looks wrong; it never assumes a calendar date.
2. Temporal windows are EQUAL-COUNT (quantile) windows, not equal-duration
   calendar windows. Fraud is a rare class; equal-duration windows risk
   starving an early/late window of fraud cases, which would break the
   P(Y) and P(Y|X) analysis. Window day-ranges (uneven) are reported.
3. Reference window (window_id == 0, earliest in time) is the only window
   used to fit PSI bin edges / top-K categorical bins, to avoid leaking
   later-period distribution shape into the comparison.
4. Feature subset for P(X) is a pre-registered, documented list -- not all
   ~394 raw columns. The anonymized V-columns (PCA-derived, not individually
   interpretable) are excluded from this list by design; full-dataset
   missingness/cardinality/dtype profiling still covers ALL columns.
5. `new_device` (an example segment in the project spec) is NOT implemented:
   IEEE-CIS has no persistent entity key, so "new" cannot be defined without
   inventing an identity-resolution heuristic. `has_identity_info` (row has
   a matching entry in train_identity.csv) is used instead, as a
   structurally comparable, label-independent segment.
6. Effect sizes (PSI, JS divergence, KS statistic, risk ratio) are treated
   as primary evidence. P-values are reported for context only -- with
   ~590K rows, statistically significant p-values are expected even for
   practically negligible effects.
7. No randomness is used anywhere in this script (all splits are
   deterministic quantile cuts on real timestamps). RANDOM_SEED is recorded
   anyway for template consistency with later, stochastic experiments.

Outputs (all under experiments/stage1_dataset_viability/results/)
-------------------------------------------------------------------
  dataset_profile.json        full-column profiling (shape, dtypes,
                               missingness, capped cardinality) from a
                               single chunked streaming pass
  feature_drift_numeric.csv   PSI + KS per numeric feature per window
  feature_drift_categorical.csv  PSI + JS per categorical/ID-like feature
  missingness_drift.csv       missingness rate per feature per window
  label_drift.csv             P(Y): fraud rate, CI, z-test, risk ratio
  segment_drift.csv           P(Y|X) evidence: predefined segments
  experiment_config.json      full reproducibility record
  summary.json                machine-readable rollup + verdict signals
  summary.md                  human-readable summary
  run.log                     execution log
"""

import json
import logging
import math
import platform
import sys
import time
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
from scipy import stats

warnings.filterwarnings("ignore", category=FutureWarning)

# ---------------------------------------------------------------------------
# CONFIG
# ---------------------------------------------------------------------------

SCRIPT_VERSION = "1.0.0"
RANDOM_SEED = 42  # not used for any randomness in this script; recorded for
                   # template consistency with later, stochastic experiments

DATA_DIR = Path("data/raw/ieee-cis")
TRANSACTION_FILE = DATA_DIR / "train_transaction.csv"
IDENTITY_FILE = DATA_DIR / "train_identity.csv"

RESULTS_DIR = Path(__file__).resolve().parent / "results"

TARGET_COL = "isFraud"
TIME_COL = "TransactionDT"
ID_COL = "TransactionID"

N_WINDOWS = 4          # window 0 = reference / "training-like" period
REFERENCE_WINDOW = 0

PSI_BINS = 10           # decile-style bins, fit on reference window only
TOPK_CATEGORIES = 20    # for categorical / ID-like columns

# Effect-size interpretation bands. These are commonly cited monitoring
# conventions, NOT statistically derived truths -- used only to flag values
# for human review, never to auto-declare drift.
PSI_FLAG_MINOR = 0.10
PSI_FLAG_MAJOR = 0.25
JS_FLAG = 0.10  # JS divergence computed with log base 2 -> bounded [0, 1]

MISSINGNESS_FLAG_DELTA = 0.05          # abs. missing-rate delta vs reference
SEGMENT_RATE_FLAG_RELATIVE = 0.30      # relative fraud-rate change vs reference

ALPHA = 0.05  # nominal significance level, reported for context only

# Pre-registered feature subset for detailed P(X) drift analysis.
# Selection criteria (chosen BEFORE looking at any drift result):
#   1. Interpretable / non-anonymized -- excludes the ~339 V-columns, which
#      are PCA-derived and not individually meaningful.
#   2. Spans multiple schema families: amount, identity/card, address,
#      distance, email domain, engineered counts (C*), engineered
#      time-deltas (D*), match flags (M*).
#   3. C1,C2,C5,C13,C14 and D1,D4,D10,D15 are an index-spread sample across
#      each engineered family (rather than all 14 C- and 15 D-columns), to
#      keep the pre-registered feature set a defensible fixed size and avoid
#      multiple-comparison bloat, while still covering low- and high-index
#      members of each family.
NUMERIC_FEATURES = [
    "TransactionAmt",
    "C1", "C2", "C5", "C13", "C14",
    "D1", "D4", "D10", "D15",
    "dist1", "dist2",
]
CATEGORICAL_FEATURES = [
    "ProductCD", "card4", "card6",
    "P_emaildomain", "R_emaildomain",
    "M4", "M6",
]
# Numeric-typed but conceptually categorical/ID-like -> top-K + "other" binning
ID_LIKE_CATEGORICAL_FEATURES = [
    "card1", "card2", "card3", "card5", "addr1", "addr2",
]

ALL_SELECTED_FEATURES = (
    NUMERIC_FEATURES + CATEGORICAL_FEATURES + ID_LIKE_CATEGORICAL_FEATURES
)

# ---------------------------------------------------------------------------
# PREDEFINED SEGMENTS -- fixed BEFORE any result is computed
# ---------------------------------------------------------------------------
AMOUNT_BUCKET_EDGES = [0, 50, 200, 500, float("inf")]
AMOUNT_BUCKET_LABELS = ["low_<=50", "medium_50-200", "high_200-500", "very_high_>500"]

SEGMENT_DEFINITIONS = {
    "amount_bucket": (
        "TransactionAmt bucketed into fixed, pre-defined ranges "
        "(<=50, 50-200, 200-500, >500), independent of the observed data. "
        "Justification: amount extremes are a commonly cited fraud signal; "
        "this tests whether the amount-fraud relationship shifts over time."
    ),
    "product_cd": (
        "Raw ProductCD category (fixed schema categories). Justification: "
        "product category groups transactions by type/channel, a "
        "structural driver of differing fraud base rates."
    ),
    "card_type": (
        "Raw card6 category (credit/debit/other; fixed schema categories). "
        "Justification: credit vs. debit transactions commonly carry "
        "different fraud base rates."
    ),
    "has_identity_info": (
        "Boolean: TransactionID present in train_identity.csv. "
        "Substitutes for the 'new_device' example segment in the project "
        "spec, which cannot be defined without a persistent entity key that "
        "this dataset does not provide. Justification: proxy for whether "
        "additional device/verification data was captured for the "
        "transaction; a structural, label-independent split."
    ),
}


# ---------------------------------------------------------------------------
# LOGGING / IO HELPERS
# ---------------------------------------------------------------------------

def ensure_dirs():
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)


def setup_logging():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler(RESULTS_DIR / "run.log", mode="w"),
        ],
    )


# ---------------------------------------------------------------------------
# PROFILING (full column set, streamed -- one chunked pass, bounded memory)
# ---------------------------------------------------------------------------

def profile_dataset_chunked(path: Path, chunksize: int = 100_000, cardinality_cap: int = 1000):
    """Full-column profile (shape, dtypes, missingness, capped cardinality)
    via a single chunked pass. Avoids holding all ~394 columns in memory at
    once; the detailed drift analysis later loads only the selected subset.
    """
    reader = pd.read_csv(path, chunksize=chunksize, low_memory=False)
    total_rows = 0
    null_counts = None
    dtypes = None
    uniques = {}
    capped_cols = set()
    columns = None

    for chunk in reader:
        if columns is None:
            columns = chunk.columns.tolist()
            null_counts = pd.Series(0, index=columns, dtype="int64")
            dtypes = chunk.dtypes.astype(str).to_dict()
            uniques = {c: set() for c in columns}
        total_rows += len(chunk)
        null_counts = null_counts.add(chunk.isnull().sum(), fill_value=0)  # type: ignore
        for c in columns:
            if c in capped_cols:
                continue
            vals = chunk[c].dropna().unique()
            uniques[c].update(vals[:cardinality_cap])
            if len(uniques[c]) >= cardinality_cap:
                capped_cols.add(c)

    cardinality = {}
    for c in columns:# type: ignore
        if c in capped_cols:
            cardinality[c] = f">={cardinality_cap} (capped)"
        else:
            cardinality[c] = len(uniques[c])

    missing_rate = (null_counts / total_rows).to_dict() # type: ignore
    return {
        "n_rows": int(total_rows),
        "n_columns": len(columns),# type: ignore
        "columns": columns,
        "dtypes": dtypes,
        "missing_count": {k: int(v) for k, v in null_counts.astype(int).to_dict().items()},# type: ignore
        "missing_rate": {k: float(v) for k, v in missing_rate.items()},
        "cardinality": cardinality,
    }


# ---------------------------------------------------------------------------
# DETAILED LOAD (selected columns only)
# ---------------------------------------------------------------------------

def load_analysis_frame():
    header_cols = pd.read_csv(TRANSACTION_FILE, nrows=0).columns.tolist()
    usecols = [ID_COL, TIME_COL, TARGET_COL] + ALL_SELECTED_FEATURES
    missing_expected = [c for c in usecols if c not in header_cols]
    if missing_expected:
        logging.warning(f"Expected columns not found in file, excluding: {missing_expected}")
        usecols = [c for c in usecols if c in header_cols]

    df = pd.read_csv(TRANSACTION_FILE, usecols=usecols)
    for c in df.select_dtypes(include=["float64"]).columns:
        df[c] = df[c].astype("float32")
    return df, missing_expected


def load_identity_ids():
    header_cols = pd.read_csv(IDENTITY_FILE, nrows=0).columns.tolist()
    if ID_COL not in header_cols:
        raise ValueError(f"'{ID_COL}' not found in {IDENTITY_FILE}")
    ids = pd.read_csv(IDENTITY_FILE, usecols=[ID_COL])[ID_COL]
    return set(ids.tolist())


# ---------------------------------------------------------------------------
# TEMPORAL WINDOWS
# ---------------------------------------------------------------------------

def assign_windows(df: pd.DataFrame, n_windows: int = N_WINDOWS):
    df = df.sort_values(TIME_COL).reset_index(drop=True)
    window_id = pd.qcut(df[TIME_COL], q=n_windows, labels=False, duplicates="drop")
    df["window_id"] = window_id

    actual_n_windows = df["window_id"].nunique()
    if actual_n_windows < n_windows:
        logging.warning(
            f"Requested {n_windows} windows but only {actual_n_windows} distinct "
            f"windows were produced (tied TransactionDT values at quantile "
            f"boundaries). Proceeding with {actual_n_windows} windows."
        )

    boundaries = []
    for w in sorted(df["window_id"].unique()):
        sub = df[df["window_id"] == w]
        boundaries.append({
            "window_id": int(w),
            "n_rows": int(len(sub)),
            "dt_min": float(sub[TIME_COL].min()),
            "dt_max": float(sub[TIME_COL].max()),
            "elapsed_days_min": float(sub[TIME_COL].min() / 86400.0),
            "elapsed_days_max": float(sub[TIME_COL].max() / 86400.0),
        })

    dt_max_days = boundaries[-1]["elapsed_days_max"]
    if dt_max_days < 1:
        logging.warning(
            "TransactionDT max, interpreted as seconds, spans under 1 day. "
            "The 'TransactionDT is in seconds' assumption may not hold for "
            "this file -- verify the raw min/max manually before trusting "
            "the window boundaries."
        )

    return df, boundaries


# ---------------------------------------------------------------------------
# P(X): NUMERIC DRIFT -- PSI + KS
# ---------------------------------------------------------------------------

def psi_numeric(ref: pd.Series, comp: pd.Series, bins: int = PSI_BINS):
    ref = ref.dropna()
    comp = comp.dropna()
    if len(ref) == 0 or len(comp) == 0:
        return None
    quantiles = np.linspace(0, 1, bins + 1)
    edges = np.unique(np.quantile(ref, quantiles))
    if len(edges) < 3:
        return None  # reference distribution too degenerate to bin meaningfully
    edges = edges.astype(float)
    edges[0] = -np.inf
    edges[-1] = np.inf
    ref_counts, _ = np.histogram(ref, bins=edges)
    comp_counts, _ = np.histogram(comp, bins=edges)
    ref_pct = np.clip(ref_counts / max(ref_counts.sum(), 1), 1e-6, None)
    comp_pct = np.clip(comp_counts / max(comp_counts.sum(), 1), 1e-6, None)
    psi = float(np.sum((comp_pct - ref_pct) * np.log(comp_pct / ref_pct)))
    return psi


def ks_numeric(ref: pd.Series, comp: pd.Series):
    ref = ref.dropna()
    comp = comp.dropna()
    if len(ref) < 2 or len(comp) < 2:
        return None
    stat_, p = stats.ks_2samp(ref, comp)
    return {"ks_statistic": float(stat_), "p_value": float(p)}# type: ignore


def _psi_flag(psi):
    if psi is None:
        return None
    if psi >= PSI_FLAG_MAJOR:
        return "major"
    if psi >= PSI_FLAG_MINOR:
        return "minor"
    return "none"


# ---------------------------------------------------------------------------
# P(X): CATEGORICAL / ID-LIKE DRIFT -- PSI + JS (top-K fit on reference only)
# ---------------------------------------------------------------------------

def fit_categorical_bins(ref_series: pd.Series, top_k: int = TOPK_CATEGORIES):
    counts = ref_series.dropna().value_counts()
    return counts.index[:top_k].tolist()


def categorical_distribution(series_nonnull: pd.Series, top_categories):
    s = series_nonnull.where(series_nonnull.isin(top_categories), other="__OTHER__")
    return s.value_counts(normalize=True)


def js_divergence(p_dist: pd.Series, q_dist: pd.Series):
    # sort by str(value): categorical/ID-like columns can mix numeric IDs
    # with the injected "__OTHER__" string bucket, which plain sorted()
    # cannot compare directly
    categories = sorted(set(p_dist.index) | set(q_dist.index), key=str)
    p = np.array([p_dist.get(c, 0.0) for c in categories], dtype=float)
    q = np.array([q_dist.get(c, 0.0) for c in categories], dtype=float)
    if p.sum() > 0:
        p = p / p.sum()
    if q.sum() > 0:
        q = q / q.sum()
    m = 0.5 * (p + q)

    def kl(a, b):
        mask = a > 0
        return float(np.sum(a[mask] * np.log2(a[mask] / b[mask])))

    return float(0.5 * kl(p, m) + 0.5 * kl(q, m))


def psi_categorical(p_dist: pd.Series, q_dist: pd.Series):
    categories = sorted(set(p_dist.index) | set(q_dist.index), key=str)
    psi = 0.0
    for c in categories:
        p = max(p_dist.get(c, 0.0), 1e-6)
        q = max(q_dist.get(c, 0.0), 1e-6)
        psi += (q - p) * math.log(q / p)
    return float(psi)


# ---------------------------------------------------------------------------
# MISSINGNESS DRIFT (kept separate from observed-value distribution drift)
# ---------------------------------------------------------------------------

def missingness_by_window(df: pd.DataFrame, feature: str):
    out = []
    for w, sub in df.groupby("window_id"):
        rate = float(sub[feature].isnull().mean())
        out.append({"window_id": int(w), "missing_rate": rate, "n": int(len(sub))})# type: ignore
    return out


# ---------------------------------------------------------------------------
# P(Y): LABEL / PRIOR DRIFT
# ---------------------------------------------------------------------------

def wilson_ci(k: int, n: int, z: float = 1.959963985):
    if n == 0:
        return None, None
    phat = k / n
    denom = 1 + z * z / n
    center = (phat + z * z / (2 * n)) / denom
    margin = (z * math.sqrt((phat * (1 - phat) + z * z / (4 * n)) / n)) / denom
    return center - margin, center + margin


def two_proportion_ztest(k1: int, n1: int, k2: int, n2: int):
    if n1 == 0 or n2 == 0:
        return None, None
    p1, p2 = k1 / n1, k2 / n2
    p_pool = (k1 + k2) / (n1 + n2)
    se = math.sqrt(p_pool * (1 - p_pool) * (1 / n1 + 1 / n2))
    if se == 0:
        return None, None
    z = (p2 - p1) / se
    p_value = 2 * (1 - stats.norm.cdf(abs(z)))
    return float(z), float(p_value)


def label_drift(df: pd.DataFrame):
    results = []
    ref = df[df["window_id"] == REFERENCE_WINDOW]
    k_ref, n_ref = int(ref[TARGET_COL].sum()), len(ref)
    ref_rate = k_ref / n_ref if n_ref else None

    for w, sub in df.groupby("window_id"):
        k, n = int(sub[TARGET_COL].sum()), len(sub)
        rate = k / n if n else None
        lo, hi = wilson_ci(k, n)
        if w == REFERENCE_WINDOW:
            z, p = None, None
        else:
            z, p = two_proportion_ztest(k_ref, n_ref, k, n)
        risk_ratio = (rate / ref_rate) if ref_rate else None # type: ignore
        risk_diff = (rate - ref_rate) if (rate is not None and ref_rate is not None) else None
        results.append({
            "window_id": int(w), "n": n, "n_fraud": k, "fraud_rate": rate, # type: ignore
            "ci_95_low": lo, "ci_95_high": hi,
            "z_stat_vs_reference": z, "p_value_vs_reference": p,
            "risk_ratio_vs_reference": risk_ratio,
            "risk_diff_vs_reference": risk_diff,
        })
    return results


# ---------------------------------------------------------------------------
# P(Y|X): PREDEFINED SEGMENT EVIDENCE
# ---------------------------------------------------------------------------

def build_segments(df: pd.DataFrame, identity_ids: set):
    segments = {}
    if "TransactionAmt" in df.columns:
        bucketed = pd.cut(
            df["TransactionAmt"], bins=AMOUNT_BUCKET_EDGES,
            labels=AMOUNT_BUCKET_LABELS, right=True, include_lowest=True,
        )
        segments["amount_bucket"] = bucketed.astype(object).fillna("missing")
    if "ProductCD" in df.columns:
        segments["product_cd"] = df["ProductCD"].astype(object).fillna("missing")
    if "card6" in df.columns:
        segments["card_type"] = df["card6"].astype(object).fillna("missing")
    segments["has_identity_info"] = df[ID_COL].isin(identity_ids)
    return segments


def segment_drift(df: pd.DataFrame, segments: dict):
    results = []
    for seg_name, seg_series in segments.items():
        tmp = df[["window_id", TARGET_COL]].copy()
        tmp["segment_value"] = seg_series.values
        for (w, val), sub in tmp.groupby(["window_id", "segment_value"]):
            n = len(sub)
            k = int(sub[TARGET_COL].sum())
            window_total = int((df["window_id"] == w).sum())
            results.append({
                "segment": seg_name,
                "segment_value": str(val),
                "window_id": int(w),
                "n": n,
                "n_fraud": k,
                "fraud_rate": (k / n) if n else None,
                "population_share": (n / window_total) if window_total else None,
            })
    return pd.DataFrame(results)


def annotate_segment_relative_change(segment_df: pd.DataFrame):
    segment_df = segment_df.copy()
    segment_df["relative_change_vs_reference"] = None
    segment_df["flagged"] = False

    for (seg, val), group in segment_df.groupby(["segment", "segment_value"]):
        ref_rows = group[group["window_id"] == REFERENCE_WINDOW]
        if ref_rows.empty:
            continue
        ref_rate = ref_rows.iloc[0]["fraud_rate"]
        if not ref_rate:
            continue
        for idx, row in group.iterrows():
            if row["window_id"] == REFERENCE_WINDOW or row["fraud_rate"] is None:
                continue
            rel = (row["fraud_rate"] - ref_rate) / ref_rate
            segment_df.loc[idx, "relative_change_vs_reference"] = rel # type: ignore
            segment_df.loc[idx, "flagged"] = abs(rel) > SEGMENT_RATE_FLAG_RELATIVE # type: ignore

    return segment_df


# ---------------------------------------------------------------------------
# SUMMARY
# ---------------------------------------------------------------------------

def build_summary(profile, window_boundaries, numeric_rows, categorical_rows,
                   missingness_rows, label_rows, segment_df):
    n_numeric_major = sum(1 for r in numeric_rows if r["psi_flag"] == "major")
    n_numeric_minor = sum(1 for r in numeric_rows if r["psi_flag"] == "minor")
    n_cat_major = sum(1 for r in categorical_rows if r["psi_flag"] == "major")
    n_cat_minor = sum(1 for r in categorical_rows if r["psi_flag"] == "minor")
    n_cat_js_flagged = sum(1 for r in categorical_rows if r.get("js_flag"))
    n_missing_flagged = sum(1 for r in missingness_rows if r["flagged"])

    ref_label_row = next(r for r in label_rows if r["window_id"] == REFERENCE_WINDOW)
    label_effect = [
        {
            "window_id": r["window_id"],
            "fraud_rate": r["fraud_rate"],
            "risk_ratio_vs_reference": r["risk_ratio_vs_reference"],
            "p_value_vs_reference": r["p_value_vs_reference"],
        }
        for r in label_rows if r["window_id"] != REFERENCE_WINDOW
    ]

    n_segments_flagged = int(segment_df["flagged"].sum()) if "flagged" in segment_df else 0
    flagged_detail = (
        segment_df[segment_df["flagged"] == True][
            ["segment", "segment_value", "window_id", "fraud_rate", "relative_change_vs_reference"]
        ].to_dict("records")
        if "flagged" in segment_df else []
    )

    return {
        "dataset": {
            "n_rows_full": profile["n_rows"],
            "n_columns_full": profile["n_columns"],
        },
        "temporal_windows": window_boundaries,
        "px_feature_drift": {
            "numeric_features_tested": len(NUMERIC_FEATURES),
            "numeric_psi_major_count": n_numeric_major,
            "numeric_psi_minor_count": n_numeric_minor,
            "categorical_features_tested": len(CATEGORICAL_FEATURES) + len(ID_LIKE_CATEGORICAL_FEATURES),
            "categorical_psi_major_count": n_cat_major,
            "categorical_psi_minor_count": n_cat_minor,
            "categorical_js_flagged_count": n_cat_js_flagged,
            "note": (
                "Counts are triage signals against documented convention "
                "thresholds, not proof of meaningful drift. See the detailed "
                "CSVs for which features and windows are involved."
            ),
        },
        "py_label_drift": {
            "reference_fraud_rate": ref_label_row["fraud_rate"],
            "per_window": label_effect,
            "note": (
                "A change in fraud rate is evidence of P(Y) drift only. It "
                "does not by itself establish concept drift."
            ),
        },
        "pyx_segment_evidence": {
            "segments_evaluated": list(SEGMENT_DEFINITIONS.keys()),
            "n_segment_window_combinations_flagged": n_segments_flagged,
            "flagged_detail": flagged_detail,
            "note": (
                "Segment-level fraud-rate shifts are hypothesis-generating "
                "evidence for concept drift, not proof. No retraining "
                "decision should be based on this Stage 1 script."
            ),
        },
        "missingness_drift": {
            "feature_window_combinations_flagged": n_missing_flagged,
        },
        "limitations": [
            "This is a viability check, not a production drift-monitoring result.",
            "P(X) results cover a pre-registered subset of features, not all "
            "~394 raw columns; the anonymized V-columns are excluded from the "
            "interpretable feature contract and were not individually tested.",
            "The 'new_device' example segment from the project spec is not "
            "implemented: IEEE-CIS has no persistent entity key, so 'new' "
            "cannot be defined without an identity-resolution heuristic that "
            "is out of scope here. 'has_identity_info' is used as a "
            "structurally related substitute.",
            "Identity-based segments only cover rows present in "
            "train_identity.csv; check identity coverage in the profile "
            "output before trusting has_identity_info-based results.",
            "P-values are reported for context only; given the dataset size, "
            "statistically significant p-values are expected even for small, "
            "practically unimportant effects. Effect sizes (PSI, JS, KS "
            "statistic, risk ratio) are the primary evidence.",
            "Equal-count (quantile) windows were used instead of "
            "equal-duration calendar windows, to preserve statistical power "
            "per window given fraud is a minority class. Window durations "
            "are therefore uneven -- see temporal_windows for actual day "
            "ranges.",
            "Categorical 'n_comp_categories_not_in_reference_topk' counts "
            "values outside the reference window's top-K categories, not "
            "strictly values never seen in the reference window at all.",
        ],
    }


def write_summary_md(summary: dict, path: Path):
    lines = ["# Stage 1 Dataset Viability -- Summary", ""]
    lines.append(f"Rows (full transaction file): {summary['dataset']['n_rows_full']:,}")
    lines.append(f"Columns (full transaction file): {summary['dataset']['n_columns_full']}")
    lines.append("")

    lines.append("## Temporal Windows")
    lines.append("")
    lines.append("| window_id | n_rows | elapsed_days_min | elapsed_days_max |")
    lines.append("|---|---|---|---|")
    for w in summary["temporal_windows"]:
        lines.append(
            f"| {w['window_id']} | {w['n_rows']:,} | "
            f"{w['elapsed_days_min']:.1f} | {w['elapsed_days_max']:.1f} |"
        )
    lines.append("")

    px = summary["px_feature_drift"]
    lines.append("## P(X) -- Feature Drift (triage counts, not proof)")
    lines.append("")
    lines.append(f"- Numeric features tested: {px['numeric_features_tested']}")
    lines.append(f"- Numeric PSI >= major ({PSI_FLAG_MAJOR}) in >=1 window: {px['numeric_psi_major_count']}")
    lines.append(f"- Numeric PSI >= minor ({PSI_FLAG_MINOR}) in >=1 window: {px['numeric_psi_minor_count']}")
    lines.append(f"- Categorical/ID-like features tested: {px['categorical_features_tested']}")
    lines.append(f"- Categorical PSI >= major in >=1 window: {px['categorical_psi_major_count']}")
    lines.append(f"- Categorical PSI >= minor in >=1 window: {px['categorical_psi_minor_count']}")
    lines.append(f"- Categorical JS divergence flagged (> {JS_FLAG}): {px['categorical_js_flagged_count']}")
    lines.append(f"- Note: {px['note']}")
    lines.append("")

    py = summary["py_label_drift"]
    lines.append("## P(Y) -- Label / Prior Drift")
    lines.append("")
    ref_rate = py["reference_fraud_rate"]
    lines.append(f"- Reference window fraud rate: {ref_rate:.4%}" if ref_rate is not None else "- Reference window fraud rate: NA")
    lines.append("")
    lines.append("| window_id | fraud_rate | risk_ratio_vs_ref | p_value_vs_ref |")
    lines.append("|---|---|---|---|")
    for r in py["per_window"]:
        fr = f"{r['fraud_rate']:.4%}" if r["fraud_rate"] is not None else "NA"
        rr = f"{r['risk_ratio_vs_reference']:.3f}" if r["risk_ratio_vs_reference"] is not None else "NA"
        pv = f"{r['p_value_vs_reference']:.2e}" if r["p_value_vs_reference"] is not None else "NA"
        lines.append(f"| {r['window_id']} | {fr} | {rr} | {pv} |")
    lines.append("")
    lines.append(f"Note: {py['note']}")
    lines.append("")

    pyx = summary["pyx_segment_evidence"]
    lines.append("## P(Y|X) -- Predefined Segment Evidence")
    lines.append("")
    lines.append(f"- Segments evaluated: {', '.join(pyx['segments_evaluated'])}")
    lines.append(
        f"- Segment x window combinations flagged "
        f"(|relative change| > {SEGMENT_RATE_FLAG_RELATIVE:.0%}): "
        f"{pyx['n_segment_window_combinations_flagged']}"
    )
    if pyx["flagged_detail"]:
        lines.append("")
        lines.append("| segment | value | window_id | fraud_rate | relative_change |")
        lines.append("|---|---|---|---|---|")
        for d in pyx["flagged_detail"]:
            rc = d["relative_change_vs_reference"]
            rc_str = f"{rc:.1%}" if rc is not None else "NA"
            fr = d["fraud_rate"]
            fr_str = f"{fr:.4%}" if fr is not None else "NA"
            lines.append(f"| {d['segment']} | {d['segment_value']} | {d['window_id']} | {fr_str} | {rc_str} |")
    lines.append("")
    lines.append(f"Note: {pyx['note']}")
    lines.append("")

    lines.append("## Missingness Drift")
    lines.append("")
    lines.append(
        f"- Feature x window combinations flagged "
        f"(|delta| > {MISSINGNESS_FLAG_DELTA:.0%}): "
        f"{summary['missingness_drift']['feature_window_combinations_flagged']}"
    )
    lines.append("")

    lines.append("## Limitations")
    lines.append("")
    for lim in summary["limitations"]:
        lines.append(f"- {lim}")
    lines.append("")

    path.write_text("\n".join(lines))


# ---------------------------------------------------------------------------
# MAIN
# ---------------------------------------------------------------------------

def main():
    t0 = time.time()
    ensure_dirs()
    setup_logging()
    logging.info("Stage 1 dataset viability experiment starting")

    if not TRANSACTION_FILE.exists():
        raise FileNotFoundError(f"Expected transaction file not found: {TRANSACTION_FILE}")
    identity_available = IDENTITY_FILE.exists()
    if not identity_available:
        logging.warning(
            f"Identity file not found: {IDENTITY_FILE}. "
            f"'has_identity_info' segment will treat all rows as False."
        )

    logging.info("Profiling full dataset (chunked pass over all columns)...")
    profile = profile_dataset_chunked(TRANSACTION_FILE)
    with open(RESULTS_DIR / "dataset_profile.json", "w") as f:
        json.dump(profile, f, indent=2, default=str)

    if TARGET_COL not in profile["columns"]:
        raise ValueError(f"Target column '{TARGET_COL}' not found in dataset columns.")
    if TIME_COL not in profile["columns"]:
        raise ValueError(f"Temporal column '{TIME_COL}' not found in dataset columns.")

    logging.info("Loading selected feature subset for detailed analysis...")
    df, missing_expected_cols = load_analysis_frame()
    identity_ids = load_identity_ids() if identity_available else set()

    df, window_boundaries = assign_windows(df, N_WINDOWS)
    actual_n_windows = len(window_boundaries)

    # ---- P(X): numeric ----
    logging.info("Computing numeric feature drift (PSI + KS)...")
    numeric_rows = []
    for feat in NUMERIC_FEATURES:
        if feat not in df.columns:
            continue
        ref_vals = df.loc[df["window_id"] == REFERENCE_WINDOW, feat]
        for w in sorted(df["window_id"].unique()):
            if w == REFERENCE_WINDOW:
                continue
            comp_vals = df.loc[df["window_id"] == w, feat]
            psi = psi_numeric(ref_vals, comp_vals) # type: ignore
            ks = ks_numeric(ref_vals, comp_vals) # type: ignore
            numeric_rows.append({
                "feature": feat, "feature_group": "numeric",
                "window_id": int(w), "psi": psi,
                "ks_statistic": ks["ks_statistic"] if ks else None,
                "ks_p_value": ks["p_value"] if ks else None,
                "n_ref_nonnull": int(ref_vals.dropna().shape[0]),
                "n_comp_nonnull": int(comp_vals.dropna().shape[0]), # type: ignore
                "psi_flag": _psi_flag(psi),
            })
    pd.DataFrame(numeric_rows).to_csv(RESULTS_DIR / "feature_drift_numeric.csv", index=False)

    # ---- P(X): categorical / ID-like ----
    logging.info("Computing categorical feature drift (PSI + JS)...")
    categorical_rows = []
    cat_features_all = [(f, "categorical") for f in CATEGORICAL_FEATURES] + \
                        [(f, "id_like_categorical") for f in ID_LIKE_CATEGORICAL_FEATURES]
    for feat, group in cat_features_all:
        if feat not in df.columns:
            continue
        ref_series = df.loc[df["window_id"] == REFERENCE_WINDOW, feat]
        top_categories = fit_categorical_bins(ref_series)
        ref_dist = categorical_distribution(ref_series.dropna(), top_categories)
        for w in sorted(df["window_id"].unique()):
            if w == REFERENCE_WINDOW:
                continue
            comp_series = df.loc[df["window_id"] == w, feat]
            comp_nonnull = comp_series.dropna() # type: ignore
            comp_dist = categorical_distribution(comp_nonnull, top_categories)
            psi_c = psi_categorical(ref_dist, comp_dist)
            js = js_divergence(ref_dist, comp_dist)
            n_unseen = int((~comp_nonnull.isin(top_categories)).sum())
            categorical_rows.append({
                "feature": feat, "feature_group": group,
                "window_id": int(w), "psi": psi_c, "js_divergence": js,
                "n_ref_nonnull": int(ref_series.dropna().shape[0]),
                "n_comp_nonnull": int(comp_nonnull.shape[0]),
                "n_comp_categories_not_in_reference_topk": n_unseen,
                "psi_flag": _psi_flag(psi_c),
                "js_flag": bool(js is not None and js > JS_FLAG),
            })
    pd.DataFrame(categorical_rows).to_csv(RESULTS_DIR / "feature_drift_categorical.csv", index=False)

    # ---- Missingness drift ----
    logging.info("Computing missingness drift...")
    missingness_rows = []
    for feat in ALL_SELECTED_FEATURES:
        if feat not in df.columns:
            continue
        by_window = missingness_by_window(df, feat)
        ref_rate = next(r["missing_rate"] for r in by_window if r["window_id"] == REFERENCE_WINDOW)
        for r in by_window:
            r = dict(r)
            r["feature"] = feat
            r["missing_rate_delta_vs_reference"] = r["missing_rate"] - ref_rate
            r["flagged"] = abs(r["missing_rate_delta_vs_reference"]) > MISSINGNESS_FLAG_DELTA
            missingness_rows.append(r)
    pd.DataFrame(missingness_rows).to_csv(RESULTS_DIR / "missingness_drift.csv", index=False)

    # ---- P(Y): label drift ----
    logging.info("Computing label drift...")
    label_rows = label_drift(df)
    pd.DataFrame(label_rows).to_csv(RESULTS_DIR / "label_drift.csv", index=False)

    # ---- P(Y|X): predefined segments ----
    logging.info("Computing predefined-segment evidence...")
    segments = build_segments(df, identity_ids)
    segment_df = segment_drift(df, segments)
    segment_df = annotate_segment_relative_change(segment_df)
    segment_df.to_csv(RESULTS_DIR / "segment_drift.csv", index=False)

    # ---- Reproducibility record ----
    config_record = {
        "script_version": SCRIPT_VERSION,
        "run_timestamp_utc": pd.Timestamp.now(tz="UTC").isoformat(),
        "random_seed": RANDOM_SEED,
        "python_version": platform.python_version(),
        "pandas_version": pd.__version__,
        "numpy_version": np.__version__,
        "scipy_version": __import__("scipy").__version__,
        "dataset_files": {
            "transaction_file": str(TRANSACTION_FILE),
            "identity_file": str(IDENTITY_FILE) if identity_available else None,
        },
        "n_rows_transaction_full": profile["n_rows"],
        "n_rows_analysis_frame": int(len(df)),
        "n_windows_requested": N_WINDOWS,
        "n_windows_actual": actual_n_windows,
        "reference_window": REFERENCE_WINDOW,
        "window_boundaries": window_boundaries,
        "numeric_features": NUMERIC_FEATURES,
        "categorical_features": CATEGORICAL_FEATURES,
        "id_like_categorical_features": ID_LIKE_CATEGORICAL_FEATURES,
        "excluded_expected_columns_not_found": missing_expected_cols,
        "segment_definitions": SEGMENT_DEFINITIONS,
        "psi_bins": PSI_BINS,
        "topk_categories": TOPK_CATEGORIES,
        "psi_flag_minor": PSI_FLAG_MINOR,
        "psi_flag_major": PSI_FLAG_MAJOR,
        "js_flag": JS_FLAG,
        "missingness_flag_delta": MISSINGNESS_FLAG_DELTA,
        "segment_rate_flag_relative": SEGMENT_RATE_FLAG_RELATIVE,
        "alpha_nominal": ALPHA,
        "runtime_seconds": None,
    }

    # ---- Summary ----
    logging.info("Building summary...")
    summary = build_summary(
        profile, window_boundaries, numeric_rows, categorical_rows,
        missingness_rows, label_rows, segment_df,
    )
    with open(RESULTS_DIR / "summary.json", "w") as f:
        json.dump(summary, f, indent=2, default=str)
    write_summary_md(summary, RESULTS_DIR / "summary.md")

    config_record["runtime_seconds"] = round(time.time() - t0, 1)
    with open(RESULTS_DIR / "experiment_config.json", "w") as f:
        json.dump(config_record, f, indent=2, default=str)

    logging.info(f"Done in {config_record['runtime_seconds']}s. Results in {RESULTS_DIR}")


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        logging.exception(f"Stage 1 experiment failed: {e}")
        sys.exit(1)
