"""Milestone 6 baseline model definition (docs/experiments/m6_baseline_spec.md, section 6).

Every parameter is explicit so the experiment record does not depend on library defaults.
"""
from __future__ import annotations

BASELINE_PARAMS = {
    "loss": "log_loss",
    "learning_rate": 0.1,
    "max_iter": 100,
    "max_leaf_nodes": 31,
    "max_depth": None,
    "min_samples_leaf": 20,
    "l2_regularization": 0.0,
    "max_features": 1.0,
    "max_bins": 255,
    "categorical_features": ["card4"],
    "interaction_cst": None,
    "monotonic_cst": None,
    "warm_start": False,
    "early_stopping": False,
    "scoring": "loss",
    "validation_fraction": 0.1,
    "n_iter_no_change": 10,
    "tol": 1e-07,
    "class_weight": None,
    "random_state": 42,
    "verbose": 0,
}


def make_baseline_model():
    from sklearn.ensemble import HistGradientBoostingClassifier

    return HistGradientBoostingClassifier(**BASELINE_PARAMS)
