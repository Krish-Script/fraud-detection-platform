import re
from pathlib import Path

import numpy as np
import pytest

from features.model_input import Card4Encoder, build_model_frame
from features.offline_builder import build_features
from tests.helpers import REPO, frozen_table_from, synthetic_rows
from training.baseline import BASELINE_PARAMS, make_baseline_model

sklearn = pytest.importorskip("sklearn")


def _spec_table():
    text = (REPO / "docs" / "experiments" / "m6_baseline_spec.md").read_text(encoding="utf-8")
    section = text.split("## 6. Model", 1)[1].split("## 7.", 1)[0]
    rows = re.findall(r"^\| `([a-z_0-9]+)` \| (.+?) \|$", section, flags=re.M)
    return {k: v.split(" (unused")[0].strip() for k, v in rows}


def test_code_matches_spec_table_exactly():
    spec = _spec_table()
    assert set(spec) == set(BASELINE_PARAMS)
    for name, raw in spec.items():
        got = BASELINE_PARAMS[name]
        rendered = repr(got).replace("1e-07", "1e-07")
        assert raw.strip("`") == rendered or raw.strip("`") == str(got), (name, raw, rendered)


def test_baseline_fits_on_the_16_column_frame_and_is_deterministic():
    rows = synthetic_rows(n_train=400, n_val=100)
    m = build_features(rows, frozen_table_from(rows))
    train = ~m.columns["split_is_validation"]
    enc = Card4Encoder.fit(m.columns["card4"][train])
    X = build_model_frame(m, enc, rows=train)
    y = (np.random.default_rng(0).random(len(X)) < 0.1).astype(int)       # synthetic labels: smoke test only
    y[:5] = 1
    p1 = make_baseline_model().fit(X, y).predict_proba(X)[:, 1]
    p2 = make_baseline_model().fit(X, y).predict_proba(X)[:, 1]
    assert np.array_equal(p1, p2)
    model = make_baseline_model().fit(X, y)
    assert list(model.feature_names_in_) == list(X.columns) and len(X.columns) == 16
    for k, v in BASELINE_PARAMS.items():
        assert model.get_params()[k] == v
