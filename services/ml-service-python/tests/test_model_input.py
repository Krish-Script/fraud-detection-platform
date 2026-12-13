import numpy as np

from features.model_input import (BOOLEAN_INPUTS, FORBIDDEN_INPUTS, MODEL_INPUT_COLUMNS, Card4Encoder,
                                  build_model_frame)
from features.offline_builder import build_features
from tests.helpers import frozen_table_from, synthetic_rows


def test_card4_encoder_sorted_codes_null_and_unseen_to_nan():
    enc = Card4Encoder.fit(["visa", None, "discover", "mastercard", "visa"])
    assert enc.vocabulary == ("discover", "mastercard", "visa")
    out = enc.transform(["visa", None, "amex", "discover"])
    assert out[0] == 2.0 and out[3] == 0.0 and np.isnan(out[1]) and np.isnan(out[2])
    assert Card4Encoder.from_json(enc.to_json()) == enc
    assert enc.sha256() == Card4Encoder.from_json(enc.to_json()).sha256()
    # case and whitespace are NOT folded
    assert np.isnan(enc.transform(["Visa", " visa"])).all()


def test_model_frame_is_exactly_the_16_inputs_in_order():
    rows = synthetic_rows(n_train=120, n_val=40)
    m = build_features(rows, frozen_table_from(rows))
    enc = Card4Encoder.fit(m.columns["card4"][~m.columns["split_is_validation"]])
    frame = build_model_frame(m, enc)
    assert list(frame.columns) == list(MODEL_INPUT_COLUMNS) and len(MODEL_INPUT_COLUMNS) == 16
    assert not set(frame.columns) & set(FORBIDDEN_INPUTS)
    for b in BOOLEAN_INPUTS:
        assert set(frame[b].unique()) <= {0, 1}
    assert len(frame) == len(rows)
    train_only = build_model_frame(m, enc, rows=~m.columns["split_is_validation"])
    assert len(train_only) == sum(1 for r in rows if r.split == "TRAIN")
