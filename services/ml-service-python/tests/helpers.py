import importlib.util
import random
import sys
from pathlib import Path

import numpy as np

from features.csv_loader import TRAIN, VALIDATION, Row
from features.offline_builder import FREQ_FIELDS, PLACEHOLDERS, FrozenTable

REPO = Path(__file__).resolve().parents[3]
MIRROR_PATH = (REPO / "services" / "feature-engine-cpp" / "experiments" / "amount_zscore" / "reference"
               / "feature_reference_engine.py")
TRAIN_BASE = 86_400
VALIDATION_BASE = 7_306_535


def load_mirror():
    name = "feature_reference_engine_under_test"
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, MIRROR_PATH)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def make_row(i, tid, dt, amt, card1=1, card2=100, card3=150, card5=200, addr1=300, addr2=87,
             card4="visa", identity=False):
    split = TRAIN if dt < VALIDATION_BASE else VALIDATION
    return Row(i, str(tid), dt, amt, card1, card2, card3, card5, addr1, addr2, card4, identity, split)


def synthetic_rows(seed=7, n_train=1100, n_val=400):
    """Rows with many equal-TransactionDT ties, a hot entity (> 500 priors), nulls, constant-amount
    entities, and TransactionIDs that do NOT follow dt order. Returned in (dt, numeric id) order."""
    rnd = random.Random(seed)
    entities = [(c1, rnd.choice([None, 111, 222, 333]), rnd.choice([None, 150, 185]),
                 rnd.choice([None, 226, 224]), rnd.choice([None, 315, 325, 299]))
                for c1 in range(1000, 1030)]
    hot = (1, 100, 150, 200, 300)
    const_amount_entity = (2, 100, 150, 200, 300)
    ids = rnd.sample(range(2_990_000, 3_990_000), n_train + n_val)
    rows = []

    def add(i, dt, ent, amt, split_dt):
        card1, card2, card3, card5, addr1 = ent
        rows.append(make_row(i, ids[i], dt, amt, card1, card2, card3, card5, addr1,
                             rnd.choice([None, 87, 60]), rnd.choice([None, "visa", "mastercard", "discover"]),
                             rnd.random() < 0.3))

    dts = sorted(TRAIN_BASE + rnd.randrange(0, 40_000) // 7 * 7 for _ in range(n_train))
    for i, dt in enumerate(dts):
        ent = hot if i % 2 == 0 else const_amount_entity if i % 17 == 1 else rnd.choice(entities)
        amt = 50.0 if ent == const_amount_entity else round(rnd.choice([rnd.uniform(1, 80), rnd.uniform(80, 900),
                                                                          rnd.uniform(0.01, 3)]), 2)
        add(i, dt, ent, amt, TRAIN)
    vdts = sorted(VALIDATION_BASE + rnd.randrange(0, 30_000) // 5 * 5 for _ in range(n_val))
    for k, dt in enumerate(vdts):
        ent = hot if k % 4 == 0 else rnd.choice(entities)
        add(n_train + k, dt, ent, round(rnd.uniform(1, 600), 2), VALIDATION)
    rows.sort(key=lambda r: (r.transaction_dt, len(r.transaction_id), r.transaction_id))
    return rows


def frozen_table_from(rows, alpha=1.0):
    train = [r for r in rows if r.split == TRAIN]
    counts = {f: {} for f in FREQ_FIELDS}
    for r in train:
        for f in FREQ_FIELDS:
            v = getattr(r, f)
            v = PLACEHOLDERS[f] if v is None else v
            counts[f][v] = counts[f].get(v, 0) + 1
    return FrozenTable.from_counts("test-table", len(train), alpha, counts)


def bits(a):
    """uint64 view of float64 values: equality of bits, including sign of zero and NaN payload."""
    return np.asarray(a, dtype="<f8").view(np.uint64)


def assert_columns_identical(m1, m2, count=None):
    n = len(m1) if count is None else count
    for name, arr in m1.columns.items():
        a, b = arr[:n], m2.columns[name][:n]
        if a.dtype == np.float64:
            assert np.array_equal(bits(a), bits(b)), name
        elif a.dtype == object:
            assert list(a) == list(b), name
        else:
            assert np.array_equal(a, b), name
