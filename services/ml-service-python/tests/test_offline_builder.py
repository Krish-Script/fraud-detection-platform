import math
from collections import Counter
from dataclasses import replace

import numpy as np
import pytest

from features.csv_loader import TRAIN, VALIDATION, LoaderError, order_rows
from features.offline_builder import (FREQ_FIELDS, PLACEHOLDERS, FrozenTable, build_features, zscore_profile_p)
from tests.helpers import (assert_columns_identical, bits, frozen_table_from, load_mirror, make_row,
                           synthetic_rows)

M = load_mirror()


@pytest.fixture(scope="module")
def rows():
    return synthetic_rows()


@pytest.fixture(scope="module")
def table(rows):
    return frozen_table_from(rows)


@pytest.fixture(scope="module")
def matrix(rows, table):
    return build_features(rows, table)


def _mirror_table(t: FrozenTable):
    mk = lambda f: M.FieldFrequencyTable(k=t.k[f], counts=dict(t.counts[f]))
    return M.FrequencyTable(frequency_table_version=t.version, n_train_rows=t.n_train_rows, alpha=t.alpha,
                            card1=mk("card1"), card2=mk("card2"), card3=mk("card3"), card5=mk("card5"),
                            addr1=mk("addr1"), addr2=mk("addr2"))


def test_fixture_exercises_the_hard_cases(rows):
    hot = [r for r in rows if (r.card1, r.card2, r.card3, r.card5, r.addr1) == (1, 100, 150, 200, 300)]
    assert len(hot) > 500                      # K_HIST cap is reached
    dts = Counter(r.transaction_dt for r in rows)
    assert max(dts.values()) > 1               # equal-TransactionDT ties exist
    assert any(r.card2 is None for r in rows)  # null placeholders are used


def test_bit_identical_to_mirror_M(rows, table, matrix):
    """Tier-1 for offline builders: D.1-D.3, entity-key flag, and frozen-table freq (VALIDATION rows)."""
    vectors = M.run_sequence(_mirror_table(table), [
        M.Transaction(r.transaction_id, r.transaction_dt, r.transaction_amt, r.card1, r.card2, r.card3,
                      r.card5, r.addr1, r.addr2) for r in rows])
    c = matrix.columns
    assert len(vectors) == len(matrix)
    saw_sufficient = saw_fallback = 0
    for p, v in enumerate(vectors):
        assert bits(c["amount_zscore_vs_entity_history"][p]) == bits(v.amount_zscore_vs_entity_history)
        assert bool(c["entity_amount_history_sufficient"][p]) == v.entity_amount_history_sufficient
        assert int(c["txn_count_1h"][p]) == v.txn_count_1h
        assert int(c["txn_count_24h"][p]) == v.txn_count_24h
        assert bool(c["entity_has_prior_txn"][p]) == v.entity_has_prior_txn
        assert int(c["time_since_entity_last_txn_seconds"][p]) == v.time_since_entity_last_txn_seconds
        assert bool(c["entity_key_has_missing_component"][p]) == v.entity_key_has_missing_component
        saw_sufficient += v.entity_amount_history_sufficient
        saw_fallback += not v.entity_amount_history_sufficient
        if rows[p].split == VALIDATION:
            for f in FREQ_FIELDS:
                if f == "addr2" and rows[p].addr2 is None:
                    continue  # mirror M is stale for a null addr2; see test_null_addr2_uses_placeholder_minus5
                assert bits(c[f"freq_{f}"][p]) == bits(getattr(v, f"freq_{f}")), (p, f)
    assert saw_sufficient > 100 and saw_fallback > 50


def test_train_expanding_count_matches_bruteforce_definition(rows, table, matrix):
    train = [r for r in rows if r.split == TRAIN]
    for p, r in enumerate(rows):
        if r.split != TRAIN:
            continue
        prior = [s for s in train if s.transaction_dt < r.transaction_dt]  # strict: ties and self excluded
        for f in FREQ_FIELDS:
            got = matrix.columns[f"freq_{f}"][p]
            if not prior:
                assert math.isnan(got)
                continue
            mapped = lambda x: PLACEHOLDERS[f] if getattr(x, f) is None else getattr(x, f)
            cnt = Counter(mapped(s) for s in prior)
            expect = (float(cnt.get(mapped(r), 0)) + table.alpha) / (float(len(prior)) + table.alpha * float(len(cnt)))
            assert bits(got) == bits(expect), (p, f)


def test_zero_prior_rule_applies_only_to_rows_sharing_the_earliest_train_dt(rows, matrix):
    first_dt = min(r.transaction_dt for r in rows)
    expected = [p for p, r in enumerate(rows) if r.transaction_dt == first_dt]
    nan_rows = [p for p in range(len(rows)) if all(math.isnan(matrix.columns[f"freq_{f}"][p]) for f in FREQ_FIELDS)]
    assert nan_rows == expected
    assert matrix.diagnostics["zero_prior_train_rows_nan_freq"] == len(expected)
    # Section D features are never NaN
    for name in ("amount_zscore_vs_entity_history", "time_since_entity_last_txn_seconds"):
        assert not np.isnan(matrix.columns[name].astype("float64")).any()
    # first rows: cold start values
    assert not matrix.columns["entity_has_prior_txn"][expected[0]]
    assert matrix.columns["time_since_entity_last_txn_seconds"][expected[0]] == -1
    assert bits(matrix.columns["amount_zscore_vs_entity_history"][expected[0]]) == bits(0.0)


def test_truncation_invariance_E4a(rows, table, matrix):
    for T in (rows[len(rows) // 3].transaction_dt, rows[-50].transaction_dt):
        kept = [r for r in rows if r.transaction_dt <= T]
        sub = build_features(kept, table)
        assert_columns_identical(matrix, sub, count=len(kept))


def test_tie_exclusion_E4b(rows, table, matrix):
    for p in (len(rows) // 4, len(rows) // 4 * 3):
        r = rows[p]
        for new_id in (int(rows[-1].transaction_id) + 7, 5):  # larger and smaller than every real id
            twin = replace(r, transaction_id=str(new_id), transaction_amt=r.transaction_amt * 3.0 + 1.0)
            ordered = order_rows(rows + [twin], "dt_id")
            m2 = build_features(ordered, table)
            q = [x.transaction_id for x in ordered].index(r.transaction_id)
            for name in matrix.columns:
                if name in ("transaction_amt",):
                    continue
                a, b = matrix.columns[name][p], m2.columns[name][q]
                if isinstance(a, (float, np.floating)):
                    assert bits(a) == bits(b), (p, name)
                else:
                    assert a == b, (p, name)


def test_profile_p_fallbacks_and_values():
    assert zscore_profile_p([], 1.0) == (0.0, False)
    assert zscore_profile_p([5.0], 1.0) == (0.0, False)
    assert zscore_profile_p([5.0, 5.0, 5.0], 9.0) == (0.0, False)        # exact min == max
    z, ok = zscore_profile_p([1.0, 3.0], 4.0)                           # mean 2, pop std 1
    assert ok and z == 2.0
    assert bits(zscore_profile_p([], 1.0)[0]) == bits(0.0)               # +0.0, not -0.0


def _entity_rows(dts, amts, ids):
    return [make_row(i, ids[i], 86_400 + d, a) for i, (d, a) in enumerate(zip(dts, amts))]


def test_cap_boundary_detection_and_explicit_order_key():
    table = FrozenTable.from_counts("t", 1, 1.0, {f: {0: 1} for f in FREQ_FIELDS})
    dts = [10, 30, 30, 40, 40, 50]                     # K=3: boundary splits the dt=30 group
    # amounts differ inside the tie group -> value-sensitive, and the id order decides which one is capped in
    asc = order_rows(_entity_rows(dts, [5.0, 100.0, 200.0, 7.0, 9.0, 8.0], [1, 2, 3, 4, 5, 6]), "dt_id")
    swp = order_rows(_entity_rows(dts, [5.0, 100.0, 200.0, 7.0, 9.0, 8.0], [1, 3, 2, 4, 5, 6]), "dt_id")
    m_asc, m_swp = build_features(asc, table, k_hist=3), build_features(swp, table, k_hist=3)
    assert m_asc.diagnostics["cap_boundary_rows_total"] == 1
    assert m_asc.diagnostics["cap_boundary_value_sensitive_total"] == 1
    assert m_asc.diagnostics["cap_boundary_value_sensitive_train"] == 1
    assert m_asc.diagnostics["cap_boundary_value_sensitive_validation"] == 0
    last = len(dts) - 1
    assert bits(m_asc.columns["amount_zscore_vs_entity_history"][last]) != bits(m_swp.columns["amount_zscore_vs_entity_history"][last])
    # equal amounts inside the tie group -> flagged but NOT value-sensitive, and the order key is irrelevant
    eq1 = order_rows(_entity_rows(dts, [5.0, 100.0, 100.0, 7.0, 9.0, 8.0], [1, 2, 3, 4, 5, 6]), "dt_id")
    eq2 = order_rows(_entity_rows(dts, [5.0, 100.0, 100.0, 7.0, 9.0, 8.0], [1, 3, 2, 4, 5, 6]), "dt_id")
    n1, n2 = build_features(eq1, table, k_hist=3), build_features(eq2, table, k_hist=3)
    assert n1.diagnostics["cap_boundary_rows_total"] == 1
    assert n1.diagnostics["cap_boundary_value_sensitive_total"] == 0
    assert bits(n1.columns["amount_zscore_vs_entity_history"][last]) == bits(n2.columns["amount_zscore_vs_entity_history"][last])


def test_order_rows_policies():
    a = make_row(1, 20, 86_500, 1.0)
    b = make_row(2, 9, 86_500, 1.0)
    assert [r.transaction_id for r in order_rows([a, b], "dt_id")] == ["9", "20"]   # numeric, not lexicographic
    assert [r.transaction_id for r in order_rows([a, b], "csv")] == ["20", "9"]
    with pytest.raises(LoaderError):
        order_rows([make_row(1, 1, 90_000, 1.0), make_row(2, 2, 86_500, 1.0)], "csv")
    with pytest.raises(LoaderError):
        order_rows([a, make_row(2, 20, 86_600, 1.0)], "dt_id")                        # duplicate id
    with pytest.raises(LoaderError):
        order_rows([a], "nonsense")


def test_builder_rejects_unordered_input(table):
    with pytest.raises(ValueError):
        build_features([make_row(1, 1, 90_000, 1.0), make_row(2, 2, 86_500, 1.0)], table)


def test_matrix_hash_is_stable_and_sensitive(rows, table, matrix):
    again = build_features(rows, table)
    assert again.sha256() == matrix.sha256()
    altered = list(rows)
    altered[10] = replace(altered[10], transaction_amt=altered[10].transaction_amt + 0.01)
    assert build_features(altered, table).sha256() != matrix.sha256()


def test_null_addr2_uses_placeholder_minus5(rows, table, matrix):
    """Contract section C (Revision 1.8) and the C++ engine map a null addr2 to the placeholder -5 and look it
    up in the table. The committed mirror M still treats a null addr2 as unseen (count 0), so it is NOT the
    reference for this one case. This test pins the contract/C++ behavior and records M's divergence."""
    checked = diverged = 0
    mirror = _mirror_table(table)
    enc = M.FrequencyEncodingFeature(M.FrequencyField.ADDR2)
    for p, r in enumerate(rows):
        if r.split != VALIDATION or r.addr2 is not None:
            continue
        expect = (float(table.counts["addr2"].get(-5, 0)) + table.alpha) / (float(table.n_train_rows) + table.alpha * float(table.k["addr2"]))
        assert bits(matrix.columns["freq_addr2"][p]) == bits(expect)
        checked += 1
        diverged += bits(enc.compute(mirror, None)) != bits(expect)
    assert checked > 20
    assert table.counts["addr2"].get(-5, 0) > 0
    assert diverged == checked  # documents the mirror divergence; delete this line when M is corrected


def test_window_boundaries_are_inclusive_and_ties_excluded_and_match_mirror():
    base = 86_400 + 100_000
    # priors at exactly 86400 / 3600 / 3601 / 86401 seconds before the query, plus an equal-dt tie
    dts = [base - 86_401, base - 86_400, base - 3_601, base - 3_600, base - 10, base, base]
    rows = [make_row(i, 10 + i, d, 10.0 + i) for i, d in enumerate(dts)] + [make_row(99, 99, base + 5, 1.0)]
    rows = order_rows(rows, "dt_id")
    table = FrozenTable.from_counts("t", 1, 1.0, {f: {0: 1} for f in FREQ_FIELDS})
    m = build_features(rows, table)
    q = [r.transaction_id for r in rows].index("99")
    # for the query at base+5: 1h window needs prior >= base+5-3600 -> base-10, base, base (3 rows); 24h also base-3601,
    # base-3600 (and base-86400+5 excludes base-86400, base-86401)
    assert m.columns["txn_count_1h"][q] == 3
    assert m.columns["txn_count_24h"][q] == 5
    # for the first tied row at dt=base, the equal-dt rows must not count
    first_tie = [i for i, r in enumerate(rows) if r.transaction_dt == base][0]
    assert m.columns["txn_count_1h"][first_tie] == 2      # base-3600 (exactly 3600 old, included) and base-10
    assert m.columns["txn_count_24h"][first_tie] == 4     # base-86400 (exactly 86400 old, included), base-3601, base-3600, base-10
    # every row agrees with the committed mirror M
    vec = M.run_sequence(_mirror_table(frozen_table_from(rows)), [
        M.Transaction(r.transaction_id, r.transaction_dt, r.transaction_amt, r.card1, r.card2, r.card3,
                      r.card5, r.addr1, r.addr2) for r in rows])
    for p, v in enumerate(vec):
        assert (int(m.columns["txn_count_1h"][p]), int(m.columns["txn_count_24h"][p])) == (v.txn_count_1h, v.txn_count_24h)
    # exact boundary: a prior exactly 86400 seconds before the query is included
    rows2 = order_rows([make_row(1, 1, base - 86_400, 1.0), make_row(2, 2, base, 1.0)], "dt_id")
    m2 = build_features(rows2, table)
    assert m2.columns["txn_count_24h"][1] == 1 and m2.columns["txn_count_1h"][1] == 0
    mirror = M.run_sequence(_mirror_table(frozen_table_from(rows2)), [
        M.Transaction(r.transaction_id, r.transaction_dt, r.transaction_amt, r.card1, r.card2, r.card3,
                      r.card5, r.addr1, r.addr2) for r in rows2])
    assert mirror[1].txn_count_24h == 1 and mirror[1].txn_count_1h == 0
