import csv

import pytest

from features.csv_loader import (LoaderError, TRAIN, VALIDATION, load_identity_ids, load_rows, parse_amount,
                                 parse_integral, parse_transaction_id)

HEADER = ["TransactionID", "isFraud", "TransactionDT", "TransactionAmt", "ProductCD", "card1", "card2", "card3",
          "card4", "card5", "card6", "addr1", "addr2", "V1"]


def write(path, records):
    with open(path, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(HEADER)
        w.writerows(records)


def rec(tid, dt, amt="10.50", card1="1000", card2="111.0", card3="150.0", card4="visa", card5="226.0",
        addr1="315.0", addr2="87.0", y="garbage"):
    return [tid, y, dt, amt, "W", card1, card2, card3, card4, card5, "credit", addr1, addr2, "0.5"]


def test_parsers_match_java_csv_values():
    assert parse_integral("111.0", -9, 999) == 111
    assert parse_integral("-5", -9, 999) == -5
    for bad in ("111.5", "1e3", "", " 5", "NaN"):
        with pytest.raises(ValueError):
            parse_integral(bad, -(2 ** 31), 2 ** 31 - 1)
    assert parse_amount("59.0") == 59.0
    for bad in ("1e3", "", "nan", ".5", "5."):
        with pytest.raises(ValueError):
            parse_amount(bad)
    assert parse_transaction_id("0") == "0"
    for bad in ("007", "-1", "1.0", ""):
        with pytest.raises(ValueError):
            parse_transaction_id(bad)


def test_load_rows_splits_nulls_identity_and_never_touches_labels(tmp_path):
    p = tmp_path / "t.csv"
    write(p, [
        rec("3001", "86400"),
        rec("3002", "86400", card2="", addr2=""),
        rec("3003", "7306520", card4=""),
        rec("3004", "7306535"),
        rec("3005", "11246605"),
        # FINAL HOLDOUT-style rows: out of window, fields malformed on purpose -> never parsed, never retained
        rec("3006", "11246665", amt="not-a-number", card1=""),
        rec("3007", "15811131", amt="", y="1"),
    ])
    (tmp_path / "i.csv").write_text("TransactionID,id_01\n3002,1\n3005,2\n", encoding="utf-8")
    res = load_rows(p, load_identity_ids(tmp_path / "i.csv"))
    assert [r.transaction_id for r in res.rows] == ["3001", "3002", "3003", "3004", "3005"]
    assert res.total_records == 7 and res.outside_window == 2
    r2 = res.rows[1]
    assert r2.card2 is None and r2.addr2 is None and r2.identity_info_present
    assert res.rows[0].card2 == 111 and res.rows[0].split == TRAIN and not res.rows[0].identity_info_present
    assert res.rows[2].card4 is None
    assert res.rows[3].split == VALIDATION
    assert not hasattr(res.rows[0], "is_fraud")           # no label field exists on a loaded row
    assert "isFraud" not in res.rows[0].__slots__


def test_load_rows_refuses_to_open_holdout(tmp_path):
    p = tmp_path / "t.csv"
    write(p, [rec("1", "86400")])
    with pytest.raises(LoaderError):
        load_rows(p, set(), dt_max=11_246_665)


@pytest.mark.parametrize("bad", [
    dict(amt="12.5e0"), dict(card1=""), dict(card2="111.5"), dict(tid="0042"),
    dict(dt="7306530"),   # gap between TRAIN end (7306520) and VALIDATION start (7306535)
])
def test_load_rows_rejects_bad_in_window_rows(tmp_path, bad):
    tid = bad.pop("tid", "3001")
    dt = bad.pop("dt", "86400")
    p = tmp_path / "t.csv"
    write(p, [rec(tid, dt, **bad)])
    with pytest.raises(LoaderError):
        load_rows(p, set())


def test_load_rows_rejects_ragged_row_and_missing_column(tmp_path):
    p = tmp_path / "t.csv"
    p.write_text(",".join(HEADER) + "\n1,0,86400\n", encoding="utf-8")
    with pytest.raises(LoaderError):
        load_rows(p, set())
    q = tmp_path / "q.csv"
    q.write_text("TransactionID,TransactionDT\n1,86400\n", encoding="utf-8")
    with pytest.raises(LoaderError):
        load_rows(q, set())
