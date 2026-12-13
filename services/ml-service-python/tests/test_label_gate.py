import csv
import json

import pytest

from features.label_gate import (LabelGateError, load_train_labels, load_validation_labels)

HEADER = ["TransactionID", "isFraud", "TransactionDT"]


def write(path, records):
    with open(path, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(HEADER)
        w.writerows(records)


@pytest.fixture
def csv_path(tmp_path):
    p = tmp_path / "t.csv"
    write(p, [["1", "0", "86400"], ["2", "1", "7306520"],
              ["3", "VALIDATION-GARBAGE", "7306535"],      # unreadable on purpose in the TRAIN-only call
              ["4", "1", "11246605"],
              ["5", "HOLDOUT-GARBAGE", "11246665"]])       # never readable by any call here
    return p


def test_train_labels_never_parse_validation_or_holdout_label_fields(csv_path):
    assert load_train_labels(csv_path) == {"1": 0, "2": 1}


def test_validation_labels_refused_without_gate_record(tmp_path, csv_path):
    with pytest.raises(LabelGateError):
        load_validation_labels(csv_path, gate_record_path=tmp_path / "missing.json")


@pytest.mark.parametrize("record", [
    {"gate": "stream_parity", "status": "passed"},                      # no ledger entry named
    {"gate": "stream_parity", "status": "waiver", "reason": "  "},      # empty reason
    {"gate": "stream_parity", "status": "pending"},
    {"gate": "something_else", "status": "passed", "ledger_entry": "x"},
    ["not", "an", "object"],
])
def test_validation_labels_refused_for_invalid_gate_records(tmp_path, csv_path, record):
    g = tmp_path / "gate.json"
    g.write_text(json.dumps(record), encoding="utf-8")
    with pytest.raises(LabelGateError):
        load_validation_labels(csv_path, gate_record_path=g)


def test_validation_labels_allowed_with_pass_or_waiver_and_still_never_holdout(tmp_path):
    p = tmp_path / "t.csv"
    write(p, [["1", "0", "86400"], ["3", "0", "7306535"], ["4", "1", "11246605"],
              ["5", "HOLDOUT-GARBAGE", "11246665"]])
    g = tmp_path / "gate.json"
    g.write_text(json.dumps({"gate": "stream_parity", "status": "passed", "ledger_entry": "run-001"}),
                 encoding="utf-8")
    assert load_validation_labels(p, gate_record_path=g) == {"3": 0, "4": 1}
    g.write_text(json.dumps({"gate": "stream_parity", "status": "waiver", "reason": "documented waiver"}),
                 encoding="utf-8")
    assert load_validation_labels(p, gate_record_path=g) == {"3": 0, "4": 1}
