import csv
import hashlib
import json
import os

import pytest

from features.label_gate import (PARITY_KIND, LabelGateError, load_train_labels, load_validation_labels)

HEADER = ["TransactionID", "isFraud", "TransactionDT"]
MATRIX = "ab" * 32


def write(path, records):
    with open(path, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(HEADER)
        w.writerows(records)


def lf_sha(path):
    return hashlib.sha256(path.read_bytes().replace(b"\r\n", b"\n")).hexdigest()


def make_gate(tmp_path, *, entry_doc=None, name="parity-r01", matrix=MATRIX, **gate_overrides):
    """Writes ledger/<name>.json and a gate record that points at it. Returns (gate_path, ledger_dir, entry_path)."""
    led = tmp_path / "ledger"
    led.mkdir(exist_ok=True)
    doc = {"kind": PARITY_KIND, "status": "passed", "matrix_sha256": matrix} if entry_doc is None else entry_doc
    entry = led / f"{name}.json"
    entry.write_text(json.dumps(doc), encoding="utf-8")
    gate = {"gate": "stream_parity", "status": "passed", "ledger_entry": name,
            "ledger_entry_sha256_lf": lf_sha(entry)}
    gate.update(gate_overrides)
    g = tmp_path / "gate.json"
    g.write_text(json.dumps(gate), encoding="utf-8")
    return g, led, entry


def load(csv_path, g, led, matrix=MATRIX):
    return load_validation_labels(csv_path, gate_record_path=g, ledger_dir=led, expected_matrix_sha256=matrix)


@pytest.fixture
def csv_path(tmp_path):
    p = tmp_path / "t.csv"
    write(p, [["1", "0", "86400"], ["2", "1", "7306520"],
              ["3", "VALIDATION-GARBAGE", "7306535"],      # unreadable on purpose in the TRAIN-only call
              ["4", "1", "11246605"],
              ["5", "HOLDOUT-GARBAGE", "11246665"]])       # never readable by any call here
    return p


@pytest.fixture
def val_csv(tmp_path):
    p = tmp_path / "v.csv"
    write(p, [["1", "0", "86400"], ["3", "0", "7306535"], ["4", "1", "11246605"],
              ["5", "HOLDOUT-GARBAGE", "11246665"]])
    return p


def test_train_labels_never_parse_validation_or_holdout_label_fields(csv_path):
    assert load_train_labels(csv_path) == {"1": 0, "2": 1}


def test_validation_labels_refused_without_gate_record(tmp_path, csv_path):
    with pytest.raises(LabelGateError):
        load(csv_path, tmp_path / "missing.json", tmp_path / "ledger")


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
        load(csv_path, g, tmp_path / "ledger")


def test_validation_labels_allowed_with_verified_pass_and_still_never_holdout(tmp_path, val_csv):
    g, led, _ = make_gate(tmp_path)
    assert load(val_csv, g, led) == {"3": 0, "4": 1}


def test_waiver_path_is_unchanged_and_needs_no_ledger_entry(tmp_path, val_csv):
    g = tmp_path / "gate.json"
    g.write_text(json.dumps({"gate": "stream_parity", "status": "waiver", "reason": "documented waiver"}),
                 encoding="utf-8")
    assert load(val_csv, g, tmp_path / "no-such-ledger-dir") == {"3": 0, "4": 1}


class Spy:
    def __init__(self, monkeypatch):
        from features import label_gate
        self.calls = []
        real = label_gate._read_labels

        def spy(*a):
            self.calls.append(a)
            return real(*a)
        monkeypatch.setattr(label_gate, "_read_labels", spy)


def test_missing_ledger_entry_refused(tmp_path, val_csv, monkeypatch):
    spy = Spy(monkeypatch)
    g, led, entry = make_gate(tmp_path)
    entry.unlink()
    with pytest.raises(LabelGateError, match="does not exist"):
        load(val_csv, g, led)
    assert spy.calls == []


def test_missing_ledger_dir_refused(tmp_path, val_csv):
    g, led, _ = make_gate(tmp_path)
    with pytest.raises(LabelGateError):
        load(val_csv, g, tmp_path / "elsewhere")


@pytest.mark.parametrize("doc,fragment", [
    ({"kind": "m6_baseline_fit", "status": "passed", "matrix_sha256": MATRIX}, "kind"),
    ({"status": "passed", "matrix_sha256": MATRIX}, "kind"),
    ({"kind": PARITY_KIND, "status": "failed", "matrix_sha256": MATRIX}, "status"),
    ({"kind": PARITY_KIND, "status": "PASSED", "matrix_sha256": MATRIX}, "status"),
    ({"kind": PARITY_KIND, "matrix_sha256": MATRIX}, "status"),
    ({"kind": PARITY_KIND, "status": "passed", "matrix_sha256": "cd" * 32}, "different matrix"),
    ({"kind": PARITY_KIND, "status": "passed"}, "different matrix"),
    (["list"], "kind"),
])
def test_wrong_entry_content_refused_and_no_label_read(tmp_path, val_csv, monkeypatch, doc, fragment):
    spy = Spy(monkeypatch)
    g, led, _ = make_gate(tmp_path, entry_doc=doc)
    with pytest.raises(LabelGateError, match=fragment):
        load(val_csv, g, led)
    assert spy.calls == []


def test_caller_supplied_matrix_hash_is_what_is_compared(tmp_path, val_csv):
    g, led, _ = make_gate(tmp_path)
    with pytest.raises(LabelGateError, match="different matrix"):
        load(val_csv, g, led, matrix="cd" * 32)
    with pytest.raises(LabelGateError, match="64"):
        load(val_csv, g, led, matrix="not-hex")
    assert load(val_csv, g, led, matrix=MATRIX.upper()) == {"3": 0, "4": 1}  # case-insensitive input


def test_tampered_entry_refused(tmp_path, val_csv, monkeypatch):
    spy = Spy(monkeypatch)
    g, led, entry = make_gate(tmp_path)
    entry.write_text(json.dumps({"kind": PARITY_KIND, "status": "passed", "matrix_sha256": MATRIX,
                                 "extra": "edited after the gate was written"}), encoding="utf-8")
    with pytest.raises(LabelGateError, match="altered"):
        load(val_csv, g, led)
    assert spy.calls == []


def test_entry_hash_is_lf_normalized_so_a_crlf_checkout_still_verifies(tmp_path, val_csv):
    g, led, entry = make_gate(tmp_path)
    lf_bytes = entry.read_bytes() + b"\n"
    entry.write_bytes(lf_bytes)
    gate = json.loads(g.read_text())
    gate["ledger_entry_sha256_lf"] = hashlib.sha256(lf_bytes).hexdigest()
    g.write_text(json.dumps(gate), encoding="utf-8")
    assert load(val_csv, g, led) == {"3": 0, "4": 1}
    entry.write_bytes(lf_bytes.replace(b"\n", b"\r\n"))      # the same entry as a CRLF working-tree checkout
    assert load(val_csv, g, led) == {"3": 0, "4": 1}


@pytest.mark.parametrize("bad", [None, "", "short", "AB" * 32, "zz" * 32, 12345])
def test_gate_must_carry_a_well_formed_entry_hash(tmp_path, val_csv, bad):
    g, led, _ = make_gate(tmp_path)
    gate = json.loads(g.read_text())
    gate["ledger_entry_sha256_lf"] = bad
    g.write_text(json.dumps(gate), encoding="utf-8")
    with pytest.raises(LabelGateError, match="64 lowercase hex"):
        load(val_csv, g, led)


@pytest.mark.parametrize("name", [
    "../outside", "..", "a/../b", "sub/entry", "sub\\entry", "/abs/entry", "C:\\x\\entry", "a..b", "..hidden",
    ".hidden", "-lead", "", " ", "entry\x00", "entry.json/..", None, 7, ["parity-r01"],
])
def test_ledger_entry_traversal_and_malformed_names_refused(tmp_path, val_csv, monkeypatch, name):
    spy = Spy(monkeypatch)
    g, led, _ = make_gate(tmp_path)
    # a perfectly valid parity entry (with a matching hash) exists OUTSIDE the ledger dir, and inside a subdir
    outside = tmp_path / "outside.json"
    outside.write_text(json.dumps({"kind": PARITY_KIND, "status": "passed", "matrix_sha256": MATRIX}),
                       encoding="utf-8")
    (led / "sub").mkdir()
    (led / "sub" / "entry.json").write_text(outside.read_text(), encoding="utf-8")
    gate = json.loads(g.read_text())
    gate["ledger_entry"] = name
    gate["ledger_entry_sha256_lf"] = lf_sha(outside)
    g.write_text(json.dumps(gate), encoding="utf-8")
    with pytest.raises(LabelGateError, match="plain ledger run id"):   # refused by the NAME rule, not by a later lookup
        load(val_csv, g, led)
    assert spy.calls == []


@pytest.mark.skipif(not hasattr(os, "symlink"), reason="no symlinks")
def test_symlink_escape_from_the_ledger_dir_refused(tmp_path, val_csv):
    g, led, entry = make_gate(tmp_path)
    outside = tmp_path / "outside.json"
    outside.write_bytes(entry.read_bytes())
    entry.unlink()
    try:
        os.symlink(outside, entry)
    except OSError:
        pytest.skip("symlink creation not permitted")
    with pytest.raises(LabelGateError, match="outside"):
        load(val_csv, g, led)
