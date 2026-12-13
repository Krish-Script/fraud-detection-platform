import json

import pytest

from features import build_offline_features as cli
from features.offline_builder import load_frozen_table
from tests.helpers import frozen_table_from, synthetic_rows


def test_frozen_table_loader_enforces_pin_and_structure(tmp_path):
    import hashlib
    rows = synthetic_rows(n_train=60, n_val=10)
    t = frozen_table_from(rows)
    doc = {"artifact_schema_version": "1.0.0", "feature_contract_version": "1.8", "frequency_table_version": "x-1",
           "n_train_rows": t.n_train_rows, "alpha": 1.0,
           "fields": {f: {"k": t.k[f], "counts": {str(v): c for v, c in sorted(t.counts[f].items())}} for f in t.k}}
    p = tmp_path / "t.json"
    data = json.dumps(doc, separators=(",", ":")).encode("ascii")
    p.write_bytes(data)
    sha = hashlib.sha256(data).hexdigest()
    loaded = load_frozen_table(p, expected_sha256=sha)
    assert loaded.n_train_rows == t.n_train_rows and dict(loaded.counts["card1"]) == dict(t.counts["card1"])
    with pytest.raises(ValueError):
        load_frozen_table(p, expected_sha256="0" * 64)
    doc["fields"]["card1"]["k"] += 1
    p2 = tmp_path / "bad.json"
    p2.write_bytes(json.dumps(doc).encode("ascii"))
    with pytest.raises(ValueError):
        load_frozen_table(p2, expected_sha256=hashlib.sha256(p2.read_bytes()).hexdigest())


def test_cli_aborts_when_row_counts_are_not_the_contract_windows(tmp_path, capsys):
    import csv, hashlib
    p = tmp_path / "t.csv"
    with open(p, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["TransactionID", "TransactionDT", "TransactionAmt", "card1", "card2", "card3", "card4", "card5",
                    "addr1", "addr2"])
        w.writerow(["1", "86400", "10.0", "1000", "", "", "", "", "", ""])
    (tmp_path / "i.csv").write_text("TransactionID\n", encoding="utf-8")
    rows = synthetic_rows(n_train=5, n_val=2)
    t = frozen_table_from(rows)
    doc = {"artifact_schema_version": "1.0.0", "feature_contract_version": "1.8", "frequency_table_version": "x-1",
           "n_train_rows": t.n_train_rows, "alpha": 1.0,
           "fields": {f: {"k": t.k[f], "counts": {str(v): c for v, c in t.counts[f].items()}} for f in t.k}}
    art = tmp_path / "a.json"
    art.write_bytes(json.dumps(doc).encode("ascii"))
    rc = cli.main(["--transactions", str(p), "--identity", str(tmp_path / "i.csv"), "--frequency-table", str(art),
                   "--frequency-table-sha256", hashlib.sha256(art.read_bytes()).hexdigest(), "--order", "dt_id",
                   "--out-dir", str(tmp_path / "out")])
    assert rc == 2 and "expected 295270/147635" in capsys.readouterr().err.replace(",", "")
