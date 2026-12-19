import csv
import hashlib
import json
import platform
import random
from importlib import metadata
from pathlib import Path

import numpy as np
import pytest

pytest.importorskip("sklearn")

from features import frequency_diagnostic as fd
from features import label_gate
from features.csv_loader import TRAIN_DT_MAX, TRAIN_DT_MIN, VALIDATION_DT_MAX, VALIDATION_DT_MIN
from features.matrix_io import load_matrix_npz
from features.offline_builder import (FEATURE_CONTRACT_DOCUMENT_COMMIT, FEATURE_CONTRACT_VERSION, build_features)
from tests.helpers import frozen_table_from, synthetic_rows
from training import evaluate, ledger, train_baseline
from training.baseline import BASELINE_PARAMS

PY = platform.python_version()


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


@pytest.fixture(scope="module")
def built(tmp_path_factory):
    """Synthetic matrix + npz + builder report + labelled CSV + lockfile, all in a temp dir."""
    d = tmp_path_factory.mktemp("m6")
    rows = synthetic_rows(n_train=1100, n_val=400)
    matrix = build_features(rows, frozen_table_from(rows))
    npz = d / "features.npz"
    matrix.save_npz(npz)
    rnd = random.Random(3)
    csv_path = d / "train_transaction.csv"
    amt = {int(t): a for t, a in zip(matrix.columns["transaction_id"], matrix.columns["transaction_amt"])}
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["TransactionID", "TransactionDT", "isFraud", "TransactionAmt"])
        for t, dt in zip(matrix.columns["transaction_id"], matrix.columns["transaction_dt"]):
            p = 0.55 if amt[int(t)] > 400 else 0.12
            w.writerow([int(t), int(dt), int(rnd.random() < p), amt[int(t)]])
        for k in range(5):  # out-of-window rows must be ignored (label field never read)
            w.writerow([9_000_000 + k, 15_000_000 + k, "garbage", 1.0])
    n_tr = int((~matrix.columns["split_is_validation"]).sum())
    report = {
        "kind": "m6_offline_feature_matrix", "labels_loaded": False,
        "feature_contract_version": FEATURE_CONTRACT_VERSION,
        "feature_contract_document_commit": FEATURE_CONTRACT_DOCUMENT_COMMIT,
        "builder_git_commit": "test", "order_key": "dt_id", "k_hist": 500, "alpha": 1.0,
        "frequency_table_version": "test-table", "frequency_table_sha256": "a" * 64,
        "inputs_sha256": {"transactions_csv": sha(csv_path), "identity_csv": "b" * 64},
        "rows": {"train": n_tr, "validation": len(matrix) - n_tr, "outside_window_not_retained": 5},
        "matrix_sha256": matrix.sha256(), "matrix_file_sha256": sha(npz), "diagnostics": {"zero_prior": 1},
    }
    rep = d / "features.report.json"
    rep.write_text(json.dumps(report), encoding="utf-8")
    lock = d / "requirements.lock.txt"
    lock.write_text("\n".join(f"{n}=={metadata.version(n)}" for n in ledger.DIRECT_PINS) + "\n", encoding="utf-8")
    return dict(dir=d, matrix=matrix, npz=npz, report=rep, csv=csv_path, lock=lock, msha=matrix.sha256())


def common(b):
    return ["--matrix", str(b["npz"]), "--matrix-sha256", b["msha"], "--builder-report", str(b["report"]),
            "--transactions", str(b["csv"]), "--lockfile", str(b["lock"]), "--expected-python", PY]


@pytest.fixture
def label_reads(monkeypatch):
    calls = []
    real = label_gate._read_labels

    def spy(csv_path, dt_min, dt_max):
        calls.append((dt_min, dt_max))
        return real(csv_path, dt_min, dt_max)
    monkeypatch.setattr(label_gate, "_read_labels", spy)
    return calls


def fit(b, tmp_path):
    led, models = tmp_path / "ledger", tmp_path / "models"
    rc = train_baseline.main(common(b) + ["--model-dir", str(models), "--ledger-dir", str(led)])
    assert rc == 0
    (entry_path,) = sorted(led.glob("fit-*.json"))
    return led, models, entry_path, json.loads(entry_path.read_text(encoding="utf-8"))


# ---------------------------------------------------------------------------------------------- matrix_io
def test_matrix_roundtrip_is_hash_verified(built, tmp_path):
    m = load_matrix_npz(built["npz"], expected_matrix_sha256=built["msha"])
    assert m.sha256() == built["msha"]
    with pytest.raises(ValueError):
        load_matrix_npz(built["npz"], expected_matrix_sha256="0" * 64)
    with np.load(built["npz"], allow_pickle=False) as z:
        data = {k: z[k].copy() for k in z.files}
    data["amount_zscore_vs_entity_history"][5] += 1e-9
    bad = tmp_path / "bad.npz"
    np.savez(bad, **data)
    with pytest.raises(ValueError):
        load_matrix_npz(bad, expected_matrix_sha256=built["msha"])
    # A matrix with a row beyond the VALIDATION window is refused even when its own hash is the pinned one.
    from features.offline_builder import FeatureMatrix
    cols = {k: v.copy() for k, v in built["matrix"].columns.items()}
    cols["transaction_dt"][3] = VALIDATION_DT_MAX + 60
    holdout_matrix = FeatureMatrix(columns=cols)
    holdout = tmp_path / "holdout.npz"
    holdout_matrix.save_npz(holdout)
    with pytest.raises(ValueError, match="FINAL HOLDOUT"):
        load_matrix_npz(holdout, expected_matrix_sha256=holdout_matrix.sha256())


# ---------------------------------------------------------------------------------------------- C-2
def test_frequency_diagnostic_is_descriptive_and_correct(built, tmp_path):
    m = built["matrix"]
    rep = fd.frequency_diagnostic(m)
    assert rep["labels_loaded"] is False and rep["descriptive_only"] is True
    train = np.flatnonzero(~m.columns["split_is_validation"])
    sizes = [t["rows"] for t in rep["train_tenths"]]
    assert sum(sizes) == len(train) and max(sizes) - min(sizes) <= 1 and len(sizes) == 10
    dts = [(t["dt_min"], t["dt_max"]) for t in rep["train_tenths"]]
    assert all(a[1] <= b[0] for a, b in zip(dts, dts[1:]))        # tenths are time-ordered
    for f in fd.FEATURES:
        col = m.columns[f]
        info = rep["features"][f]
        start = 0
        for t, size in zip(info["train_by_tenth"], sizes):
            vals = col[train[start:start + size]]
            start += size
            fin = vals[~np.isnan(vals)]
            assert t["nan_rows"] == len(vals) - len(fin) and t["rows"] == size
            if len(fin):
                want = np.percentile(fin, fd.PERCENTILES, method="linear")
                got = [t["percentiles"][str(p)] for p in fd.PERCENTILES]
                assert got == [float(x) for x in want] and got == sorted(got)
        v = col[np.flatnonzero(m.columns["split_is_validation"])]
        assert info["validation_all"]["rows"] == len(v) and info["validation_all"]["nan_rows"] == 0
    assert sum(t["nan_rows"] for t in rep["features"]["freq_card1"]["train_by_tenth"]) >= 1  # the zero-prior row


def test_tenth_index_equal_counts():
    for n in (1, 7, 10, 11, 99, 1000, 295_270):
        idx = fd.tenth_index(n)
        counts = np.bincount(idx)
        assert idx.max() <= 9 and len(counts) <= 10                      # never more than ten tenths
        assert len(np.unique(idx)) == min(n, 10)
        assert counts.sum() == n and np.all(np.diff(idx) >= 0)
        if n >= 10:
            assert len(counts) == 10 and counts.max() - counts.min() <= 1


def test_diagnostic_cli_is_exclusive_and_hash_pinned(built, tmp_path):
    out = tmp_path / "c2.json"
    args = ["--matrix", str(built["npz"]), "--matrix-sha256", built["msha"], "--out", str(out)]
    assert fd.main(args) == 0 and json.loads(out.read_text())["matrix_sha256"] == built["msha"]
    with pytest.raises(FileExistsError):
        fd.main(args)
    with pytest.raises(ValueError):
        fd.main(["--matrix", str(built["npz"]), "--matrix-sha256", "1" * 64, "--out", str(tmp_path / "x.json")])


# ---------------------------------------------------------------------------------------------- ledger
def test_ledger_is_exclusive_and_checks_environment(tmp_path):
    ledger.write_entry(tmp_path, "run-1", {"a": 1})
    with pytest.raises(FileExistsError):
        ledger.write_entry(tmp_path, "run-1", {"a": 2})
    with pytest.raises(ValueError):
        ledger.write_entry(tmp_path, "../escape", {})
    lock = tmp_path / "l.txt"
    lock.write_text("numpy==0.0.1\nscikit-learn==%s\n" % metadata.version("scikit-learn"), encoding="utf-8")
    probs = ledger.check_environment(lock, "0.0.0")
    assert any(p.startswith("numpy:") for p in probs) and any(p.startswith("python") for p in probs)
    assert not any(p.startswith("scikit-learn") for p in probs)
    lock.write_text("numpy==1\nnumpy==2\n", encoding="utf-8")
    with pytest.raises(ValueError):
        ledger.parse_lockfile(lock)
    lock.write_text("numpy>=1\n", encoding="utf-8")
    with pytest.raises(ValueError):
        ledger.parse_lockfile(lock)


# ---------------------------------------------------------------------------------------------- fit
def test_fit_uses_only_train_labels_and_records_everything(built, tmp_path, label_reads):
    led, models, entry_path, e = fit(built, tmp_path)
    assert label_reads == [(TRAIN_DT_MIN, TRAIN_DT_MAX)]            # nothing else was ever read
    src = Path(train_baseline.__file__).read_text(encoding="utf-8")
    assert "load_validation_labels" not in src and "isFraud" not in src and "average_precision" not in src
    assert e["kind"] == "m6_baseline_fit" and e["evaluation"] is None
    assert e["label_events"]["validation_labels"] == {"loaded": False}
    assert e["label_events"]["final_holdout"]["loaded"] is False
    assert e["hyperparameters"] == BASELINE_PARAMS and e["seed"] == 42
    assert e["feature_contract_version"] == "1.8" and e["feature_contract_document_commit"] == FEATURE_CONTRACT_DOCUMENT_COMMIT
    assert e["features"]["matrix_sha256"] == built["msha"]
    assert e["model"]["sha256"] == sha(models / e["model"]["file"])
    blob = json.dumps(e)
    assert str(tmp_path) not in blob and str(built["dir"]) not in blob          # no host-specific absolute paths
    assert not Path(e["model"]["file"]).is_absolute() and "\\" not in e["model"]["file"]
    assert e["environment"]["lockfile_sha256_raw_bytes"] == sha(built["lock"])
    assert e["environment"]["lockfile_sha256_lf_normalized"] == ledger.sha256_file_lf_normalized(built["lock"])
    n_tr = int((~built["matrix"].columns["split_is_validation"]).sum())
    assert e["label_events"]["train_labels"]["rows"] == n_tr
    vocab_text = (models / e["model"]["card4_vocabulary_file"]).read_text(encoding="utf-8")
    assert e["card4_vocabulary_sha256"] == ledger.sha256_bytes(vocab_text.strip().encode("ascii"))
    assert json.loads(vocab_text)["card4_vocabulary"] == sorted(json.loads(vocab_text)["card4_vocabulary"])
    import joblib
    model = joblib.load(models / e["model"]["file"])
    assert list(model.feature_names_in_) == e["model_inputs"] and len(e["model_inputs"]) == 16


def test_fit_aborts_on_wrong_csv_or_environment(built, tmp_path):
    other = tmp_path / "other.csv"
    other.write_text(built["csv"].read_text(encoding="utf-8") + "1,1,0,1\n", encoding="utf-8")
    args = common(built)
    args[args.index("--transactions") + 1] = str(other)
    assert train_baseline.main(args + ["--model-dir", str(tmp_path / "m"), "--ledger-dir", str(tmp_path / "l")]) == 2
    args = common(built)
    args[args.index("--expected-python") + 1] = "0.0.0"
    assert train_baseline.main(args + ["--model-dir", str(tmp_path / "m"), "--ledger-dir", str(tmp_path / "l")]) == 2
    assert not (tmp_path / "l").exists() and not (tmp_path / "m").exists()


# ---------------------------------------------------------------------------------------------- evaluate
def gate_file(tmp_path, record):
    p = tmp_path / "gate.json"
    p.write_text(json.dumps(record), encoding="utf-8")
    return p


def eval_args(b, entry_path, gate, led):
    return common(b) + ["--fit-ledger", str(entry_path), "--gate-record", str(gate), "--ledger-dir", str(led),
                        "--model-dir", str(led.parent / "models")]


def test_evaluate_refuses_without_a_valid_gate_and_reads_no_validation_label(built, tmp_path, label_reads):
    led, models, entry_path, e = fit(built, tmp_path)
    label_reads.clear()
    missing = tmp_path / "nope.json"
    assert evaluate.main(eval_args(built, entry_path, missing, led)) == 3
    bad = gate_file(tmp_path, {"gate": "stream_parity", "status": "passed"})            # no ledger_entry
    assert evaluate.main(eval_args(built, entry_path, bad, led)) == 3
    bad = gate_file(tmp_path, {"gate": "stream_parity", "status": "waiver", "reason": "  "})
    assert evaluate.main(eval_args(built, entry_path, bad, led)) == 3
    bad = gate_file(tmp_path, {"gate": "something_else", "status": "passed", "ledger_entry": "x"})
    assert evaluate.main(eval_args(built, entry_path, bad, led)) == 3
    assert label_reads == []                                    # not one VALIDATION label was read
    assert not list(led.glob("eval-*.json"))


def test_evaluate_with_waiver_writes_a_countable_ledger_entry(built, tmp_path, label_reads):
    from sklearn.metrics import average_precision_score, roc_auc_score
    import joblib
    led, models, entry_path, e = fit(built, tmp_path)
    gate = gate_file(tmp_path, {"gate": "stream_parity", "status": "waiver", "reason": "synthetic test waiver"})
    label_reads.clear()
    assert evaluate.main(eval_args(built, entry_path, gate, led)) == 0
    assert label_reads == [(VALIDATION_DT_MIN, VALIDATION_DT_MAX)]
    (ev_path,) = sorted(led.glob("eval-*.json"))
    ev = json.loads(ev_path.read_text(encoding="utf-8"))
    assert ev["validation_evaluation_ordinal"] == 1 and ev["fit_run_id"] == e["run_id"]
    assert ev["gate"]["record"]["status"] == "waiver" and ev["metrics"]["threshold"] is None
    assert ev["gate"]["record_file"] == "gate.json" and str(tmp_path) not in json.dumps(ev)

    # independent recomputation of everything reported
    m = built["matrix"]
    val = m.columns["split_is_validation"]
    y_all = {}
    with open(built["csv"], newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if VALIDATION_DT_MIN <= int(r["TransactionDT"]) <= VALIDATION_DT_MAX:
                y_all[r["TransactionID"]] = int(r["isFraud"])
    y = np.array([y_all[str(int(t))] for t in m.columns["transaction_id"][val]])
    from features.model_input import Card4Encoder, build_model_frame
    model = joblib.load(models / e["model"]["file"])
    enc = Card4Encoder.from_json((models / e["model"]["card4_vocabulary_file"]).read_text(encoding="utf-8"))
    p = model.predict_proba(build_model_frame(m, enc, rows=val))[:, 1]
    assert ev["prediction_vector_sha256"] == hashlib.sha256(np.ascontiguousarray(p, dtype="<f8").tobytes()).hexdigest()
    o = ev["metrics"]["overall"]
    assert o["n"] == len(y) and o["n_fraud"] == int(y.sum())
    assert o["average_precision"] == float(average_precision_score(y, p))
    assert o["roc_auc"] == float(roc_auc_score(y, p))
    cells = ev["segments"]["cells"]
    assert sum(c["n"] for k, c in cells.items() if k.startswith("amount_bucket=")) + ev["segments"]["unbucketed_rows"] == len(y)
    assert sum(c["n"] for k, c in cells.items() if k.startswith("identity_info_present=")) == len(y)
    assert all(c["interpretable"] == (c["n_fraud"] >= 30) for c in cells.values())

    assert evaluate.main(eval_args(built, entry_path, gate, led)) == 0          # a second evaluation is counted
    ords = sorted(json.loads(p_.read_text())["validation_evaluation_ordinal"] for p_ in led.glob("eval-*.json"))
    assert ords == [1, 2]


def passed_gate(tmp_path, led, matrix_sha, **entry_over):
    led.mkdir(exist_ok=True)
    doc = {"kind": "m6_stream_parity", "status": "passed", "matrix_sha256": matrix_sha}
    doc.update(entry_over)
    entry = led / "parity-t01.json"
    entry.write_text(json.dumps(doc), encoding="utf-8")
    return gate_file(tmp_path, {"gate": "stream_parity", "status": "passed", "ledger_entry": "parity-t01",
                                "ledger_entry_sha256_lf": ledger.sha256_file_lf_normalized(entry)})


def test_evaluate_accepts_a_verified_parity_pass_and_records_the_gate(built, tmp_path, label_reads):
    led, models, entry_path, e = fit(built, tmp_path)
    gate = passed_gate(tmp_path, led, built["msha"])
    label_reads.clear()
    assert evaluate.main(eval_args(built, entry_path, gate, led)) == 0
    assert label_reads == [(VALIDATION_DT_MIN, VALIDATION_DT_MAX)]
    (ev_path,) = sorted(led.glob("eval-*.json"))
    ev = json.loads(ev_path.read_text(encoding="utf-8"))
    assert ev["gate"]["record"]["ledger_entry"] == "parity-t01"
    assert ev["gate"]["record"]["ledger_entry_sha256_lf"] == ledger.sha256_file_lf_normalized(led / "parity-t01.json")


@pytest.mark.parametrize("entry_over", [{"status": "failed"}, {"matrix_sha256": "cd" * 32}, {"kind": "m6_baseline_fit"}])
def test_evaluate_refuses_an_unverifiable_parity_pass_before_any_label_read(built, tmp_path, label_reads, entry_over):
    led, models, entry_path, e = fit(built, tmp_path)
    gate = passed_gate(tmp_path, led, built["msha"], **entry_over)
    label_reads.clear()
    assert evaluate.main(eval_args(built, entry_path, gate, led)) == 3
    assert label_reads == [] and not list(led.glob("eval-*.json"))


def test_evaluate_refuses_a_parity_entry_edited_after_the_gate(built, tmp_path, label_reads):
    led, models, entry_path, e = fit(built, tmp_path)
    gate = passed_gate(tmp_path, led, built["msha"])
    p = led / "parity-t01.json"
    p.write_text(p.read_text(encoding="utf-8") + " ", encoding="utf-8")
    label_reads.clear()
    assert evaluate.main(eval_args(built, entry_path, gate, led)) == 3
    assert label_reads == []


def test_evaluate_aborts_on_tampered_model_or_wrong_matrix(built, tmp_path):
    led, models, entry_path, e = fit(built, tmp_path)
    gate = gate_file(tmp_path, {"gate": "stream_parity", "status": "waiver", "reason": "synthetic test waiver"})
    mp = models / e["model"]["file"]
    original = mp.read_bytes()
    mp.write_bytes(original + b"x")
    assert evaluate.main(eval_args(built, entry_path, gate, led)) == 2
    mp.write_bytes(original)
    args = eval_args(built, entry_path, gate, led)
    args[args.index("--matrix-sha256") + 1] = "2" * 64
    assert evaluate.main(args) == 2
    assert not list(led.glob("eval-*.json"))


def test_amount_bucket_boundaries_follow_contract_f1():
    x = np.array([0.0, 0.01, 50.0, 50.01, 200.0, 200.01, 500.0, 500.01, 1e9, -0.01, np.nan])
    got = list(evaluate.amount_bucket(x))
    assert got == ["low_<=50", "low_<=50", "low_<=50", "medium_50-200", "medium_50-200", "high_200-500",
                   "high_200-500", "very_high_>500", "very_high_>500", "", ""]


def test_segment_cells_flag_low_fraud_cells_not_interpretable():
    rnd = np.random.default_rng(0)
    n = 4000
    amt = rnd.choice([10.0, 100.0, 300.0, 900.0], size=n)
    ident = rnd.random(n) < 0.3
    y = (rnd.random(n) < np.where(amt > 500, 0.01, 0.2)).astype(int)     # very_high gets ~ few frauds
    p = rnd.random(n)
    rep = evaluate.segment_report(amt, ident, y, p)
    vh = rep["cells"]["amount_bucket=very_high_>500"]
    assert vh["n_fraud"] < 30 and vh["interpretable"] is False and vh["n"] > 0
    assert rep["cells"]["amount_bucket=low_<=50"]["interpretable"] is True
    assert evaluate.MIN_FRAUD_PER_CELL == 30
    t = rep["cells"]["identity_info_present=true"]
    f = rep["cells"]["identity_info_present=false"]
    assert t["n"] == int(ident.sum()) and f["n"] == int((~ident).sum())
    assert t["n_fraud"] == int(y[ident].sum()) and f["n_fraud"] == int(y[~ident].sum())


def test_builder_report_must_state_no_labels_and_matching_versions(built, tmp_path):
    from training.inputs import InputError, load_verified_matrix
    good = json.loads(built["report"].read_text(encoding="utf-8"))
    for key, bad in (("labels_loaded", True), ("feature_contract_version", "1.7"),
                     ("feature_contract_document_commit", "0" * 40), ("kind", "other")):
        r = dict(good, **{key: bad})
        p = tmp_path / f"r_{key}.json"
        p.write_text(json.dumps(r), encoding="utf-8")
        with pytest.raises(InputError):
            load_verified_matrix(built["npz"], p, matrix_sha256=built["msha"])
    r = dict(good, matrix_file_sha256="0" * 64)
    p = tmp_path / "r_file.json"
    p.write_text(json.dumps(r), encoding="utf-8")
    with pytest.raises(InputError):
        load_verified_matrix(built["npz"], p, matrix_sha256=built["msha"])


def test_ledger_paths_cannot_escape_the_model_dir(built, tmp_path):
    led, models, entry_path, e = fit(built, tmp_path)
    gate = gate_file(tmp_path, {"gate": "stream_parity", "status": "waiver", "reason": "synthetic test waiver"})
    doc = json.loads(entry_path.read_text(encoding="utf-8"))
    doc["model"]["file"] = "../../outside.joblib"
    tampered = tmp_path / "tampered_fit.json"
    tampered.write_text(json.dumps(doc), encoding="utf-8")
    assert evaluate.main(eval_args(built, tampered, gate, led)) == 2
