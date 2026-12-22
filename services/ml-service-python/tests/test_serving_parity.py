"""Serving-parity harness: end-to-end on a small synthetic stream (real model, real service code, real CLI)."""
import hashlib
import importlib.metadata
import json
import subprocess
import sys
from pathlib import Path

import numpy as np
import pytest

try:
    from serving_support import FREQ_VERSION, build_fixture, encode, parse, vec
except ImportError:
    from tests.serving_support import FREQ_VERSION, build_fixture, encode, parse, vec

from features import serving_parity as sp
from inference.scorer import Scorer

ROOT = Path(__file__).resolve().parents[1]
N_TRAIN, N_VAL = 30, 25
DT_MIN, DT_MAX = 2000, 3000
LOCK_PACKAGES = ("fastapi", "joblib", "narwhals", "numpy", "pandas", "pydantic", "pytest", "scikit-learn", "scipy",
                 "starlette", "threadpoolctl", "uvicorn", "httpx")


def _sha(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def _rows(seed=3):
    rng = np.random.RandomState(seed)
    out = []
    for i in range(N_TRAIN + N_VAL):
        dt = 1000 + i * 3 if i < N_TRAIN else DT_MIN + (i - N_TRAIN) * 5
        has_prior = bool(rng.rand() < 0.8)
        out.append(encode(vec(
            transaction_id=str(5000 + i), transaction_dt=dt,
            freq_card1=float(rng.uniform(0.001, 0.3)), freq_addr2=float(rng.uniform(0.001, 0.3)),
            transaction_amt=float(rng.lognormal(4, 1)), card4=["visa", None, "discover"][rng.randint(3)],
            txn_count_1h=int(rng.randint(0, 3)) if has_prior else 0, txn_count_24h=int(rng.randint(3, 7)) if has_prior else 0,
            entity_has_prior_txn=has_prior, time_since_entity_last_txn_seconds=int(rng.randint(1, 9999)) if has_prior else -1)))
    return out


def build_case(tmp: Path, *, swap=None, wrong_reference=False):
    fx = build_fixture(tmp / "model")
    values = _rows()
    if swap:
        a, b = swap
        values[a], values[b] = values[b], values[a]
    jl = tmp / "features.jsonl"
    with open(jl, "x", encoding="utf-8", newline="\n") as f:
        for off, v in enumerate(values):
            t = v.decode()
            f.write(json.dumps({"offset": off, "partition": 0, "value": t, "value_len": len(v),
                                "value_sha256": _sha(v)}, sort_keys=True, separators=(",", ":")) + "\n")
    jl_sha = _sha(jl.read_bytes())
    meta = {"schema": "m6-topic-dump-meta/v1", "partition_count": 1, "record_count": len(values),
            "expected_count": len(values), "dump_file": jl.name, "dump_file_sha256": jl_sha,
            "fingerprint_pre_scan": "f" * 64, "fingerprint_dump_pass": "f" * 64, "fingerprint_post_scan": "f" * 64}
    mp = tmp / "features.jsonl.meta.json"
    mp.write_text(json.dumps(meta, indent=2, sort_keys=True) + "\n", newline="\n")

    window = [parse(v) for v in values[N_TRAIN:]]
    proba = Scorer(fx.model, fx.encoder).score(window)
    pred_sha = sp.prediction_vector_sha256(proba)
    recorded = "0" * 64 if wrong_reference else pred_sha  # a reference hash the real vector cannot equal

    cap_rows = [{"split": "VALIDATION", "stream_position": N_TRAIN + 4, "transaction_id": str(5000 + N_TRAIN + 4)},
                {"split": "TRAIN", "stream_position": 3, "transaction_id": "5003"}]
    parity = {"kind": "m6_stream_parity", "status": "passed", "failed_gating_checks": [], "labels_loaded": False,
              "matrix_sha256": "ab" * 32, "rows": {"total": len(values), "train": N_TRAIN, "validation": N_VAL},
              "inputs": {"features_dump": {"file": jl.name, "sha256": jl_sha},
                         "features_meta": {"file": mp.name, "sha256": _sha(mp.read_bytes())}},
              "cap_boundary_rows": {"rows": cap_rows}}
    evall = {"kind": "m6_baseline_eval", "evaluation": {"prediction_vector_sha256": recorded}}
    pl, el = tmp / "parity.json", tmp / "eval.json"
    pl.write_bytes((json.dumps(parity, indent=2, sort_keys=True) + "\n").encode())
    el.write_bytes((json.dumps(evall, indent=2, sort_keys=True) + "\n").encode())
    lock = tmp / "requirements.serving.lock.txt"
    lock.write_text("".join(f"{n}=={importlib.metadata.version(n)}\n" for n in LOCK_PACKAGES), newline="\n")
    ledger_dir = tmp / "ledger"
    args = ["--run-id", "serving-parity-test", "--features-jsonl", str(jl), "--features-meta", str(mp),
            "--expected-features-sha256", jl_sha, "--parity-ledger", str(pl),
            "--parity-ledger-sha256-lf", _sha(pl.read_bytes()), "--expected-matrix-sha256", "ab" * 32,
            "--eval-ledger", str(el), "--eval-ledger-sha256-lf", _sha(el.read_bytes()),
            "--expected-prediction-sha256", recorded,
            "--fit-ledger", str(fx.fit_ledger), "--fit-ledger-sha256-lf", fx.pin, "--model-dir", str(fx.model_dir),
            "--lockfile", str(lock), "--ledger-dir", str(ledger_dir),
            "--expected-rows", str(len(values)), "--train-rows", str(N_TRAIN), "--validation-rows", str(N_VAL),
            "--dt-min", str(DT_MIN), "--dt-max", str(DT_MAX), "--sample-step", "7"]
    return args, ledger_dir, pred_sha


def cli(args):
    return subprocess.run([sys.executable, "-m", "features.serving_parity", *args], cwd=ROOT,
                          capture_output=True, text=True)


def test_end_to_end_passes_and_writes_a_clean_label_free_entry(tmp_path):
    args, ledger_dir, pred_sha = build_case(tmp_path)
    r = cli(args)
    assert r.returncode == 0, r.stdout + r.stderr
    entry = json.loads((ledger_dir / "serving-parity-test.json").read_text())
    assert entry["kind"] == "m7_serving_parity" and entry["status"] == "passed"
    assert entry["labels_loaded"] is False and entry["failed_gating_checks"] == []
    ids = {c["id"]: c for c in entry["checks"]}
    assert ids["A.hash"]["detail"]["computed"] == pred_sha
    assert ids["B.single_row"]["detail"]["mismatches"] == 0 and ids["B.single_row"]["detail"]["sampled"] >= 5
    assert ids["B.cap_rows"]["detail"]["transaction_ids"] == [str(5000 + N_TRAIN + 4)]
    assert ids["S2.window"]["passed"] and ids["S2.order"]["passed"] and ids["L.no_labels"]["passed"]
    assert sp.host_path_findings((ledger_dir / "serving-parity-test.json").read_text(), sp.local_usernames()) == []


def test_second_run_with_same_run_id_refuses_to_overwrite(tmp_path):
    args, ledger_dir, _ = build_case(tmp_path)
    assert cli(args).returncode == 0
    r = cli(args)
    assert r.returncode == 2 and "refusing to overwrite" in r.stderr


def test_inconsistent_expected_hash_argument_is_refused(tmp_path):
    args, ledger_dir, _ = build_case(tmp_path)
    args[args.index("--expected-prediction-sha256") + 1] = "0" * 64
    r = cli(args)
    assert r.returncode == 2 and "differs from --expected-prediction-sha256" in r.stderr
    assert not (ledger_dir / "serving-parity-test.json").exists()


def test_tier_a_mismatch_is_a_gating_failure_with_a_failed_entry(tmp_path):
    args, ledger_dir, _ = build_case(tmp_path, wrong_reference=True)
    r = cli(args)
    assert r.returncode == 1, r.stdout + r.stderr
    entry = json.loads((ledger_dir / "serving-parity-test.json").read_text())
    assert entry["status"] == "failed" and entry["failed_gating_checks"] == ["A.hash"]


def test_tampered_dump_is_refused(tmp_path):
    args, ledger_dir, _ = build_case(tmp_path)
    jl = Path(args[args.index("--features-jsonl") + 1])
    jl.write_bytes(jl.read_bytes().replace(b"visa", b"vise", 1))
    r = cli(args)
    assert r.returncode == 2 and "does not match the pin" in r.stderr


def test_wrong_parity_ledger_pin_is_refused(tmp_path):
    args, _, _ = build_case(tmp_path)
    args[args.index("--parity-ledger-sha256-lf") + 1] = "1" * 64
    assert cli(args).returncode == 2


def test_wrong_fit_ledger_pin_fails_service_startup(tmp_path):
    args, _, _ = build_case(tmp_path)
    args[args.index("--fit-ledger-sha256-lf") + 1] = "1" * 64
    r = cli(args)
    assert r.returncode == 2 and "STARTUP" in r.stderr


def test_out_of_order_stream_is_a_gating_failure(tmp_path):
    args, ledger_dir, _ = build_case(tmp_path, swap=(N_TRAIN + 3, N_TRAIN + 4))
    r = cli(args)
    assert r.returncode == 1, r.stdout + r.stderr
    entry = json.loads((ledger_dir / "serving-parity-test.json").read_text())
    assert "S2.order" in entry["failed_gating_checks"]


def test_wrong_validation_row_count_is_a_failure(tmp_path):
    args, ledger_dir, _ = build_case(tmp_path)
    args[args.index("--validation-rows") + 1] = str(N_VAL - 1)
    assert cli(args).returncode == 2  # parity ledger rows block no longer matches the expectation


def test_forbidden_module_detection_is_pure():
    assert sp.forbidden_modules_loaded({}) == []
    assert sp.forbidden_modules_loaded({"training.evaluate": object(), "numpy": object()}) == ["training.evaluate"]
    assert sp.forbidden_modules_loaded({"features.label_gate": 1, "training.train_baseline": 1}) == [
        "features.label_gate", "training.train_baseline"]


def test_in_process_run_flags_a_loaded_label_module_as_gating_failure(tmp_path):
    args, ledger_dir, _ = build_case(tmp_path)
    ns = sp.build_parser().parse_args(args)
    entry, code = sp.run(ns, module_registry={"training.evaluate": object()})
    assert code == 1 and entry["status"] == "failed" and entry["failed_gating_checks"] == ["L.no_labels"]
    assert entry["labels_loaded"] is True


def test_in_process_tier_b_detects_a_one_ulp_difference(tmp_path, monkeypatch):
    args, _, _ = build_case(tmp_path)
    orig = Scorer.score_one

    def off_by_one_ulp(self, v):
        return float(np.nextafter(orig(self, v), 2.0))
    monkeypatch.setattr(Scorer, "score_one", off_by_one_ulp)
    ns = sp.build_parser().parse_args(args)
    entry, code = sp.run(ns, module_registry={})
    assert code == 1 and entry["failed_gating_checks"] == ["B.single_row"]


def test_hygiene_scan_catches_host_paths_and_user_names():
    users = ["alice"]
    assert sp.host_path_findings('{"x":"features.jsonl"}', users) == []
    assert sp.host_path_findings('{"x":"D:\\\\fraud\\\\data"}', users)
    assert sp.host_path_findings('{"x":"C:/Users/bob/x"}', users)
    assert sp.host_path_findings('{"x":"/home/bob/x"}', users)
    assert sp.host_path_findings('{"owner":"Alice"}', users)
    assert sp.host_path_findings('{"owner":"malice"}', users) == []


def test_sample_indices_always_include_ends_and_extras():
    assert sp.sample_indices(10, 4, [7]) == [0, 4, 7, 8, 9]
    assert sp.sample_indices(1, 997, []) == [0]


def test_prediction_hash_definition_is_little_endian_float64():
    x = np.array([0.25, 0.5])
    assert sp.prediction_vector_sha256(x) == hashlib.sha256(x.astype("<f8").tobytes()).hexdigest()
