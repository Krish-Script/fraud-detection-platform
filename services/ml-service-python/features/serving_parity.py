"""Milestone 7 label-free serving-parity harness.

Question answered: does the FastAPI scoring path, loading the frozen reference model, reproduce bit-for-bit the
ordinal-1 VALIDATION prediction vector recorded in the evaluation ledger, using only the Milestone 6 engine's
``feature.vector`` stream and no labels?

Tier A  Score the whole VALIDATION window of the pinned stream dump in ONE ``predict_proba`` call through the real
        serving code (``api.app.create_app`` -> ``Scorer``), hash the little-endian float64 vector and compare it with
        the hash recorded in the evaluation ledger (cross-checked against ``--expected-prediction-sha256``).
Tier B  POST a deterministic sample of the original value bytes through the real HTTP endpoint (TestClient) and
        require the response probability to be bit-identical to the Tier-A vector. The sample always includes the
        first and last VALIDATION rows and every VALIDATION cap-boundary row of the stream-parity ledger.
No tolerance is applied anywhere. Labels are never read: ``features.label_gate``, ``training.evaluate`` and
``training.train_baseline`` must be absent from ``sys.modules``, and the harness has no argument that takes labels.

What this does and does not prove: preprocessing parity holds by construction (serving calls the same
``build_model_frame``); the run therefore exercises artifact loading, JSON -> array fidelity, the strict validator on
the whole real stream, and batch-versus-single-row determinism. It says nothing about latency, TRAIN-window scores,
or model quality.

Exit codes: 0 all gating checks passed; 1 a gating check failed (a ledger entry with status "failed" is written);
2 inputs could not be verified or the entry could not be written safely (nothing is written).

    python -m features.serving_parity --run-id m7-serving-parity-r01 --features-jsonl ... (see --help)
"""
from __future__ import annotations

import argparse
import datetime
import getpass
import hashlib
import importlib.metadata
import json
import os
import platform
import re
import struct
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

import numpy as np

SCHEMA = "m7-serving-parity/v1"
KIND = "m7_serving_parity"
DUMP_META_SCHEMA = "m6-topic-dump-meta/v1"
FORBIDDEN_MODULES = ("features.label_gate", "training.evaluate", "training.train_baseline")

DEFAULT_ROWS_TOTAL = 442_905
DEFAULT_ROWS_TRAIN = 295_270
DEFAULT_ROWS_VALIDATION = 147_635
DEFAULT_DT_MIN = 7_306_535
DEFAULT_DT_MAX = 11_246_605
DEFAULT_SAMPLE_STEP = 997


class HarnessError(Exception):
    """An input could not be verified. Exit code 2; nothing is written."""


# ----------------------------------------------------------------------------------------------------- hashing / io
def sha256_bytes(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def sha256_lf(b: bytes) -> str:
    return sha256_bytes(b.replace(b"\r\n", b"\n"))


def prediction_vector_sha256(proba: np.ndarray) -> str:
    return sha256_bytes(np.ascontiguousarray(proba, dtype="<f8").tobytes())


def f64_bits(x: float) -> str:
    return "0x" + struct.pack(">d", x).hex()


def load_pinned_json(path: Path, pin_lf: str, what: str) -> Tuple[Dict[str, Any], str]:
    if not path.is_file():
        raise HarnessError(f"{what} not found")
    raw = path.read_bytes()
    got = sha256_lf(raw)
    if got != pin_lf:
        raise HarnessError(f"{what} LF-SHA-256 {got} does not match its pin")
    try:
        obj = json.loads(raw.decode("utf-8"))
    except ValueError:
        raise HarnessError(f"{what} is not valid JSON") from None
    if not isinstance(obj, dict):
        raise HarnessError(f"{what} is not a JSON object")
    return obj, got


def unique_value(d: Any, key: str) -> Any:
    found: List[Any] = []

    def walk(x: Any) -> None:
        if isinstance(x, dict):
            for k, v in x.items():
                if k == key:
                    found.append(v)
                walk(v)
        elif isinstance(x, list):
            for v in x:
                walk(v)

    walk(d)
    if not found:
        raise HarnessError(f"ledger has no {key!r}")
    if len({json.dumps(v, sort_keys=True) for v in found}) != 1:
        raise HarnessError(f"ledger has conflicting values for {key!r}")
    return found[0]


# ----------------------------------------------------------------------------------------------------------- checks
class Checks:
    def __init__(self) -> None:
        self.items: List[Dict[str, Any]] = []

    def add(self, cid: str, name: str, passed: bool, detail: Any = None, gating: bool = True) -> bool:
        self.items.append({"id": cid, "name": name, "passed": bool(passed), "gating": gating, "detail": detail})
        return bool(passed)

    @property
    def failed_gating(self) -> List[str]:
        return [c["id"] for c in self.items if c["gating"] and not c["passed"]]


def forbidden_modules_loaded(registry=None) -> List[str]:
    reg = sys.modules if registry is None else registry
    return [m for m in FORBIDDEN_MODULES if m in reg]


# --------------------------------------------------------------------------------------------------------- hygiene
_HOST_PATTERNS = (
    re.compile(r"[A-Za-z]:[\\/]"),                      # Windows drive path
    re.compile(r"\\\\[A-Za-z0-9_.-]+\\"),               # UNC path
    re.compile(r"(?:^|[\"'\s=:(])/(?:home|Users|root|mnt|tmp|var|private|opt|srv)/"),
)


def local_usernames() -> List[str]:
    names = set()
    for fn in (getpass.getuser,):
        try:
            names.add(fn())
        except Exception:
            pass
    for k in ("USERNAME", "USER", "LOGNAME"):
        if os.environ.get(k):
            names.add(os.environ[k])
    names = {n for n in names if n and len(n) >= 3}
    if not names:
        raise HarnessError("cannot determine the local user name for the host-path scan")
    return sorted(names)


def host_path_findings(text: str, usernames: Sequence[str]) -> List[str]:
    out = []
    for p in _HOST_PATTERNS:
        m = p.search(text)
        if m:
            out.append(f"host path pattern near {text[max(0, m.start() - 10): m.end() + 10]!r}")
    for u in usernames:
        if re.search(r"(?<![A-Za-z0-9_])" + re.escape(u) + r"(?![A-Za-z0-9_])", text, re.IGNORECASE):
            out.append("local user name present")
    return out


# ----------------------------------------------------------------------------------------------------- environment
def parse_lock(path: Path) -> Dict[str, str]:
    pins: Dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if "==" not in line:
            raise HarnessError(f"lockfile line is not a pin: {line!r}")
        n, v = line.split("==", 1)
        pins[n.strip()] = v.strip()
    return pins


def check_lock_installed(pins: Dict[str, str]) -> List[str]:
    bad = []
    for name, want in pins.items():
        try:
            have = importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:
            bad.append(f"{name}: not installed (want {want})")
            continue
        if have != want:
            bad.append(f"{name}: installed {have}, want {want}")
    return bad


def git_state(start: Path) -> Optional[str]:
    try:
        head = subprocess.run(["git", "rev-parse", "HEAD"], cwd=start, capture_output=True, text=True, timeout=20)
        if head.returncode != 0:
            return None
        dirty = subprocess.run(["git", "status", "--porcelain"], cwd=start, capture_output=True, text=True, timeout=60)
        return head.stdout.strip() + ("+uncommitted-changes" if dirty.stdout.strip() else "")
    except Exception:
        return None


# ------------------------------------------------------------------------------------------------- stream handling
def read_stream(jsonl: Path, *, expected_rows: int, train_rows: int, dt_min: int, dt_max: int,
                parse, checks: Checks) -> Tuple[List[Tuple[int, bytes, Any]], int]:
    """Parse every record with the serving validator. Returns (window rows, total rows).

    Window rows are ``(stream_position, value_bytes, FeatureVector)`` for rows whose dt lies in [dt_min, dt_max].
    Raises HarnessError on a structural problem; ordering and window shape are recorded as checks.
    """
    window: List[Tuple[int, bytes, Any]] = []
    total = 0
    prev: Optional[Tuple[int, int]] = None
    increasing = True
    first_bad_order: Optional[int] = None
    train_ok = True
    after_ok = True
    id_ok = True
    with open(jsonl, "r", encoding="utf-8", newline="\n") as f:
        for line_no, line in enumerate(f):
            try:
                rec = json.loads(line)
            except ValueError:
                raise HarnessError(f"dump line {line_no}: not JSON") from None
            if (not isinstance(rec, dict) or rec.get("offset") != line_no or rec.get("partition") != 0
                    or not isinstance(rec.get("value"), str)):
                raise HarnessError(f"dump line {line_no}: unexpected framing or offset")
            vb = rec["value"].encode("utf-8")
            if rec.get("value_len") != len(vb) or rec.get("value_sha256") != sha256_bytes(vb):
                raise HarnessError(f"dump line {line_no}: value length/hash mismatch")
            try:
                vec = parse(vb)
            except Exception as e:  # the serving validator must accept the entire real stream
                raise HarnessError(f"dump offset {line_no}: serving validator rejected the record "
                                   f"({type(e).__name__}: {e})") from None
            total += 1
            if not (vec.transaction_id.isascii() and vec.transaction_id.isdigit()):
                id_ok = False
                continue
            key = (vec.transaction_dt, int(vec.transaction_id))
            if prev is not None and not key > prev and increasing:
                increasing, first_bad_order = False, line_no
            prev = key
            in_window = dt_min <= vec.transaction_dt <= dt_max
            if line_no < train_rows and vec.transaction_dt >= dt_min:
                train_ok = False
            if line_no >= train_rows and not in_window:
                after_ok = False
            if in_window:
                window.append((line_no, vb, vec))
    checks.add("S2.parse", "every dump record accepted by the serving validator", True, {"records": total})
    checks.add("S2.ids", "every transaction_id is a canonical decimal string", id_ok)
    checks.add("S2.order", "stream strictly increasing in (transaction_dt, numeric transaction_id)", increasing,
               {"first_violation_offset": first_bad_order})
    checks.add("S2.window", "VALIDATION rows (dt in window) are exactly the tail offsets",
               train_ok and after_ok and [w[0] for w in window] == list(range(train_rows, expected_rows)),
               {"rows_in_window": len(window), "first_offset": window[0][0] if window else None,
                "last_offset": window[-1][0] if window else None})
    return window, total


def sample_indices(n: int, step: int, extra: Sequence[int]) -> List[int]:
    idx = {0, n - 1} | set(range(0, n, step)) | set(extra)
    return sorted(i for i in idx if 0 <= i < n)


# ------------------------------------------------------------------------------------------------------------ run
def run(a: argparse.Namespace, *, module_registry=None) -> Tuple[Dict[str, Any], int]:
    from fastapi.testclient import TestClient
    from api.app import create_app
    from api.settings import Settings
    from inference.schema import parse_score_request

    checks = Checks()
    root = Path(__file__).resolve().parent

    # --- environment
    lock = Path(a.lockfile)
    if not lock.is_file():
        raise HarnessError("lockfile not found")
    pins = parse_lock(lock)
    bad = check_lock_installed(pins)
    if bad:
        raise HarnessError("installed packages differ from the serving lockfile: " + "; ".join(bad[:5]))
    checks.add("S0.env", "installed packages match requirements.serving.lock.txt", True,
               {"pinned_packages": len(pins), "lockfile_sha256_lf": sha256_lf(lock.read_bytes()),
                "lockfile_sha256_raw": sha256_bytes(lock.read_bytes())})

    # --- pinned ledgers
    parity, parity_sha = load_pinned_json(Path(a.parity_ledger), a.parity_ledger_sha256_lf, "stream-parity ledger")
    evall, eval_sha = load_pinned_json(Path(a.eval_ledger), a.eval_ledger_sha256_lf, "evaluation ledger")
    ref_pred = unique_value(evall, "prediction_vector_sha256")
    if ref_pred != a.expected_prediction_sha256:
        raise HarnessError("prediction_vector_sha256 in the evaluation ledger differs from --expected-prediction-sha256")
    pr_ok = (parity.get("kind") == "m6_stream_parity" and parity.get("status") == "passed"
             and parity.get("failed_gating_checks") == [] and parity.get("labels_loaded") is False
             and parity.get("matrix_sha256") == a.expected_matrix_sha256)
    rows = parity.get("rows", {})
    pr_ok = pr_ok and rows == {"total": a.expected_rows, "train": a.train_rows, "validation": a.validation_rows}
    if not pr_ok:
        raise HarnessError("stream-parity ledger is not a passed, label-free parity run for the expected matrix and row counts")
    checks.add("S1.parity_ledger", "stream-parity ledger pinned, passed, label-free, matrix and row counts as expected", True,
               {"matrix_sha256": parity["matrix_sha256"]})
    checks.add("S1.eval_ledger", "evaluation ledger pinned; recorded prediction hash equals the expected hash", True,
               {"prediction_vector_sha256": ref_pred})

    # --- dump integrity
    jsonl, meta_path = Path(a.features_jsonl), Path(a.features_meta)
    if not jsonl.is_file() or not meta_path.is_file():
        raise HarnessError("features dump or its meta file not found")
    dump_sha = sha256_file(jsonl)
    if dump_sha != a.expected_features_sha256:
        raise HarnessError(f"features dump SHA-256 {dump_sha} does not match the pin")
    meta_raw = meta_path.read_bytes()
    try:
        meta = json.loads(meta_raw.decode("utf-8"))
    except ValueError:
        raise HarnessError("features meta is not valid JSON") from None
    fp = (meta.get("fingerprint_pre_scan"), meta.get("fingerprint_dump_pass"), meta.get("fingerprint_post_scan"))
    meta_ok = (meta.get("schema") == DUMP_META_SCHEMA and meta.get("partition_count") == 1
               and meta.get("record_count") == a.expected_rows and meta.get("expected_count") == a.expected_rows
               and meta.get("dump_file") == jsonl.name and meta.get("dump_file_sha256") == dump_sha
               and fp[0] is not None and fp[0] == fp[1] == fp[2])
    dump_in = parity.get("inputs", {}).get("features_dump", {})
    meta_in = parity.get("inputs", {}).get("features_meta", {})
    bind_ok = (dump_in.get("sha256") == dump_sha and dump_in.get("file") == jsonl.name
               and meta_in.get("sha256") in (sha256_bytes(meta_raw), sha256_lf(meta_raw)))
    if not (meta_ok and bind_ok):
        raise HarnessError("features meta is inconsistent, or the dump is not the one the stream-parity ledger verified")
    checks.add("S1.dump", "features dump hash pinned; meta consistent; bound to the dump the parity run verified", True,
               {"sha256": dump_sha, "records": a.expected_rows, "fingerprint": fp[0]})

    # --- serving app (real startup verification)
    settings = Settings(model_dir=Path(a.model_dir), fit_ledger=Path(a.fit_ledger),
                        fit_ledger_sha256_lf=a.fit_ledger_sha256_lf)
    with TestClient(create_app(settings)) as client:
        loaded = client.app.state.loaded
        scorer = client.app.state.scorer
        health = client.get("/health")
        checks.add("S3.health", "service started, verified artifacts, /health is 200", health.status_code == 200,
                   {k: health.json().get(k) for k in ("model_id", "model_sha256", "card4_vocabulary_sha256",
                                                     "frequency_table_version", "scikit_learn_version")})

        def parse(b: bytes):
            return parse_score_request(b, expected_feature_contract_version=loaded.feature_contract_version,
                                       expected_frequency_table_version=loaded.frequency_table_version)

        window, total = read_stream(jsonl, expected_rows=a.expected_rows, train_rows=a.train_rows,
                                    dt_min=a.dt_min, dt_max=a.dt_max, parse=parse, checks=checks)
        checks.add("S2.counts", "stream and window row counts", total == a.expected_rows and len(window) == a.validation_rows,
                   {"stream_rows": total, "validation_rows": len(window)})

        # --- Tier A
        vectors = [w[2] for w in window]
        proba = scorer.score(vectors)
        got_hash = prediction_vector_sha256(proba)
        checks.add("A.hash", "Tier A: batch prediction vector SHA-256 equals the evaluation ledger's", got_hash == ref_pred,
                   {"computed": got_hash, "expected": ref_pred, "n": int(proba.shape[0]),
                    "first5_bits": [f64_bits(float(x)) for x in proba[:5]],
                    "last5_bits": [f64_bits(float(x)) for x in proba[-5:]]})

        # --- Tier B
        pos_to_idx = {w[0]: i for i, w in enumerate(window)}
        cap_ids, extra = [], []
        cap_ok = True
        for r in parity.get("cap_boundary_rows", {}).get("rows", []):
            if r.get("split") != "VALIDATION":
                continue
            i = pos_to_idx.get(r.get("stream_position"))
            if i is None or window[i][2].transaction_id != r.get("transaction_id"):
                cap_ok = False
                continue
            extra.append(i)
            cap_ids.append(r["transaction_id"])
        checks.add("B.cap_rows", "VALIDATION cap-boundary rows located in the stream at the recorded positions",
                   cap_ok and len(cap_ids) > 0, {"count": len(cap_ids), "transaction_ids": cap_ids})
        idx = sample_indices(len(window), a.sample_step, extra)
        mismatches: List[Dict[str, Any]] = []
        for i in idx:
            pos, vb, vec = window[i]
            r = client.post("/v1/score", content=vb)
            body = r.json() if r.status_code == 200 else {}
            ok = (r.status_code == 200 and body.get("transaction_id") == vec.transaction_id
                  and body.get("model_id") == loaded.model_id and body.get("model_sha256") == loaded.model_sha256
                  and isinstance(body.get("fraud_probability"), float)
                  and f64_bits(body["fraud_probability"]) == f64_bits(float(proba[i])))
            if not ok:
                mismatches.append({"stream_position": pos, "transaction_id": vec.transaction_id,
                                   "status": r.status_code,
                                   "http_bits": f64_bits(body["fraud_probability"]) if isinstance(body.get("fraud_probability"), float) else None,
                                   "batch_bits": f64_bits(float(proba[i]))})
        checks.add("B.single_row", "Tier B: single-row HTTP responses bit-identical to the batch vector", not mismatches,
                   {"sampled": len(idx), "sample_step": a.sample_step, "mismatches": len(mismatches),
                    "first_mismatches": mismatches[:5]})

    # --- label-free proof
    loaded_mods = forbidden_modules_loaded(module_registry)
    checks.add("L.no_labels", "no label/evaluation/training module was imported in this process", not loaded_mods,
               {"loaded": loaded_mods})

    failed = checks.failed_gating
    entry: Dict[str, Any] = {
        "schema": SCHEMA, "kind": KIND, "run_id": a.run_id,
        "created_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "status": "passed" if not failed else "failed", "failed_gating_checks": failed,
        "labels_loaded": bool(loaded_mods),
        "checks": checks.items,
        "inputs": {
            "features_dump": {"file": jsonl.name, "sha256": dump_sha},
            "features_meta": {"file": meta_path.name, "sha256": sha256_bytes(meta_raw)},
            "stream_parity_ledger": {"file": Path(a.parity_ledger).name, "sha256_lf": parity_sha},
            "evaluation_ledger": {"file": Path(a.eval_ledger).name, "sha256_lf": eval_sha},
            "fit_ledger": {"file": Path(a.fit_ledger).name, "sha256_lf": loaded.fit_ledger_sha256_lf},
            "serving_lockfile": {"file": lock.name, "sha256_lf": sha256_lf(lock.read_bytes())},
        },
        "serving": {
            "model_id": loaded.model_id, "model_sha256": loaded.model_sha256,
            "card4_vocabulary_sha256": loaded.card4_vocabulary_sha256,
            "frequency_table_version": loaded.frequency_table_version,
            "feature_contract_version": loaded.feature_contract_version,
            "scikit_learn_version": loaded.scikit_learn_version,
        },
        "windows": {"stream_rows": a.expected_rows, "train_rows": a.train_rows, "validation_rows": a.validation_rows,
                    "validation_dt_min": a.dt_min, "validation_dt_max": a.dt_max},
        "arithmetic_rules": {"floats": "IEEE-754 bit patterns, sign of zero included", "tolerances": "none"},
        "environment": {"python": platform.python_version(), "platform": platform.platform(),
                        "direct_pins_installed": {n: importlib.metadata.version(n) for n in sorted(pins)}},
        "harness": {"git_commit": git_state(root), "module_sha256_lf_normalized": sha256_lf(Path(__file__).read_bytes())},
        "scope_note": ("Label-free. Establishes that the serving path reproduces the ordinal-1 VALIDATION prediction "
                       "vector bit-for-bit. Not a latency, TRAIN-window or model-quality result."),
    }
    return entry, (0 if not failed else 1)


def write_entry(entry: Dict[str, Any], ledger_dir: Path) -> Path:
    text = json.dumps(entry, indent=2, sort_keys=True) + "\n"
    findings = host_path_findings(text, local_usernames())
    if findings:
        raise HarnessError("host-path/user-name hygiene scan failed; nothing written: " + "; ".join(findings))
    ledger_dir.mkdir(parents=True, exist_ok=True)
    path = ledger_dir / f"{entry['run_id']}.json"
    try:
        f = open(path, "x", encoding="utf-8", newline="\n")  # exclusive create: never overwrites
    except FileExistsError:
        raise HarnessError(f"refusing to overwrite existing {path.name}") from None
    with f:
        f.write(text)
    return path


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    r = ap.add_argument
    r("--run-id", required=True)
    r("--features-jsonl", type=Path, required=True)
    r("--features-meta", type=Path, required=True)
    r("--expected-features-sha256", required=True)
    r("--parity-ledger", type=Path, required=True)
    r("--parity-ledger-sha256-lf", required=True)
    r("--expected-matrix-sha256", required=True)
    r("--eval-ledger", type=Path, required=True)
    r("--eval-ledger-sha256-lf", required=True)
    r("--expected-prediction-sha256", required=True)
    r("--fit-ledger", type=Path, required=True)
    r("--fit-ledger-sha256-lf", required=True)
    r("--model-dir", type=Path, required=True)
    r("--lockfile", type=Path, required=True)
    r("--ledger-dir", type=Path, required=True)
    r("--expected-rows", type=int, default=DEFAULT_ROWS_TOTAL)
    r("--train-rows", type=int, default=DEFAULT_ROWS_TRAIN)
    r("--validation-rows", type=int, default=DEFAULT_ROWS_VALIDATION)
    r("--dt-min", type=int, default=DEFAULT_DT_MIN)
    r("--dt-max", type=int, default=DEFAULT_DT_MAX)
    r("--sample-step", type=int, default=DEFAULT_SAMPLE_STEP)
    return ap


def main(argv: Optional[Sequence[str]] = None) -> int:
    a = build_parser().parse_args(argv)
    try:
        entry, code = run(a)
        path = write_entry(entry, a.ledger_dir)
    except HarnessError as e:
        print(f"SERVING PARITY: CANNOT VERIFY: {e}", file=sys.stderr)
        return 2
    except Exception as e:  # startup verification failures of the service itself (ArtifactError etc.)
        print(f"SERVING PARITY: SERVICE STARTUP/RUN FAILED: {type(e).__name__}: {e}", file=sys.stderr)
        return 2
    failed = entry["failed_gating_checks"]
    print(f"{entry['status'].upper()}: {len(entry['checks'])} checks, failed gating: {failed or 'none'}")
    for c in entry["checks"]:
        print(f"  [{'ok' if c['passed'] else 'FAIL'}] {c['id']}: {c['name']}")
    print(f"ledger entry: {path.name}")
    return code


if __name__ == "__main__":
    sys.exit(main())
