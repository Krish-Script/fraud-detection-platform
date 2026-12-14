"""Experiment ledger helpers (docs/experiments/m6_baseline_spec.md section 8).

One JSON file per run, created exclusively so an existing entry can never be overwritten. A model binary is
never committed; its SHA-256 is recorded here instead.
"""
from __future__ import annotations

import hashlib
import json
import platform
import re
from importlib import metadata
from pathlib import Path
from typing import Dict, List

# The direct pins of spec section 2 (the lockfile pins everything else).
DIRECT_PINS = ("numpy", "pandas", "scikit-learn", "joblib", "pytest", "fastapi", "scipy", "narwhals",
               "threadpoolctl", "pydantic", "starlette")


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def sha256_file_lf_normalized(path: Path) -> str:
    """SHA-256 after converting CRLF to LF. Labeled as such wherever it is recorded."""
    return sha256_bytes(Path(path).read_bytes().replace(b"\r\n", b"\n"))


def canonical_json(obj) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def _norm(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def parse_lockfile(path: Path) -> Dict[str, str]:
    pins: Dict[str, str] = {}
    for line in Path(path).read_text(encoding="utf-8").splitlines():
        line = line.split("#", 1)[0].strip()
        if not line or line.startswith("-"):
            continue
        m = re.fullmatch(r"([A-Za-z0-9_.\-]+)==([A-Za-z0-9_.+!\-]+)", line)
        if not m:
            raise ValueError(f"{path}: unsupported lockfile line {line!r} (only name==version is accepted)")
        name = _norm(m.group(1))
        if name in pins:
            raise ValueError(f"{path}: duplicate pin for {name}")
        pins[name] = m.group(2)
    return pins


def check_environment(lock_path: Path, expected_python: str) -> List[str]:
    """Returns human-readable mismatches between the running interpreter/packages and the lockfile."""
    problems: List[str] = []
    if platform.python_version() != expected_python:
        problems.append(f"python {platform.python_version()} != expected {expected_python}")
    for name, want in parse_lockfile(lock_path).items():
        try:
            got = metadata.version(name)
        except metadata.PackageNotFoundError:
            problems.append(f"{name}: pinned {want}, not installed")
            continue
        if got != want:
            problems.append(f"{name}: installed {got} != pinned {want}")
    return problems


def environment_record(lock_path: Path, expected_python: str) -> Dict[str, object]:
    pins = parse_lockfile(lock_path)
    missing_direct = [n for n in DIRECT_PINS if n not in pins]
    if missing_direct:
        raise ValueError(f"lockfile does not pin direct dependencies: {missing_direct}")
    rec: Dict[str, object] = {
        "python": platform.python_version(),
        "expected_python": expected_python,
        "platform": platform.platform(),
        "lockfile_sha256_raw_bytes": sha256_file(lock_path),
        "lockfile_sha256_lf_normalized": sha256_file_lf_normalized(lock_path),
        "lockfile_pinned_packages": len(pins),
        "direct_pins_installed": {n: metadata.version(n) for n in DIRECT_PINS},
    }
    try:
        from threadpoolctl import threadpool_info
        rec["threadpools"] = [{k: v for k, v in d.items() if k in ("internal_api", "num_threads", "version")}
                              for d in threadpool_info()]
    except Exception as e:  # recorded, never fatal
        rec["threadpools"] = f"unavailable: {e}"
    return rec


def write_entry(ledger_dir: Path, run_id: str, entry: Dict[str, object]) -> Path:
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._\-]*", run_id):
        raise ValueError(f"unsafe run_id {run_id!r}")
    ledger_dir.mkdir(parents=True, exist_ok=True)
    path = ledger_dir / f"{run_id}.json"
    with open(path, "x", encoding="utf-8", newline="\n") as f:  # exclusive create
        json.dump(entry, f, indent=2, sort_keys=True)
        f.write("\n")
    return path


def count_entries(ledger_dir: Path, kind: str) -> int:
    n = 0
    if ledger_dir.is_dir():
        for p in sorted(ledger_dir.glob("*.json")):
            try:
                if json.loads(p.read_text(encoding="utf-8")).get("kind") == kind:
                    n += 1
            except (OSError, ValueError):
                continue
    return n
