"""The serving path must not be able to reach labels: static scan plus a clean-interpreter import check."""
import ast
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FORBIDDEN = ("features.label_gate", "training.evaluate", "training.train_baseline", "training.inputs")


def _imports(path: Path):
    tree = ast.parse(path.read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for a in node.names:
                yield a.name
        elif isinstance(node, ast.ImportFrom) and node.module:
            yield node.module
            for a in node.names:
                yield f"{node.module}.{a.name}"


def test_serving_sources_do_not_import_label_or_training_code():
    files = sorted((ROOT / "inference").glob("*.py")) + sorted((ROOT / "api").glob("*.py"))
    assert files
    bad = [(f.name, m) for f in files for m in _imports(f)
           if m in FORBIDDEN or m.startswith("training") or "label_gate" in m]
    assert not bad, bad


def test_importing_the_app_loads_no_label_module():
    code = ("import sys; import api.app, inference.artifacts, inference.scorer, inference.schema; "
            f"bad=[m for m in {list(FORBIDDEN)!r} if m in sys.modules]; "
            "print('LOADED:'+','.join(bad)); sys.exit(1 if bad else 0)")
    r = subprocess.run([sys.executable, "-c", code], cwd=ROOT, capture_output=True, text=True)
    assert r.returncode == 0, r.stdout + r.stderr
