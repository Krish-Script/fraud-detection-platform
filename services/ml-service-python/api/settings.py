"""Service configuration from the environment. All three variables are required and have no defaults (fail closed)."""
from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Mapping, Optional

_HEX64 = re.compile(r"\A[0-9a-f]{64}\Z")


class SettingsError(RuntimeError):
    pass


@dataclass(frozen=True)
class Settings:
    model_dir: Path
    fit_ledger: Path
    fit_ledger_sha256_lf: str

    @classmethod
    def from_env(cls, environ: Optional[Mapping[str, str]] = None) -> "Settings":
        env = os.environ if environ is None else environ
        missing = [k for k in ("FRAUD_MODEL_DIR", "FRAUD_FIT_LEDGER", "FRAUD_FIT_LEDGER_SHA256_LF") if not env.get(k)]
        if missing:
            raise SettingsError("required environment variable(s) not set: " + ", ".join(missing))
        pin = env["FRAUD_FIT_LEDGER_SHA256_LF"].strip().lower()
        if not _HEX64.match(pin):
            raise SettingsError("FRAUD_FIT_LEDGER_SHA256_LF must be 64 lowercase hex characters")
        return cls(model_dir=Path(env["FRAUD_MODEL_DIR"]), fit_ledger=Path(env["FRAUD_FIT_LEDGER"]),
                   fit_ledger_sha256_lf=pin)
