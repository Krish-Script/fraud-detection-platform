"""Host-path and local-username hygiene for tracked JSON (stdlib only).

Used by experiments/e5_transaction_events_order.py and features/stream_parity.py immediately before they write a
tracked JSON file. Nothing here reads data files or talks to Kafka.

Rules:
  * Every key and every string value, at any depth, is checked.
  * A string is a host-path finding if it contains a Windows drive path, a UNC path, or a POSIX home/tmp-style path.
  * A string is a username finding if it contains a local username as a whole token: the characters immediately
    before and after the match must not be ASCII letters or digits (case-insensitive). "al" is found in
    "user al" and "C:\\al", but not in "alphabet". Short usernames are NOT skipped: skipping them would silently turn
    the check off for exactly the accounts most likely to be short.
  * If no local username can be determined, ``local_usernames`` raises: the caller must refuse to write rather
    than write unchecked.
  * Findings are reported as locations only. The matched text can itself be the leak and is never echoed.
"""
from __future__ import annotations

import getpass
import os
import re
from pathlib import Path
from typing import Any, List, Optional, Sequence, Tuple

HOST_PATH = re.compile(r"(?:^|[\s\"'=(,;:])(?:[A-Za-z]:[\\/]|/(?:home|Users|tmp|var|mnt|root|opt|etc|private|usr)/|\\\\)")


class HygieneError(Exception):
    pass


def scrub(text: str) -> str:
    """Replace anything that looks like a host path so it can never reach a tracked JSON file."""
    out = re.sub(r"[A-Za-z]:[\\/][^\s\"']*", "<path>", str(text))
    out = re.sub(r"\\\\[^\s\"']+", "<path>", out)
    out = re.sub(r"/(?:home|Users|tmp|var|mnt|root|opt|etc|private|usr)/[^\s\"']*", "<path>", out)
    return out


def local_usernames() -> List[str]:
    """Every distinct non-empty local username the process can see (account name, USERNAME/USER/LOGNAME, home dir
    name). Raises if there is none: an unchecked write is not an acceptable fallback."""
    found: List[str] = []

    def add(x: Any) -> None:
        x = str(x or "").strip()
        if x and x.lower() not in {f.lower() for f in found}:
            found.append(x)
    try:
        add(getpass.getuser())
    except Exception:
        pass
    for var in ("USERNAME", "USER", "LOGNAME"):
        add(os.environ.get(var))
    try:
        add(Path.home().name)
    except Exception:
        pass
    if not found:
        raise HygieneError("cannot determine the local username; refusing to write a tracked file that cannot be "
                           "checked for it")
    return found


def _token_regex(name: str) -> "re.Pattern[str]":
    return re.compile(r"(?<![A-Za-z0-9])" + re.escape(name) + r"(?![A-Za-z0-9])", re.I)


def host_leaks(obj: Any, forbid: Sequence[str]) -> List[Tuple[str, str]]:
    """[(location, kind)] for every host-path or username finding in the JSON tree, keys included.
    ``kind`` is 'host_path' or 'username'. The matched text is never returned; a flagged key is shown as <key>."""
    pats = [_token_regex(f) for f in forbid if f and str(f).strip()]
    hits: List[Tuple[str, str]] = []

    def kind_of(s: str) -> Optional[str]:
        if HOST_PATH.search(s):
            return "host_path"
        if any(p.search(s) for p in pats):
            return "username"
        return None

    def walk(o: Any, where: str) -> None:
        if isinstance(o, dict):
            for k, x in o.items():
                ks = str(k)
                bad = kind_of(ks)
                if bad:
                    hits.append((f"{where}.<key>", bad))
                walk(x, f"{where}.<key>" if bad else f"{where}.{ks}")
        elif isinstance(o, (list, tuple)):
            for i, x in enumerate(o):
                walk(x, f"{where}[{i}]")
        elif isinstance(o, str):
            bad = kind_of(o)
            if bad:
                hits.append((where, bad))
    walk(obj, "$")
    return hits


def host_path_findings(obj: Any, forbid: Sequence[str] = ()) -> List[str]:
    """Locations of findings (never the matched text); truthy when anything was found."""
    return [f"{where} ({kind})" for where, kind in host_leaks(obj, forbid)]
