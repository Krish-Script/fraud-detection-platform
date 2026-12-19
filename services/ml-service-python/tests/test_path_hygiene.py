"""features.path_hygiene: host-path and local-username detection for tracked JSON (stdlib only)."""
from __future__ import annotations

import getpass
from pathlib import Path

import pytest

from features import path_hygiene as ph


@pytest.mark.parametrize("text", [
    "C:\\Users\\someone\\x.csv", "c:/work/x", "see D:\\a", "\\\\server\\share\\x", "/home/someone/x", "/Users/someone/x",
    "/tmp/scratch/x", "at /var/log/x now", "'/root/x'", "path=/opt/x", "(/etc/passwd)", "/mnt/c/Users/x",
    "path:C:\\Users\\someone\\data.csv", "path:/home/someone/x",
])
def test_host_paths_are_found(text):
    assert ph.host_leaks({"k": text}, []) == [("$.k", "host_path")]


@pytest.mark.parametrize("text", ["a/b/c", "data/derived/m6_parity/r01", "ratio 1/2", "http-like: x", "C", "usr/bin", "12:30"])
def test_ordinary_text_is_not_a_host_path(text):
    assert ph.host_leaks({"k": text}, []) == []


@pytest.mark.parametrize("name,text,found", [
    ("al", "owner: al", True), ("al", "al", True), ("al", "path al/x", True), ("al", "C_al_x", True),
    ("al", "(al)", True), ("AL", "al", True), ("al", "AL.", True),
    ("al", "alphabet", False), ("al", "balance", False), ("al", "al2", False), ("al", "2al", False),
    ("a.b", "a.b", True), ("a.b", "axb", False),
    ("jo", "jo", True), ("jo", "join", False), ("j", "j", True), ("j", "jar", False),
    ("zq-user", "by zq-user today", True), ("zq-user", "zq-users", False),
])
def test_username_matching_is_whole_token_and_never_skips_short_names(name, text, found):
    assert bool(ph.host_leaks({"k": text}, [name])) is found


def test_every_key_and_value_at_any_depth_is_checked_and_matched_text_is_never_returned():
    tree = {"outer": [{"inner": ["ok", "run by zq-user"]}, ("t", "/home/someone/y")],
            "zq-user": 1, "C:\\Users\\someone": {"x": 2}}
    got = ph.host_leaks(tree, ["zq-user"])
    assert set(got) == {("$.outer[0].inner[1]", "username"), ("$.outer[1][1]", "host_path"),
                        ("$.<key>", "username"), ("$.<key>", "host_path")}
    assert not any("zq-user" in w or "someone" in w for w, _ in got)
    assert all("zq-user" not in f and "someone" not in f for f in ph.host_path_findings(tree, ["zq-user"]))


def test_blank_forbidden_entries_are_ignored_not_matched_everywhere():
    assert ph.host_leaks({"k": "anything"}, ["", "  "]) == []


def test_non_string_leaves_are_ignored():
    assert ph.host_leaks({"a": 1, "b": 2.5, "c": None, "d": True, "e": [1, 2]}, ["al"]) == []


def _clean_env(monkeypatch):
    for v in ("USERNAME", "USER", "LOGNAME"):
        monkeypatch.delenv(v, raising=False)


def test_local_usernames_collects_every_source_and_dedupes_case_insensitively(monkeypatch, tmp_path):
    _clean_env(monkeypatch)
    monkeypatch.setattr(getpass, "getuser", lambda: "Alice")
    monkeypatch.setenv("USERNAME", "alice")
    monkeypatch.setenv("USER", "alice2")
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: tmp_path / "Al"))
    assert ph.local_usernames() == ["Alice", "alice2", "Al"]


def test_short_usernames_are_returned_not_filtered(monkeypatch):
    _clean_env(monkeypatch)
    monkeypatch.setattr(getpass, "getuser", lambda: "al")
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: Path("/")))
    assert "al" in ph.local_usernames()


def test_no_determinable_username_fails_closed(monkeypatch):
    _clean_env(monkeypatch)

    def boom():
        raise OSError("no passwd entry")
    monkeypatch.setattr(getpass, "getuser", boom)
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: (_ for _ in ()).throw(RuntimeError("no home"))))
    with pytest.raises(ph.HygieneError):
        ph.local_usernames()


def test_scrub_replaces_paths():
    assert "someone" not in ph.scrub("failed at C:\\Users\\someone\\x.csv and /home/someone/y")
