"""Strict parsing and validation of one ``feature.vector`` message (inter-service contract §3, §4.2).

The request body is the raw Kafka value. It is parsed here, not by framework body binding, because binding cannot
enforce the rules the contract requires: duplicate keys, ``NaN``/``Infinity`` tokens, and float-literal typing.

Two failure classes, kept apart on purpose (contract §4.2):
  * ``InvalidRequest``  -> HTTP 422: this message is bad; the caller skips it.
  * ``VersionMismatch`` -> HTTP 409: the message is well formed but built for a different contract/model; this is
    systemic and the caller stops.
The three version fields are examined before anything else so a version-skewed message is never reported as a
per-message defect.

This module imports no model, label or evaluation code.
"""
from __future__ import annotations

import json
import math
import re
from dataclasses import dataclass
from typing import Any, Dict, Optional

MAX_BODY_BYTES = 65_536
SUPPORTED_SCHEMA_MAJOR = 1

FLOAT_FIELDS = (
    "freq_card1", "freq_card2", "freq_card3", "freq_card5", "freq_addr1", "freq_addr2",
    "transaction_amt", "amount_zscore_vs_entity_history",
)
FREQ_FIELDS = FLOAT_FIELDS[:6]
INT_FIELDS = ("txn_count_1h", "txn_count_24h", "time_since_entity_last_txn_seconds")
BOOL_FIELDS = (
    "identity_info_present", "entity_key_has_missing_component",
    "entity_amount_history_sufficient", "entity_has_prior_txn",
)
STRING_FIELDS = ("schema_version", "feature_contract_version", "frequency_table_version",
                 "transaction_id", "computed_at_utc")
REQUIRED_FIELDS = STRING_FIELDS + ("transaction_dt", "card4") + FLOAT_FIELDS + INT_FIELDS + BOOL_FIELDS

_INT64_MIN, _INT64_MAX = -(2 ** 63), 2 ** 63 - 1
_SEMVER = re.compile(r"\A(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\Z")


class InvalidRequest(ValueError):
    """A per-message defect (HTTP 422)."""


class VersionMismatch(Exception):
    """A well-formed message for a different contract, schema major or model pairing (HTTP 409)."""

    def __init__(self, field: str, expected: str, got: str):
        super().__init__(f"{field}: expected {expected}, got {got}")
        self.field = field


class _FloatLiteral(float):
    """A number that appeared in the JSON text with a fraction or exponent. ``1`` stays ``int``; ``1.0`` becomes this."""
    __slots__ = ()


def _no_constant(token: str):
    raise InvalidRequest(f"JSON constant {token} is not allowed")


def _no_duplicates(pairs):
    obj: Dict[str, Any] = {}
    for key, value in pairs:
        if key in obj:
            raise InvalidRequest(f"duplicate JSON key {key!r}")
        obj[key] = value
    return obj


def loads_strict(body: bytes) -> Dict[str, Any]:
    """Strict UTF-8 JSON object: no BOM, no duplicate keys, no NaN/Infinity tokens; floats typed ``_FloatLiteral``."""
    if len(body) > MAX_BODY_BYTES:
        raise InvalidRequest(f"body exceeds {MAX_BODY_BYTES} bytes")
    try:
        text = body.decode("utf-8")
    except UnicodeDecodeError:
        raise InvalidRequest("body is not valid UTF-8") from None
    try:
        obj = json.loads(text, object_pairs_hook=_no_duplicates, parse_float=_FloatLiteral,
                         parse_constant=_no_constant)
    except InvalidRequest:
        raise
    except (ValueError, RecursionError) as e:
        raise InvalidRequest(f"body is not valid JSON ({type(e).__name__})") from None
    if not isinstance(obj, dict):
        raise InvalidRequest("top-level JSON value must be an object")
    return obj


@dataclass(frozen=True)
class FeatureVector:
    transaction_id: str
    transaction_dt: int
    schema_version: str
    feature_contract_version: str
    frequency_table_version: str
    freq_card1: float
    freq_card2: float
    freq_card3: float
    freq_card5: float
    freq_addr1: float
    freq_addr2: float
    transaction_amt: float
    card4: Optional[str]
    identity_info_present: bool
    entity_key_has_missing_component: bool
    amount_zscore_vs_entity_history: float
    entity_amount_history_sufficient: bool
    txn_count_1h: int
    txn_count_24h: int
    entity_has_prior_txn: bool
    time_since_entity_last_txn_seconds: int


def _is_int(v: Any) -> bool:
    return type(v) is int  # excludes bool


def parse_score_request(body: bytes, *, expected_feature_contract_version: str,
                        expected_frequency_table_version: str) -> FeatureVector:
    obj = loads_strict(body)

    # 1. Version fields first (409 beats 422 for a version-skewed message).
    for name in ("schema_version", "feature_contract_version", "frequency_table_version"):
        if name not in obj:
            raise InvalidRequest(f"missing field {name!r}")
        if type(obj[name]) is not str or obj[name] == "":
            raise InvalidRequest(f"field {name!r} must be a non-empty string")
    m = _SEMVER.match(obj["schema_version"])
    if not m:
        raise InvalidRequest("field 'schema_version' must be MAJOR.MINOR.PATCH")
    if int(m.group(1)) != SUPPORTED_SCHEMA_MAJOR:
        raise VersionMismatch("schema_version", f"major {SUPPORTED_SCHEMA_MAJOR}", obj["schema_version"])
    if obj["feature_contract_version"] != expected_feature_contract_version:
        raise VersionMismatch("feature_contract_version", expected_feature_contract_version,
                              obj["feature_contract_version"])
    if obj["frequency_table_version"] != expected_frequency_table_version:
        raise VersionMismatch("frequency_table_version", expected_frequency_table_version,
                              obj["frequency_table_version"])

    # 2. Everything else (422).
    for name in REQUIRED_FIELDS:
        if name not in obj:
            raise InvalidRequest(f"missing field {name!r}")
    for name in ("transaction_id", "computed_at_utc"):
        if type(obj[name]) is not str or obj[name] == "":
            raise InvalidRequest(f"field {name!r} must be a non-empty string")
    dt = obj["transaction_dt"]
    if not _is_int(dt) or not (_INT64_MIN <= dt <= _INT64_MAX):
        raise InvalidRequest("field 'transaction_dt' must be a JSON integer (int64)")
    card4 = obj["card4"]
    if card4 is not None and type(card4) is not str:
        raise InvalidRequest("field 'card4' must be a string or null")

    floats: Dict[str, float] = {}
    for name in FLOAT_FIELDS:
        v = obj[name]
        if type(v) is not _FloatLiteral:
            raise InvalidRequest(f"field {name!r} must be a JSON float literal (for example 1.0, not 1)")
        if not math.isfinite(v):
            raise InvalidRequest(f"field {name!r} must be finite")
        floats[name] = float(v)
    for name in FREQ_FIELDS:
        if not (0.0 < floats[name] <= 1.0):
            raise InvalidRequest(f"field {name!r} must be in (0, 1]")

    ints: Dict[str, int] = {}
    for name in INT_FIELDS:
        v = obj[name]
        if not _is_int(v):
            raise InvalidRequest(f"field {name!r} must be a JSON integer")
        ints[name] = v
    bools: Dict[str, bool] = {}
    for name in BOOL_FIELDS:
        v = obj[name]
        if type(v) is not bool:
            raise InvalidRequest(f"field {name!r} must be a JSON boolean")
        bools[name] = v

    # 3. Invariants locked by feature contract §D / inter-service contract §3.
    z = floats["amount_zscore_vs_entity_history"]
    if not bools["entity_amount_history_sufficient"] and not (z == 0.0 and math.copysign(1.0, z) == 1.0):
        raise InvalidRequest("amount_zscore_vs_entity_history must be +0.0 when entity_amount_history_sufficient is false")
    if ints["txn_count_1h"] < 0 or ints["txn_count_24h"] < 0:
        raise InvalidRequest("txn counts must be >= 0")
    ts = ints["time_since_entity_last_txn_seconds"]
    if bools["entity_has_prior_txn"]:
        if ts < 0:
            raise InvalidRequest("time_since_entity_last_txn_seconds must be >= 0 when entity_has_prior_txn is true")
    else:
        if ts != -1 or ints["txn_count_1h"] != 0 or ints["txn_count_24h"] != 0:
            raise InvalidRequest("when entity_has_prior_txn is false, time_since must be -1 and both counts 0")

    return FeatureVector(
        transaction_id=obj["transaction_id"], transaction_dt=dt,
        schema_version=obj["schema_version"], feature_contract_version=obj["feature_contract_version"],
        frequency_table_version=obj["frequency_table_version"],
        card4=card4, **floats, **ints, **bools,
    )
