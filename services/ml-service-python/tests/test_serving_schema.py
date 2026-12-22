"""Strict request parsing: 422 (bad message) versus 409 (version skew)."""
import pytest

try:
    from serving_support import BASE, FREQ_VERSION, encode, parse, vec
except ImportError:  # tests/ is a package in this checkout
    from tests.serving_support import BASE, FREQ_VERSION, encode, parse, vec

from inference.schema import MAX_BODY_BYTES, InvalidRequest, VersionMismatch, loads_strict


def test_valid_message_parses_and_keeps_exact_doubles():
    v = parse(encode(BASE))
    assert v.transaction_id == "3663549" and v.card4 == "visa" and v.txn_count_24h == 3
    assert v.freq_card1.hex() == (0.014221).hex()
    assert type(v.freq_card1) is float


def test_null_card4_and_extra_keys_are_accepted():
    d = vec(card4=None, some_future_field=[1, 2, {"x": 1}])
    assert parse(encode(d)).card4 is None


def test_freq_equal_to_one_is_valid():
    assert parse(encode(vec(freq_card1=1.0))).freq_card1 == 1.0


@pytest.mark.parametrize("body", [
    b'{"a":1,"a":2}',                                  # duplicate key (top level)
    b'{"x":{"a":1,"a":2}}',                            # duplicate key (nested)
    b'[]', b'"s"', b'1', b'null',                      # not an object
    b'{', b'', b'not json',
    b'\xff\xfe{}',                                     # not UTF-8
    b'\xef\xbb\xbf{}',                                 # BOM
])
def test_loads_strict_rejects(body):
    with pytest.raises(InvalidRequest):
        loads_strict(body)


@pytest.mark.parametrize("token", ["NaN", "Infinity", "-Infinity"])
def test_non_finite_tokens_rejected(token):
    text = encode(BASE).decode().replace('"freq_card1":0.014221', f'"freq_card1":{token}')
    with pytest.raises(InvalidRequest):
        parse(text.encode())


def test_overflowing_literal_rejected():
    text = encode(BASE).decode().replace('"transaction_amt":128.5', '"transaction_amt":1e999')
    with pytest.raises(InvalidRequest, match="finite"):
        parse(text.encode())


def test_oversize_body_rejected():
    with pytest.raises(InvalidRequest, match="exceeds"):
        loads_strict(b" " * (MAX_BODY_BYTES + 1))


@pytest.mark.parametrize("field", ["freq_card1", "freq_addr2", "transaction_amt", "amount_zscore_vs_entity_history"])
def test_int_literal_rejected_for_float_field(field):
    text = encode(BASE).decode()
    old = f'"{field}":{BASE[field]!r}'
    assert old in text
    with pytest.raises(InvalidRequest, match="float literal"):
        parse(text.replace(old, f'"{field}":1' if field.startswith("freq") else f'"{field}":0').encode())


@pytest.mark.parametrize("field,bad", [
    ("txn_count_1h", 1.0), ("txn_count_24h", True), ("transaction_dt", 7519002.0),
    ("time_since_entity_last_txn_seconds", "4521"),
    ("identity_info_present", 1), ("identity_info_present", "false"), ("entity_has_prior_txn", None),
    ("card4", 5), ("card4", True), ("transaction_id", 3663549), ("transaction_id", ""),
    ("computed_at_utc", None),
])
def test_wrong_types_rejected(field, bad):
    with pytest.raises(InvalidRequest):
        parse(encode(vec(**{field: bad})))


@pytest.mark.parametrize("field", ["freq_card3", "card4", "txn_count_1h", "transaction_dt", "computed_at_utc",
                                   "identity_info_present"])
def test_missing_required_field_rejected(field):
    d = vec()
    del d[field]
    with pytest.raises(InvalidRequest, match="missing"):
        parse(encode(d))


@pytest.mark.parametrize("value", [0.0, -0.1, 1.0000001, 2.0])
def test_freq_range(value):
    with pytest.raises(InvalidRequest, match=r"\(0, 1\]"):
        parse(encode(vec(freq_card2=value)))


def test_zscore_invariant_positive_zero_when_insufficient():
    parse(encode(vec(amount_zscore_vs_entity_history=0.0, entity_amount_history_sufficient=False)))
    text = encode(BASE).decode().replace('"amount_zscore_vs_entity_history":0.0', '"amount_zscore_vs_entity_history":-0.0')
    with pytest.raises(InvalidRequest, match=r"\+0\.0"):
        parse(text.encode())
    with pytest.raises(InvalidRequest, match=r"\+0\.0"):
        parse(encode(vec(amount_zscore_vs_entity_history=0.5, entity_amount_history_sufficient=False)))
    parse(encode(vec(amount_zscore_vs_entity_history=-0.5, entity_amount_history_sufficient=True)))


@pytest.mark.parametrize("over", [
    dict(entity_has_prior_txn=False, time_since_entity_last_txn_seconds=5, txn_count_1h=0, txn_count_24h=0),
    dict(entity_has_prior_txn=False, time_since_entity_last_txn_seconds=-1, txn_count_1h=1, txn_count_24h=1),
    dict(entity_has_prior_txn=False, time_since_entity_last_txn_seconds=-1, txn_count_1h=0, txn_count_24h=2),
    dict(entity_has_prior_txn=True, time_since_entity_last_txn_seconds=-1),
    dict(txn_count_1h=-1),
])
def test_prior_history_invariants(over):
    with pytest.raises(InvalidRequest):
        parse(encode(vec(**over)))


def test_no_prior_history_valid_shape():
    parse(encode(vec(entity_has_prior_txn=False, time_since_entity_last_txn_seconds=-1, txn_count_1h=0, txn_count_24h=0)))


@pytest.mark.parametrize("over,field", [
    (dict(schema_version="2.0.0"), "schema_version"),
    (dict(schema_version="2.1.7"), "schema_version"),
    (dict(feature_contract_version="1.7"), "feature_contract_version"),
    (dict(feature_contract_version="1.9"), "feature_contract_version"),
    (dict(frequency_table_version="freq-other"), "frequency_table_version"),
])
def test_version_skew_is_409_class(over, field):
    with pytest.raises(VersionMismatch) as e:
        parse(encode(vec(**over)))
    assert e.value.field == field


def test_minor_and_patch_bumps_of_schema_are_accepted():
    parse(encode(vec(schema_version="1.4.2")))


def test_version_is_checked_before_shape():
    # Wrong contract version AND a malformed field: systemic skew wins, so the caller stops instead of skipping.
    with pytest.raises(VersionMismatch):
        parse(encode(vec(feature_contract_version="9.9", freq_card1="oops")))
    # A schema-major bump may change the shape entirely.
    with pytest.raises(VersionMismatch):
        parse(encode({"schema_version": "2.0.0", "feature_contract_version": "1.8", "frequency_table_version": FREQ_VERSION}))


@pytest.mark.parametrize("over", [dict(schema_version=1), dict(schema_version="v1"), dict(schema_version="1.0"),
                                  dict(feature_contract_version=1.8), dict(frequency_table_version="")])
def test_malformed_version_fields_are_422(over):
    with pytest.raises(InvalidRequest):
        parse(encode(vec(**over)))
