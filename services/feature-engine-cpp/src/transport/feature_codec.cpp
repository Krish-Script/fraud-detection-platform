#include "feature_engine/transport/feature_codec.hpp"

#include <nlohmann/json.hpp>

#include <cmath>
#include <exception>
#include <limits>
#include <stdexcept>
#include <utility>

namespace feature_engine::transport {

std::string_view toString(DecodeErrorCode code) noexcept {
    switch (code) {
        case DecodeErrorCode::kMalformedJson: return "malformed_json";
        case DecodeErrorCode::kNotAnObject: return "not_an_object";
        case DecodeErrorCode::kMissingField: return "missing_field";
        case DecodeErrorCode::kNullNotAllowed: return "null_not_allowed";
        case DecodeErrorCode::kWrongType: return "wrong_type";
        case DecodeErrorCode::kOutOfRange: return "out_of_range";
        case DecodeErrorCode::kInvalidValue: return "invalid_value";
        case DecodeErrorCode::kUnsupportedSchemaVersion: return "unsupported_schema_version";
    }
    return "unknown";
}

namespace {

using json = nlohmann::json;
using ordered_json = nlohmann::ordered_json;

// ---- shared validators ---------------------------------------------------------------

bool isDigit(char c) noexcept { return c >= '0' && c <= '9'; }

// Exactly `n` digits at s[pos..pos+n); on success stores the value and returns true.
bool digitsAt(std::string_view s, std::size_t pos, std::size_t n, int& out) noexcept {
    if (pos + n > s.size()) return false;
    int v = 0;
    for (std::size_t i = 0; i < n; ++i) {
        if (!isDigit(s[pos + i])) return false;
        v = v * 10 + (s[pos + i] - '0');
    }
    out = v;
    return true;
}

int daysInMonth(int year, int month) noexcept {
    static constexpr int kDays[12] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    const bool leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
    return (month == 2 && leap) ? 29 : kDays[month - 1];
}

// YYYY-MM-DDTHH:MM:SS[.f{1,9}]Z  (UTC only; seconds 00-59; no leap second)
bool isIso8601Utc(std::string_view s) noexcept {
    int y = 0, mo = 0, d = 0, h = 0, mi = 0, se = 0;
    if (s.size() < 20) return false;
    if (!digitsAt(s, 0, 4, y) || s[4] != '-' || !digitsAt(s, 5, 2, mo) || s[7] != '-' ||
        !digitsAt(s, 8, 2, d) || s[10] != 'T' || !digitsAt(s, 11, 2, h) || s[13] != ':' ||
        !digitsAt(s, 14, 2, mi) || s[16] != ':' || !digitsAt(s, 17, 2, se)) {
        return false;
    }
    if (mo < 1 || mo > 12 || d < 1 || d > daysInMonth(y, mo)) return false;
    if (h > 23 || mi > 59 || se > 59) return false;
    std::size_t pos = 19;
    if (s[pos] == '.') {
        std::size_t frac = 0;
        ++pos;
        while (pos < s.size() && isDigit(s[pos])) {
            ++pos;
            ++frac;
        }
        if (frac < 1 || frac > 9) return false;
    }
    return pos + 1 == s.size() && s[pos] == 'Z';
}

enum class SemverStatus { kMalformed, kOk };

// Strict MAJOR.MINOR.PATCH: three dot-separated decimal components, 1-9 digits each,
// no leading zeros (except a lone "0"), nothing else (no "v" prefix, no pre-release).
SemverStatus parseSemverMajor(std::string_view s, int& major) noexcept {
    int comps[3] = {0, 0, 0};
    std::size_t pos = 0;
    for (int c = 0; c < 3; ++c) {
        const std::size_t start = pos;
        long long v = 0;
        while (pos < s.size() && isDigit(s[pos])) {
            v = v * 10 + (s[pos] - '0');
            ++pos;
        }
        const std::size_t len = pos - start;
        if (len < 1 || len > 9) return SemverStatus::kMalformed;
        if (len > 1 && s[start] == '0') return SemverStatus::kMalformed;
        if (v > std::numeric_limits<int>::max()) {
            return SemverStatus::kMalformed;
        }
        comps[c] = static_cast<int>(v);
        if (c < 2) {
            if (pos >= s.size() || s[pos] != '.') return SemverStatus::kMalformed;
            ++pos;
        }
    }
    if (pos != s.size()) return SemverStatus::kMalformed;
    major = comps[0];
    return SemverStatus::kOk;
}

// ---- decode helpers ------------------------------------------------------------------

// Internal early-exit carrier; never escapes decodeTransactionEvent().
struct DecodeFailure {
    DecodeError error;
};

[[noreturn]] void fail(DecodeErrorCode code, std::string field, std::string message) {
    throw DecodeFailure{DecodeError{code, std::move(field), std::move(message)}};
}

const json& requireKey(const json& obj, const char* key) {
    const auto it = obj.find(key);
    if (it == obj.end()) fail(DecodeErrorCode::kMissingField, key, "required field is absent");
    return *it;
}

const json& requireNonNull(const json& obj, const char* key) {
    const json& v = requireKey(obj, key);
    if (v.is_null()) fail(DecodeErrorCode::kNullNotAllowed, key, "field is not nullable");
    return v;
}

std::string getString(const json& obj, const char* key) {
    const json& v = requireNonNull(obj, key);
    if (!v.is_string()) fail(DecodeErrorCode::kWrongType, key, "expected a string");
    return v.get<std::string>();
}

std::string getNonEmptyString(const json& obj, const char* key) {
    std::string s = getString(obj, key);
    if (s.empty()) fail(DecodeErrorCode::kInvalidValue, key, "must not be empty");
    return s;
}

bool getBool(const json& obj, const char* key) {
    const json& v = requireNonNull(obj, key);
    if (!v.is_boolean()) fail(DecodeErrorCode::kWrongType, key, "expected a boolean");
    return v.get<bool>();
}

std::int64_t toInt64(const json& v, const char* key) {
    if (!v.is_number_integer()) fail(DecodeErrorCode::kWrongType, key, "expected an integer");
    if (v.is_number_unsigned()) {
        const auto u = v.get<std::uint64_t>();
        if (u > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())) {
            fail(DecodeErrorCode::kOutOfRange, key, "integer does not fit in int64");
        }
        return static_cast<std::int64_t>(u);
    }
    return v.get<std::int64_t>();
}

std::int32_t toInt32(const json& v, const char* key) {
    const std::int64_t x = toInt64(v, key);
    if (x < std::numeric_limits<std::int32_t>::min() || x > std::numeric_limits<std::int32_t>::max()) {
        fail(DecodeErrorCode::kOutOfRange, key, "integer does not fit in int32");
    }
    return static_cast<std::int32_t>(x);
}

std::int64_t getInt64(const json& obj, const char* key) { return toInt64(requireNonNull(obj, key), key); }
std::int32_t getInt32(const json& obj, const char* key) { return toInt32(requireNonNull(obj, key), key); }

std::optional<std::int32_t> getOptInt32(const json& obj, const char* key) {
    const json& v = requireKey(obj, key);
    if (v.is_null()) return std::nullopt;
    return toInt32(v, key);
}

std::optional<std::string> getOptString(const json& obj, const char* key) {
    const json& v = requireKey(obj, key);
    if (v.is_null()) return std::nullopt;
    if (!v.is_string()) fail(DecodeErrorCode::kWrongType, key, "expected a string or null");
    return v.get<std::string>();
}

double getFiniteNumber(const json& obj, const char* key) {
    const json& v = requireNonNull(obj, key);
    if (!v.is_number()) fail(DecodeErrorCode::kWrongType, key, "expected a number");
    const double d = v.get<double>();
    if (!std::isfinite(d)) fail(DecodeErrorCode::kOutOfRange, key, "number is not finite");
    return d;
}

TransactionEvent decodeOrThrow(std::string_view text) {
    const json doc = json::parse(text, nullptr, /*allow_exceptions=*/false);
    if (doc.is_discarded()) fail(DecodeErrorCode::kMalformedJson, "", "payload is not valid JSON");
    if (!doc.is_object()) fail(DecodeErrorCode::kNotAnObject, "", "top-level JSON value is not an object");

    // Schema gate first: a payload from an unknown major may not share this field layout.
    TransactionEvent ev;
    ev.envelope.schema_version = getString(doc, "schema_version");
    int major = 0;
    if (parseSemverMajor(ev.envelope.schema_version, major) != SemverStatus::kOk) {
        fail(DecodeErrorCode::kInvalidValue, "schema_version", "expected MAJOR.MINOR.PATCH");
    }
    if (major != kSupportedSchemaMajor) {
        fail(DecodeErrorCode::kUnsupportedSchemaVersion, "schema_version",
             "unsupported schema major version " + std::to_string(major));
    }

    ev.envelope.event_id = getNonEmptyString(doc, "event_id");
    ev.raw.id = getNonEmptyString(doc, "transaction_id");
    ev.raw.dt = getInt64(doc, "transaction_dt");
    ev.envelope.event_published_at_utc = getString(doc, "event_published_at_utc");
    if (!isIso8601Utc(ev.envelope.event_published_at_utc)) {
        fail(DecodeErrorCode::kInvalidValue, "event_published_at_utc",
             "expected YYYY-MM-DDTHH:MM:SS[.fraction]Z");
    }
    ev.raw.amount = getFiniteNumber(doc, "transaction_amt");
    ev.raw.card1 = getInt32(doc, "card1");
    ev.raw.card2 = getOptInt32(doc, "card2");
    ev.raw.card3 = getOptInt32(doc, "card3");
    ev.raw.card5 = getOptInt32(doc, "card5");
    ev.raw.addr1 = getOptInt32(doc, "addr1");
    ev.raw.addr2 = getOptInt32(doc, "addr2");
    ev.pass_through.card4 = getOptString(doc, "card4");
    ev.pass_through.identity_metadata_present = getBool(doc, "identity_metadata_present");
    return ev;
}

// ---- encode helpers ------------------------------------------------------------------

void requireFinite(double v, const char* name) {
    if (!std::isfinite(v)) {
        throw std::invalid_argument(std::string("encodeFeatureVector: non-finite value in field '") +
                                    name + "'");
    }
}

}  // namespace

DecodeResult decodeTransactionEvent(std::string_view json_text) {
    DecodeResult result;
    try {
        result.event = decodeOrThrow(json_text);
    } catch (DecodeFailure& f) {
        result.error = std::move(f.error);
    }
    return result;
}

std::string encodeFeatureVector(const feature_engine::vector::FeatureVector& vec,
                                const TransactionEvent& source, std::string_view computed_at_utc) {
    if (vec.transaction_id.empty()) {
        throw std::invalid_argument("encodeFeatureVector: empty transaction_id");
    }
    if (vec.transaction_id != source.raw.id || vec.transaction_dt != source.raw.dt) {
        throw std::invalid_argument(
            "encodeFeatureVector: vector and source event describe different transactions");
    }
    if (vec.frequency_table_version.empty()) {
        throw std::invalid_argument("encodeFeatureVector: empty frequency_table_version");
    }
    if (!isIso8601Utc(computed_at_utc)) {
        throw std::invalid_argument("encodeFeatureVector: computed_at_utc is not ISO-8601 UTC");
    }
    requireFinite(vec.freq_card1, "freq_card1");
    requireFinite(vec.freq_card2, "freq_card2");
    requireFinite(vec.freq_card3, "freq_card3");
    requireFinite(vec.freq_card5, "freq_card5");
    requireFinite(vec.freq_addr1, "freq_addr1");
    requireFinite(vec.freq_addr2, "freq_addr2");
    requireFinite(vec.amount_zscore_vs_entity_history, "amount_zscore_vs_entity_history");
    requireFinite(source.raw.amount, "transaction_amt");

    // Insertion-ordered so the emitted key order mirrors the contract's field table.
    ordered_json out = ordered_json::object();
    out["schema_version"] = std::string(kFeatureVectorSchemaVersion);
    out["feature_contract_version"] = std::string(kFeatureContractVersion);
    out["frequency_table_version"] = vec.frequency_table_version;
    out["transaction_id"] = vec.transaction_id;
    out["transaction_dt"] = vec.transaction_dt;
    out["computed_at_utc"] = std::string(computed_at_utc);
    out["freq_card1"] = vec.freq_card1;
    out["freq_card2"] = vec.freq_card2;
    out["freq_card3"] = vec.freq_card3;
    out["freq_card5"] = vec.freq_card5;
    out["freq_addr1"] = vec.freq_addr1;
    out["freq_addr2"] = vec.freq_addr2;
    out["transaction_amt"] = source.raw.amount;
    if (source.pass_through.card4.has_value()) {
        out["card4"] = *source.pass_through.card4;
    } else {
        out["card4"] = nullptr;
    }
    out["identity_info_present"] = source.pass_through.identity_metadata_present;
    out["entity_key_has_missing_component"] = vec.entity_key_has_missing_component;
    out["amount_zscore_vs_entity_history"] = vec.amount_zscore_vs_entity_history;
    out["entity_amount_history_sufficient"] = vec.entity_amount_history_sufficient;
    out["txn_count_1h"] = vec.txn_count_1h;
    out["txn_count_24h"] = vec.txn_count_24h;
    out["entity_has_prior_txn"] = vec.entity_has_prior_txn;
    out["time_since_entity_last_txn_seconds"] = vec.time_since_entity_last_txn_seconds;

    try {
        return out.dump();  // strict UTF-8: invalid bytes throw rather than being replaced
    } catch (const ordered_json::exception& e) {
        throw std::invalid_argument(std::string("encodeFeatureVector: cannot serialise: ") + e.what());
    }
}

}  // namespace feature_engine::transport