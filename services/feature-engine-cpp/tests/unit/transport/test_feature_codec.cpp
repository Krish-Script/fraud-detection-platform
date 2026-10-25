// Unit tests for the transaction.events / feature.vector JSON codec
// (include/feature_engine/transport/feature_codec.hpp).
//
// The emitted-JSON tests parse the codec's output with nlohmann/json and check key set,
// key order and JSON types against inter_service_data_contract.md (Draft 2), rather than
// comparing against a string the codec itself produced.

#include <gtest/gtest.h>

#include <nlohmann/json.hpp>

#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "feature_engine/pipeline/feature_pipeline.hpp"
#include "feature_engine/reference_data/frequency_table_provider.hpp"
#include "feature_engine/transport/feature_codec.hpp"
#include "feature_engine/vector/feature_vector.hpp"

namespace {

namespace tr = feature_engine::transport;
namespace rd = feature_engine::reference_data;
using feature_engine::pipeline::FeaturePipeline;
using feature_engine::vector::FeatureVector;
using nlohmann::json;
using nlohmann::ordered_json;
using tr::DecodeErrorCode;

constexpr const char* kTs = "2026-09-13T14:02:31.114Z";

// A fully valid transaction.events payload (all fields of contract §1 / §3).
json validEvent() {
    return json{{"schema_version", "1.0.0"},
                {"event_id", "c1a9e2f0-0000-4000-8000-000000000001"},
                {"transaction_id", "3663549"},
                {"transaction_dt", 7519002},
                {"event_published_at_utc", kTs},
                {"transaction_amt", 128.5},
                {"card1", 9633},
                {"card2", 452},
                {"card3", 150},
                {"card5", 226},
                {"addr1", 315},
                {"addr2", 87},
                {"card4", "visa"},
                {"identity_metadata_present", false}};
}

tr::DecodeResult decode(const json& j) { return tr::decodeTransactionEvent(j.dump()); }

std::uint64_t bits(double d) {
    std::uint64_t u;
    std::memcpy(&u, &d, sizeof u);
    return u;
}

double fromBits(std::uint64_t u) {
    double d;
    std::memcpy(&d, &u, sizeof d);
    return d;
}

#define EXPECT_REJECTED(result, expected_code, expected_field)                      \
    do {                                                                            \
        ASSERT_FALSE((result).ok());                                                \
        ASSERT_TRUE((result).error.has_value());                                    \
        EXPECT_FALSE((result).event.has_value());                                   \
        EXPECT_EQ((result).error->code, (expected_code))                            \
            << "got " << tr::toString((result).error->code) << ": "                 \
            << (result).error->message;                                             \
        EXPECT_EQ((result).error->field, (expected_field));                         \
    } while (0)

// ---------------------------------------------------------------------------------------
// decode: valid input
// ---------------------------------------------------------------------------------------

TEST(FeatureCodecDecode, ValidEventMapsEveryField) {
    const auto r = decode(validEvent());
    ASSERT_TRUE(r.ok());
    EXPECT_FALSE(r.error.has_value());
    const auto& e = *r.event;
    EXPECT_EQ(e.raw.id, "3663549");
    EXPECT_EQ(e.raw.dt, 7519002);
    EXPECT_EQ(e.raw.amount, 128.5);
    EXPECT_EQ(e.raw.card1, 9633);
    EXPECT_EQ(e.raw.card2, std::optional<std::int32_t>(452));
    EXPECT_EQ(e.raw.card3, std::optional<std::int32_t>(150));
    EXPECT_EQ(e.raw.card5, std::optional<std::int32_t>(226));
    EXPECT_EQ(e.raw.addr1, std::optional<std::int32_t>(315));
    EXPECT_EQ(e.raw.addr2, std::optional<std::int32_t>(87));
    EXPECT_EQ(e.pass_through.card4, std::optional<std::string>("visa"));
    EXPECT_FALSE(e.pass_through.identity_metadata_present);
    EXPECT_EQ(e.envelope.schema_version, "1.0.0");
    EXPECT_EQ(e.envelope.event_id, "c1a9e2f0-0000-4000-8000-000000000001");
    EXPECT_EQ(e.envelope.event_published_at_utc, kTs);
}

TEST(FeatureCodecDecode, NullableFieldsMayBeNull) {
    json j = validEvent();
    for (const char* k : {"card2", "card3", "card5", "addr1", "addr2", "card4"}) j[k] = nullptr;
    j["identity_metadata_present"] = true;
    const auto r = decode(j);
    ASSERT_TRUE(r.ok());
    EXPECT_FALSE(r.event->raw.card2.has_value());
    EXPECT_FALSE(r.event->raw.card3.has_value());
    EXPECT_FALSE(r.event->raw.card5.has_value());
    EXPECT_FALSE(r.event->raw.addr1.has_value());
    EXPECT_FALSE(r.event->raw.addr2.has_value());
    EXPECT_FALSE(r.event->pass_through.card4.has_value());
    EXPECT_TRUE(r.event->pass_through.identity_metadata_present);
}

TEST(FeatureCodecDecode, IntegerAmountIsAccepted) {
    json j = validEvent();
    j["transaction_amt"] = 128;
    const auto r = decode(j);
    ASSERT_TRUE(r.ok());
    EXPECT_EQ(r.event->raw.amount, 128.0);
}

TEST(FeatureCodecDecode, UnknownExtraFieldsAndNewerMinorAreAccepted) {
    json j = validEvent();
    j["schema_version"] = "1.7.42";
    j["some_future_field"] = json{{"nested", {1, 2, 3}}};
    const auto r = decode(j);
    ASSERT_TRUE(r.ok());
    EXPECT_EQ(r.event->envelope.schema_version, "1.7.42");
}

TEST(FeatureCodecDecode, Int64AndInt32BoundariesAreAccepted) {
    json j = validEvent();
    j["transaction_dt"] = std::numeric_limits<std::int64_t>::max();
    j["card1"] = std::numeric_limits<std::int32_t>::min();
    j["addr2"] = std::numeric_limits<std::int32_t>::max();
    const auto r = decode(j);
    ASSERT_TRUE(r.ok());
    EXPECT_EQ(r.event->raw.dt, std::numeric_limits<std::int64_t>::max());
    EXPECT_EQ(r.event->raw.card1, std::numeric_limits<std::int32_t>::min());
    EXPECT_EQ(r.event->raw.addr2, std::optional<std::int32_t>(std::numeric_limits<std::int32_t>::max()));
}

// ---------------------------------------------------------------------------------------
// decode: missing / null / wrong type / range
// ---------------------------------------------------------------------------------------

TEST(FeatureCodecDecode, EveryContractFieldIsRequiredEvenWhenNullable) {
    const std::vector<std::string> keys = {
        "schema_version", "event_id",  "transaction_id", "transaction_dt", "event_published_at_utc",
        "transaction_amt", "card1",    "card2",          "card3",          "card5",
        "addr1",           "addr2",    "card4",          "identity_metadata_present"};
    for (const auto& k : keys) {
        SCOPED_TRACE("removing " + k);
        json j = validEvent();
        j.erase(k);
        const auto r = decode(j);
        EXPECT_REJECTED(r, DecodeErrorCode::kMissingField, k);
    }
}

TEST(FeatureCodecDecode, NullInNonNullableFieldIsRejected) {
    for (const char* k : {"schema_version", "event_id", "transaction_id", "transaction_dt",
                          "event_published_at_utc", "transaction_amt", "card1",
                          "identity_metadata_present"}) {
        SCOPED_TRACE(k);
        json j = validEvent();
        j[k] = nullptr;
        const auto r = decode(j);
        EXPECT_REJECTED(r, DecodeErrorCode::kNullNotAllowed, k);
    }
}

TEST(FeatureCodecDecode, WrongJsonTypesAreRejected) {
    struct Case {
        const char* key;
        json value;
    };
    const std::vector<Case> cases = {
        {"schema_version", 1},
        {"event_id", 12345},
        {"transaction_id", 3663549},  // dataset id must travel as a string
        {"transaction_dt", "7519002"},
        {"transaction_dt", 7519002.0},  // float, not integer
        {"transaction_dt", true},
        {"event_published_at_utc", 1757772151},
        {"transaction_amt", "128.50"},
        {"transaction_amt", true},
        {"card1", 9633.0},
        {"card1", "9633"},
        {"card2", "452"},
        {"card3", 150.5},
        {"card5", false},
        {"addr1", json::array()},
        {"addr2", json::object()},
        {"card4", 4},
        {"card4", false},
        {"identity_metadata_present", 1},
        {"identity_metadata_present", "false"},
    };
    for (const auto& c : cases) {
        SCOPED_TRACE(std::string(c.key) + " = " + c.value.dump());
        json j = validEvent();
        j[c.key] = c.value;
        const auto r = decode(j);
        EXPECT_REJECTED(r, DecodeErrorCode::kWrongType, c.key);
    }
}

TEST(FeatureCodecDecode, IntegersOutsideTargetRangeAreRejectedNotTruncated) {
    json j = validEvent();
    j["card1"] = static_cast<std::int64_t>(std::numeric_limits<std::int32_t>::max()) + 1;
    EXPECT_REJECTED(decode(j), DecodeErrorCode::kOutOfRange, "card1");

    j = validEvent();
    j["card2"] = static_cast<std::int64_t>(std::numeric_limits<std::int32_t>::min()) - 1;
    EXPECT_REJECTED(decode(j), DecodeErrorCode::kOutOfRange, "card2");

    // 2^63: valid JSON integer, too large for int64 transaction_dt.
    const std::string text =
        R"({"schema_version":"1.0.0","event_id":"e","transaction_id":"1","transaction_dt":9223372036854775808,)"
        R"("event_published_at_utc":"2026-09-13T14:02:31Z","transaction_amt":1.0,"card1":1,)"
        R"("card2":null,"card3":null,"card5":null,"addr1":null,"addr2":null,"card4":null,)"
        R"("identity_metadata_present":false})";
    const auto r = tr::decodeTransactionEvent(text);
    EXPECT_REJECTED(r, DecodeErrorCode::kOutOfRange, "transaction_dt");
}

TEST(FeatureCodecDecode, NonFiniteAmountIsRejected) {
    // 1e999 is syntactically valid JSON; it must not reach FeaturePipeline as +inf.
    std::string text = validEvent().dump();
    const std::string needle = "\"transaction_amt\":128.5";
    const auto pos = text.find(needle);
    ASSERT_NE(pos, std::string::npos);
    text.replace(pos, needle.size(), "\"transaction_amt\":1e999");
    const auto r = tr::decodeTransactionEvent(text);
    ASSERT_FALSE(r.ok());
    // Either the JSON layer refuses the literal or the codec's finiteness check does;
    // in both cases nothing non-finite is returned.
    EXPECT_TRUE(r.error->code == DecodeErrorCode::kOutOfRange ||
                r.error->code == DecodeErrorCode::kMalformedJson)
        << tr::toString(r.error->code);
}

// ---------------------------------------------------------------------------------------
// decode: malformed JSON / non-object
// ---------------------------------------------------------------------------------------

TEST(FeatureCodecDecode, MalformedJsonIsRejected) {
    const std::string good = validEvent().dump();
    const std::vector<std::string> bad = {
        "",
        "   ",
        "{",
        "}",
        R"({"schema_version":)",
        R"({"schema_version":"1.0.0",})",
        good.substr(0, good.size() / 2),  // truncated mid-message
        good + " trailing",               // trailing garbage
        good + good,                      // two documents
        R"({'schema_version':'1.0.0'})",  // single quotes
        R"({"transaction_amt": NaN})",
        R"({"transaction_amt": Infinity})",
        R"({"transaction_amt": -Infinity})",
        R"({"transaction_amt": 01})",
        std::string("{\"card4\":\"\xff\xfe\"}"),  // invalid UTF-8
    };
    for (const auto& b : bad) {
        SCOPED_TRACE(b);
        const auto r = tr::decodeTransactionEvent(b);
        EXPECT_REJECTED(r, DecodeErrorCode::kMalformedJson, "");
    }
}

TEST(FeatureCodecDecode, ValidJsonThatIsNotAnObjectIsRejected) {
    for (const char* b : {"null", "true", "123", "1.5", "\"text\"", "[]", "[{}]"}) {
        SCOPED_TRACE(b);
        const auto r = tr::decodeTransactionEvent(b);
        EXPECT_REJECTED(r, DecodeErrorCode::kNotAnObject, "");
    }
}

TEST(FeatureCodecDecode, EmptyObjectReportsFirstMissingField) {
    const auto r = tr::decodeTransactionEvent("{}");
    EXPECT_REJECTED(r, DecodeErrorCode::kMissingField, "schema_version");
}

// ---------------------------------------------------------------------------------------
// decode: schema version handling
// ---------------------------------------------------------------------------------------

TEST(FeatureCodecDecode, UnknownMajorVersionIsRejectedBeforeAnyOtherField) {
    for (const char* v : {"2.0.0", "0.9.0", "10.0.0", "999999999.0.0"}) {
        SCOPED_TRACE(v);
        // Remaining payload deliberately has a different shape: the gate must fire first.
        const json j = {{"schema_version", v}, {"something_else", 1}};
        const auto r = decode(j);
        EXPECT_REJECTED(r, DecodeErrorCode::kUnsupportedSchemaVersion, "schema_version");
    }
}

TEST(FeatureCodecDecode, MalformedVersionStringsAreRejected) {
    for (const char* v : {"", "1", "1.0", "1.0.0.0", "v1.0.0", "1.0.0-beta", "1.0.0+build", " 1.0.0",
                          "1.0.0 ", "1..0", "a.b.c", "01.0.0", "1.00.0", "1.0.-1", "1.0.0000000000"}) {
        SCOPED_TRACE(v);
        json j = validEvent();
        j["schema_version"] = v;
        const auto r = decode(j);
        EXPECT_REJECTED(r, DecodeErrorCode::kInvalidValue, "schema_version");
    }
}

TEST(FeatureCodecDecode, NonStringVersionIsRejected) {
    json j = validEvent();
    j["schema_version"] = 1;
    EXPECT_REJECTED(decode(j), DecodeErrorCode::kWrongType, "schema_version");
}

// ---------------------------------------------------------------------------------------
// decode: value policy (ids, timestamps)
// ---------------------------------------------------------------------------------------

TEST(FeatureCodecDecode, EmptyIdsAreRejected) {
    for (const char* k : {"event_id", "transaction_id"}) {
        SCOPED_TRACE(k);
        json j = validEvent();
        j[k] = "";
        EXPECT_REJECTED(decode(j), DecodeErrorCode::kInvalidValue, k);
    }
}

TEST(FeatureCodecDecode, EventPublishedAtMustBeIso8601Utc) {
    for (const char* ok : {"2026-09-13T14:02:31Z", "2026-09-13T14:02:31.1Z", "2026-09-13T14:02:31.114Z",
                           "2026-09-13T14:02:31.123456789Z", "2024-02-29T23:59:59Z"}) {
        SCOPED_TRACE(ok);
        json j = validEvent();
        j["event_published_at_utc"] = ok;
        EXPECT_TRUE(decode(j).ok());
    }
    for (const char* bad :
         {"", "2026-09-13", "2026-09-13 14:02:31Z", "2026-09-13T14:02:31", "2026-09-13T14:02:31+00:00",
          "2026-09-13T14:02:31.Z", "2026-09-13T14:02:31.1234567890Z", "2026-13-01T00:00:00Z",
          "2026-00-10T00:00:00Z", "2026-02-30T00:00:00Z", "2025-02-29T00:00:00Z", "2026-09-13T24:00:00Z",
          "2026-09-13T14:60:00Z", "2026-09-13T14:02:60Z", "2026-09-13T14:02:31Zjunk",
          "2026-9-13T14:02:31Z"}) {
        SCOPED_TRACE(bad);
        json j = validEvent();
        j["event_published_at_utc"] = bad;
        EXPECT_REJECTED(decode(j), DecodeErrorCode::kInvalidValue, "event_published_at_utc");
    }
}

TEST(FeatureCodecDecode, FailureNeverYieldsAPartialEvent) {
    json j = validEvent();
    j["card2"] = "oops";  // fails after several fields were already parsed successfully
    const auto r = decode(j);
    EXPECT_FALSE(r.ok());
    EXPECT_FALSE(r.event.has_value());
    ASSERT_TRUE(r.error.has_value());
    EXPECT_FALSE(r.error->message.empty());
}

// ---------------------------------------------------------------------------------------
// floating point: decode side
// ---------------------------------------------------------------------------------------

TEST(FeatureCodecFloat, DecodedAmountEqualsCorrectlyRoundedLiteralBitForBit) {
    const std::vector<std::string> literals = {
        "128.50", "0.1", "0.30000000000000004", "4.35", "0.07", "123456789.12345678",
        "1e22", "5e-324", "2.2250738585072014e-308", "2.225073858507201e-308",
        "1.7976931348623157e308", "9007199254740993.0", "-0.0", "-128.5", "0", "128"};
    const std::string base = validEvent().dump();
    const std::string needle = "\"transaction_amt\":128.5";
    const auto pos = base.find(needle);
    ASSERT_NE(pos, std::string::npos);
    for (const auto& lit : literals) {
        SCOPED_TRACE(lit);
        std::string text = base;
        text.replace(pos, needle.size(), "\"transaction_amt\":" + lit);
        const auto r = tr::decodeTransactionEvent(text);
        ASSERT_TRUE(r.ok());
        const double expected = std::strtod(lit.c_str(), nullptr);
        EXPECT_EQ(bits(r.event->raw.amount), bits(expected));
    }
}

// ---------------------------------------------------------------------------------------
// encode
// ---------------------------------------------------------------------------------------

tr::TransactionEvent sourceEvent() {
    const auto r = decode(validEvent());
    return *r.event;
}

FeatureVector sampleVector() {
    FeatureVector v;
    v.transaction_id = "3663549";
    v.transaction_dt = 7519002;
    v.entity_key_has_missing_component = false;
    v.txn_count_1h = 0;
    v.txn_count_24h = 3;
    v.entity_has_prior_txn = true;
    v.time_since_entity_last_txn_seconds = 4521;
    v.frequency_table_version = "freq-table-1";
    v.freq_card1 = 0.014221;
    v.freq_card2 = 0.002983;
    v.freq_card3 = 0.041007;
    v.freq_card5 = 0.006654;
    v.freq_addr1 = 0.000912;
    v.freq_addr2 = 0.088341;
    v.amount_zscore_vs_entity_history = 0.0;
    v.entity_amount_history_sufficient = false;
    return v;
}

// Contract §2 / §3 field table for feature.vector, in contract order, with the JSON type each
// must have. 'F' = floating-point number, 'I' = integer, 'S' = string, 'B' = boolean,
// 'N' = string-or-null.
const std::vector<std::pair<std::string, char>>& contractFields() {
    static const std::vector<std::pair<std::string, char>> f = {
        {"schema_version", 'S'},
        {"feature_contract_version", 'S'},
        {"frequency_table_version", 'S'},
        {"transaction_id", 'S'},
        {"transaction_dt", 'I'},
        {"computed_at_utc", 'S'},
        {"freq_card1", 'F'},
        {"freq_card2", 'F'},
        {"freq_card3", 'F'},
        {"freq_card5", 'F'},
        {"freq_addr1", 'F'},
        {"freq_addr2", 'F'},
        {"transaction_amt", 'F'},
        {"card4", 'N'},
        {"identity_info_present", 'B'},
        {"entity_key_has_missing_component", 'B'},
        {"amount_zscore_vs_entity_history", 'F'},
        {"entity_amount_history_sufficient", 'B'},
        {"txn_count_1h", 'I'},
        {"txn_count_24h", 'I'},
        {"entity_has_prior_txn", 'B'},
        {"time_since_entity_last_txn_seconds", 'I'},
    };
    return f;
}

TEST(FeatureCodecEncode, EmitsExactlyTheContractKeysInContractOrderWithContractTypes) {
    const std::string text = tr::encodeFeatureVector(sampleVector(), sourceEvent(), kTs);
    const ordered_json out = ordered_json::parse(text);
    ASSERT_TRUE(out.is_object());

    const auto& fields = contractFields();
    ASSERT_EQ(out.size(), fields.size());
    std::size_t i = 0;
    for (auto it = out.begin(); it != out.end(); ++it, ++i) {
        const auto& [name, type] = fields[i];
        SCOPED_TRACE(name);
        ASSERT_EQ(it.key(), name) << "key/ordering mismatch at position " << i;
        switch (type) {
            case 'S': EXPECT_TRUE(it->is_string()); break;
            case 'I': EXPECT_TRUE(it->is_number_integer()); break;
            case 'F': EXPECT_TRUE(it->is_number_float()); break;
            case 'B': EXPECT_TRUE(it->is_boolean()); break;
            case 'N': EXPECT_TRUE(it->is_string() || it->is_null()); break;
        }
    }
}

TEST(FeatureCodecEncode, FieldValuesMatchVectorAndPassThrough) {
    const FeatureVector v = sampleVector();
    const auto src = sourceEvent();
    const json out = json::parse(tr::encodeFeatureVector(v, src, "2026-09-13T14:02:31.402Z"));

    EXPECT_EQ(out["schema_version"], "1.0.0");
    EXPECT_EQ(out["feature_contract_version"], "1.8");
    EXPECT_EQ(out["frequency_table_version"], "freq-table-1");
    EXPECT_EQ(out["transaction_id"], "3663549");
    EXPECT_EQ(out["transaction_dt"], 7519002);
    EXPECT_EQ(out["computed_at_utc"], "2026-09-13T14:02:31.402Z");
    EXPECT_EQ(out["transaction_amt"].get<double>(), 128.5);          // pass-through
    EXPECT_EQ(out["card4"], "visa");                                  // pass-through
    EXPECT_EQ(out["identity_info_present"], false);                   // from identity_metadata_present
    EXPECT_EQ(out["entity_key_has_missing_component"], false);
    EXPECT_EQ(out["entity_amount_history_sufficient"], false);
    EXPECT_EQ(out["txn_count_1h"], 0);
    EXPECT_EQ(out["txn_count_24h"], 3);
    EXPECT_EQ(out["entity_has_prior_txn"], true);
    EXPECT_EQ(out["time_since_entity_last_txn_seconds"], 4521);
}

TEST(FeatureCodecEncode, PassThroughReflectsTheSourceEvent) {
    json j = validEvent();
    j["card4"] = nullptr;
    j["identity_metadata_present"] = true;
    const auto src = *decode(j).event;
    const json out = json::parse(tr::encodeFeatureVector(sampleVector(), src, kTs));
    EXPECT_TRUE(out["card4"].is_null());  // nullable, never an empty string or a default
    EXPECT_EQ(out["identity_info_present"], true);
}

TEST(FeatureCodecEncode, SentinelAndIntegralValuesKeepTheirJsonKinds) {
    FeatureVector v = sampleVector();
    v.entity_has_prior_txn = false;
    v.time_since_entity_last_txn_seconds = -1;  // contract sentinel
    v.txn_count_24h = 0;
    v.freq_card1 = 1.0;                          // integral double must stay a float, not become 1
    v.amount_zscore_vs_entity_history = 0.0;
    json j = validEvent();
    j["transaction_amt"] = 128;                  // integer on the wire in, float out
    const auto src = *decode(j).event;

    const json out = json::parse(tr::encodeFeatureVector(v, src, kTs));
    EXPECT_TRUE(out["time_since_entity_last_txn_seconds"].is_number_integer());
    EXPECT_EQ(out["time_since_entity_last_txn_seconds"], -1);
    EXPECT_TRUE(out["txn_count_24h"].is_number_integer());
    EXPECT_TRUE(out["freq_card1"].is_number_float());
    EXPECT_TRUE(out["amount_zscore_vs_entity_history"].is_number_float());
    EXPECT_TRUE(out["transaction_amt"].is_number_float());
    EXPECT_EQ(out["transaction_amt"].get<double>(), 128.0);
}

TEST(FeatureCodecEncode, NonFiniteDoublesThrowInsteadOfBecomingNull) {
    const double bad_values[] = {std::numeric_limits<double>::quiet_NaN(),
                                 std::numeric_limits<double>::infinity(),
                                 -std::numeric_limits<double>::infinity()};
    using Setter = void (*)(FeatureVector&, double);
    const std::vector<std::pair<const char*, Setter>> setters = {
        {"freq_card1", [](FeatureVector& v, double d) { v.freq_card1 = d; }},
        {"freq_card2", [](FeatureVector& v, double d) { v.freq_card2 = d; }},
        {"freq_card3", [](FeatureVector& v, double d) { v.freq_card3 = d; }},
        {"freq_card5", [](FeatureVector& v, double d) { v.freq_card5 = d; }},
        {"freq_addr1", [](FeatureVector& v, double d) { v.freq_addr1 = d; }},
        {"freq_addr2", [](FeatureVector& v, double d) { v.freq_addr2 = d; }},
        {"amount_zscore_vs_entity_history",
         [](FeatureVector& v, double d) { v.amount_zscore_vs_entity_history = d; }},
    };
    for (const auto& [name, set] : setters) {
        for (double bad : bad_values) {
            SCOPED_TRACE(std::string(name) + " = " + std::to_string(bad));
            FeatureVector v = sampleVector();
            set(v, bad);
            try {
                tr::encodeFeatureVector(v, sourceEvent(), kTs);
                ADD_FAILURE() << "expected std::invalid_argument";
            } catch (const std::invalid_argument& e) {
                EXPECT_NE(std::string(e.what()).find(name), std::string::npos) << e.what();
            }
        }
    }
    for (double bad : bad_values) {
        auto src = sourceEvent();
        src.raw.amount = bad;
        EXPECT_THROW(tr::encodeFeatureVector(sampleVector(), src, kTs), std::invalid_argument);
    }
}

TEST(FeatureCodecEncode, InconsistentOrIncompleteInputsThrow) {
    {
        FeatureVector v = sampleVector();
        v.transaction_id = "different";
        EXPECT_THROW(tr::encodeFeatureVector(v, sourceEvent(), kTs), std::invalid_argument);
    }
    {
        FeatureVector v = sampleVector();
        v.transaction_dt += 1;
        EXPECT_THROW(tr::encodeFeatureVector(v, sourceEvent(), kTs), std::invalid_argument);
    }
    {
        FeatureVector v = sampleVector();
        v.frequency_table_version.clear();
        EXPECT_THROW(tr::encodeFeatureVector(v, sourceEvent(), kTs), std::invalid_argument);
    }
    {
        FeatureVector v = sampleVector();
        v.transaction_id.clear();
        auto src = sourceEvent();
        src.raw.id.clear();
        EXPECT_THROW(tr::encodeFeatureVector(v, src, kTs), std::invalid_argument);
    }
    for (const char* ts : {"", "now", "2026-09-13T14:02:31", "2026-09-13T14:02:31+00:00"}) {
        EXPECT_THROW(tr::encodeFeatureVector(sampleVector(), sourceEvent(), ts), std::invalid_argument)
            << ts;
    }
    {
        auto src = sourceEvent();
        src.pass_through.card4 = std::string("\xff\xfe");  // not UTF-8
        EXPECT_THROW(tr::encodeFeatureVector(sampleVector(), src, kTs), std::invalid_argument);
    }
}

TEST(FeatureCodecEncode, OutputIsDeterministic) {
    const auto a = tr::encodeFeatureVector(sampleVector(), sourceEvent(), kTs);
    const auto b = tr::encodeFeatureVector(sampleVector(), sourceEvent(), kTs);
    EXPECT_EQ(a, b);
    EXPECT_EQ(a.find('\n'), std::string::npos);  // one message, one line
}

// ---------------------------------------------------------------------------------------
// floating point: encode side, exact round trip
// ---------------------------------------------------------------------------------------

// Parse the emitted text back and require every double to be bit-identical to what went in.
void expectDoublesRoundTrip(const FeatureVector& v, double amount) {
    auto src = sourceEvent();
    src.raw.amount = amount;
    const json out = json::parse(tr::encodeFeatureVector(v, src, kTs));
    EXPECT_EQ(bits(out["freq_card1"].get<double>()), bits(v.freq_card1));
    EXPECT_EQ(bits(out["freq_card2"].get<double>()), bits(v.freq_card2));
    EXPECT_EQ(bits(out["freq_card3"].get<double>()), bits(v.freq_card3));
    EXPECT_EQ(bits(out["freq_card5"].get<double>()), bits(v.freq_card5));
    EXPECT_EQ(bits(out["freq_addr1"].get<double>()), bits(v.freq_addr1));
    EXPECT_EQ(bits(out["freq_addr2"].get<double>()), bits(v.freq_addr2));
    EXPECT_EQ(bits(out["amount_zscore_vs_entity_history"].get<double>()),
              bits(v.amount_zscore_vs_entity_history));
    EXPECT_EQ(bits(out["transaction_amt"].get<double>()), bits(amount));
}

TEST(FeatureCodecFloat, EncodeRoundTripsEdgeCaseDoublesExactly) {
    const double edge[] = {0.0,
                           -0.0,
                           0.1,
                           0.2 + 0.1,
                           1.0 / 3.0,
                           2.0 / 3.0,
                           128.5,
                           0.014221,
                           std::numeric_limits<double>::denorm_min(),
                           std::numeric_limits<double>::min(),
                           std::numeric_limits<double>::max(),
                           std::numeric_limits<double>::lowest(),
                           std::nextafter(1.0, 2.0),
                           std::nextafter(1.0, 0.0),
                           1e22,
                           1e23,
                           9007199254740993.0,
                           4.35,
                           123456789.12345678};
    for (double d : edge) {
        SCOPED_TRACE(d);
        FeatureVector v = sampleVector();
        v.freq_card1 = v.freq_card2 = v.freq_card3 = v.freq_card5 = v.freq_addr1 = v.freq_addr2 = d;
        v.amount_zscore_vs_entity_history = d;
        expectDoublesRoundTrip(v, d);
    }
}

TEST(FeatureCodecFloat, EncodeRoundTripsRandomBitPatternsExactly) {
    // Deterministic seed: this is a regression test, not a fuzzer. 100,000 finite doubles drawn
    // uniformly over the 64-bit pattern space (so every exponent, incl. subnormals) x 8 fields.
    std::mt19937_64 rng(0x5EEDF00DCAFEull);
    FeatureVector v = sampleVector();
    int checked = 0;
    while (checked < 100000) {
        double d[8];
        bool all_finite = true;
        for (double& x : d) {
            x = fromBits(rng());
            all_finite = all_finite && std::isfinite(x);
        }
        if (!all_finite) continue;
        v.freq_card1 = d[0];
        v.freq_card2 = d[1];
        v.freq_card3 = d[2];
        v.freq_card5 = d[3];
        v.freq_addr1 = d[4];
        v.freq_addr2 = d[5];
        v.amount_zscore_vs_entity_history = d[6];
        expectDoublesRoundTrip(v, d[7]);
        if (::testing::Test::HasFailure()) return;  // stop at the first counterexample
        ++checked;
    }
}

TEST(FeatureCodecFloat, DecodeThenEncodeIsAnExactRoundTripForTheAmount) {
    std::mt19937_64 rng(0xA11CE5ull);
    for (int i = 0; i < 20000; ++i) {
        double d = fromBits(rng());
        if (!std::isfinite(d)) continue;
        json j = validEvent();
        j["transaction_amt"] = d;  // nlohmann writes a round-trip-safe literal
        const auto r = decode(j);
        ASSERT_TRUE(r.ok());
        ASSERT_EQ(bits(r.event->raw.amount), bits(d));
        const json out = json::parse(tr::encodeFeatureVector(sampleVector(), *r.event, kTs));
        ASSERT_EQ(bits(out["transaction_amt"].get<double>()), bits(d));
    }
}

// ---------------------------------------------------------------------------------------
// end to end: decode -> FeaturePipeline -> encode
// ---------------------------------------------------------------------------------------

rd::FrequencyTableProvider makeTable() {
    using T = rd::FrequencyTableProvider::FieldFrequencyTable;
    return rd::FrequencyTableProvider("test-freq-v1", 1000, 1.0,  //
                                      T{3, {{1111, 50}}}, T{4, {{2, 10}}}, T{5, {{150, 20}}},
                                      T{6, {{226, 30}}}, T{7, {{315, 40}}}, T{8, {{87, 7}}});
}

json pipelineEvent(const char* id, std::int64_t dt, double amt, json card2, json card4, bool identity) {
    return json{{"schema_version", "1.0.0"},
                {"event_id", std::string("evt-") + id},
                {"transaction_id", id},
                {"transaction_dt", dt},
                {"event_published_at_utc", kTs},
                {"transaction_amt", amt},
                {"card1", 1111},
                {"card2", std::move(card2)},
                {"card3", 150},
                {"card5", 226},
                {"addr1", 315},
                {"addr2", 87},
                {"card4", std::move(card4)},
                {"identity_metadata_present", identity}};
}

TEST(FeatureCodecEndToEnd, DecodedEventsDriveTheUnchangedPipelineAndSerialiseExactly) {
    const rd::FrequencyTableProvider table = makeTable();
    FeaturePipeline pipeline(table);

    auto run = [&](const json& ev, FeatureVector* vec_out) {
        const auto d = decode(ev);
        EXPECT_TRUE(d.ok());
        const FeatureVector vec = pipeline.process(d.event->raw);
        if (vec_out) *vec_out = vec;
        return json::parse(tr::encodeFeatureVector(vec, *d.event, "2026-09-13T14:02:31.402Z"));
    };

    FeatureVector v1, v2, v3;
    const json o1 = run(pipelineEvent("T1", 1000, 10.5, 2, "visa", false), &v1);
    const json o2 = run(pipelineEvent("T2", 1600, 20.0, 2, nullptr, true), &v2);
    const json o3 = run(pipelineEvent("T3", 1700, 5.25, nullptr, "mastercard", true), &v3);

    // First sight of an entity: nothing prior (point-in-time: the event does not see itself).
    EXPECT_EQ(o1["entity_has_prior_txn"], false);
    EXPECT_EQ(o1["time_since_entity_last_txn_seconds"], -1);
    EXPECT_EQ(o1["txn_count_1h"], 0);

    // Second event, same entity key, 600 s later: sees exactly the first.
    EXPECT_EQ(o2["entity_has_prior_txn"], true);
    EXPECT_EQ(o2["time_since_entity_last_txn_seconds"], 600);
    EXPECT_EQ(o2["txn_count_1h"], 1);
    EXPECT_EQ(o2["txn_count_24h"], 1);

    // Null card2 flows through the unchanged placeholder logic.
    EXPECT_EQ(o3["entity_key_has_missing_component"], true);
    EXPECT_EQ(o1["entity_key_has_missing_component"], false);

    // Pass-through fields.
    EXPECT_EQ(o1["transaction_amt"].get<double>(), 10.5);
    EXPECT_EQ(o1["card4"], "visa");
    EXPECT_EQ(o1["identity_info_present"], false);
    EXPECT_TRUE(o2["card4"].is_null());
    EXPECT_EQ(o2["identity_info_present"], true);
    EXPECT_EQ(o3["card4"], "mastercard");

    // Versions.
    EXPECT_EQ(o1["frequency_table_version"], "test-freq-v1");
    EXPECT_EQ(o1["feature_contract_version"], "1.8");

    // The wire carries exactly what the pipeline computed, bit for bit.
    for (const auto& [out, vec] : {std::pair<const json*, const FeatureVector*>{&o1, &v1},
                                   {&o2, &v2},
                                   {&o3, &v3}}) {
        EXPECT_EQ(bits((*out)["freq_card1"].get<double>()), bits(vec->freq_card1));
        EXPECT_EQ(bits((*out)["freq_card2"].get<double>()), bits(vec->freq_card2));
        EXPECT_EQ(bits((*out)["freq_card3"].get<double>()), bits(vec->freq_card3));
        EXPECT_EQ(bits((*out)["freq_card5"].get<double>()), bits(vec->freq_card5));
        EXPECT_EQ(bits((*out)["freq_addr1"].get<double>()), bits(vec->freq_addr1));
        EXPECT_EQ(bits((*out)["freq_addr2"].get<double>()), bits(vec->freq_addr2));
        EXPECT_EQ(bits((*out)["amount_zscore_vs_entity_history"].get<double>()),
                  bits(vec->amount_zscore_vs_entity_history));
        EXPECT_EQ((*out)["entity_amount_history_sufficient"].get<bool>(),
                  vec->entity_amount_history_sufficient);
    }
}

TEST(FeatureCodecEndToEnd, RejectedEventNeverReachesPipelineSoStateIsUntouched) {
    const rd::FrequencyTableProvider table = makeTable();
    FeaturePipeline pipeline(table);

    // The caller contract: only ok() results are processed.
    json bad = pipelineEvent("T1", 1000, 10.5, 2, "visa", false);
    bad["card1"] = "1111";
    const auto rejected = decode(bad);
    ASSERT_FALSE(rejected.ok());

    // Pipeline state is as if T1 never existed: the next valid event sees no prior.
    const auto good = decode(pipelineEvent("T2", 1100, 20.0, 2, "visa", false));
    ASSERT_TRUE(good.ok());
    const FeatureVector v = pipeline.process(good.event->raw);
    EXPECT_FALSE(v.entity_has_prior_txn);
}

}  // namespace