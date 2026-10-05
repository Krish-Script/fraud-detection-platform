// Python <-> C++ parity test.
//
// Replays EVERY transaction of tests/parity/golden_vectors.json, in fixture order,
// through the existing C++ feature components and compares each resulting
// FeatureVector against the Python-generated expected vector:
//   * int / bool / string fields : exact equality
//   * float fields               : absolute tolerance 1e-5
//
// Composition: the feature_engine library contains the individual features, the two
// history stores and the FeatureVector DTO, but NO pipeline/orchestrator that wires
// them together (see the source list of the feature_engine target). This test therefore
// composes them itself, in the order their headers document:
//     1. compute every feature   (read-only: Engine::compute is const)
//     2. record the transaction  (Engine::record, exactly once, into BOTH stores)
// so a transaction can never see itself. It is a component-level parity check under that
// documented composition; it does not prove any future production pipeline composes the
// components the same way.
//
// Pass/fail uses GoogleTest assertions only (never assert()), so it behaves identically in
// Debug and Release builds. Fixture path: env PARITY_GOLDEN_VECTORS if set, otherwise the
// absolute path baked in by tests/CMakeLists.txt. The current working directory is never used.

#include <gtest/gtest.h>

#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <limits>
#include <map>
#include <optional>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <variant>
#include <vector>

#include <nlohmann/json.hpp>

#include "feature_engine/entity/entity_amount_history.hpp"
#include "feature_engine/entity/entity_history_manager.hpp"
#include "feature_engine/entity/proxy_entity_key.hpp"
#include "feature_engine/features/behavioral/amount_zscore_vs_entity_history.hpp"
#include "feature_engine/features/behavioral/time_since_entity_last_txn.hpp"
#include "feature_engine/features/behavioral/txn_count_recent_window.hpp"
#include "feature_engine/features/frequency_encoding.hpp"
#include "feature_engine/reference_data/frequency_table_provider.hpp"
#include "feature_engine/vector/feature_vector.hpp"

#ifndef PARITY_GOLDEN_VECTORS_PATH
#error "PARITY_GOLDEN_VECTORS_PATH must be defined by the build (see tests/CMakeLists.txt)"
#endif

static_assert(NLOHMANN_JSON_VERSION_MAJOR == 3 && NLOHMANN_JSON_VERSION_MINOR == 11 &&
                  NLOHMANN_JSON_VERSION_PATCH == 2,
              "the parity test requires nlohmann/json exactly v3.11.2");

namespace ent = feature_engine::entity;
namespace beh = feature_engine::features::behavioral;
namespace feat = feature_engine::features;
namespace rd = feature_engine::reference_data;
namespace vec = feature_engine::vector;
using json = nlohmann::json;

namespace {

constexpr double kFloatAbsTolerance = 1e-5;
constexpr const char* kSupportedSchemaVersion = "1.0";
constexpr std::size_t kMaxReportedMismatches = 100;

// Window lengths per the TxnCountRecentWindowFeature header (feature_contract.md section D.2).
// The 24h window is also the largest window EntityHistoryManager can answer.
constexpr std::int64_t kWindow1hSeconds = 3600;
constexpr std::int64_t kWindow24hSeconds = ent::EntityHistoryManager::kMaxRetainedWindowSeconds;

// ---------------------------------------------------------------------------------------
// Strict JSON accessors. All throw std::runtime_error with a descriptive message.
// ---------------------------------------------------------------------------------------
std::int64_t asInt64(const json& v, const std::string& what) {
    if (!v.is_number_integer()) {
        throw std::runtime_error(what + ": expected an integer, got " + v.dump());
    }
    if (v.is_number_unsigned() && v.get<std::uint64_t>() >
                                      static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())) {
        throw std::runtime_error(what + ": integer exceeds int64 range: " + v.dump());
    }
    return v.get<std::int64_t>();
}

std::int32_t asInt32(const json& v, const std::string& what) {
    const std::int64_t x = asInt64(v, what);
    if (x < std::numeric_limits<std::int32_t>::min() || x > std::numeric_limits<std::int32_t>::max()) {
        throw std::runtime_error(what + ": integer outside int32 range: " + v.dump());
    }
    return static_cast<std::int32_t>(x);
}

std::optional<std::int32_t> asOptInt32(const json& v, const std::string& what) {
    if (v.is_null()) {
        return std::nullopt;
    }
    return asInt32(v, what);
}

double asDouble(const json& v, const std::string& what) {
    if (!v.is_number()) {
        throw std::runtime_error(what + ": expected a number, got " + v.dump());
    }
    const double d = v.get<double>();
    if (!std::isfinite(d)) {
        throw std::runtime_error(what + ": non-finite number: " + v.dump());
    }
    return d;
}

std::string asString(const json& v, const std::string& what) {
    if (!v.is_string()) {
        throw std::runtime_error(what + ": expected a string, got " + v.dump());
    }
    return v.get<std::string>();
}

const json& requireKey(const json& obj, const std::string& key, const std::string& what) {
    if (!obj.is_object()) {
        throw std::runtime_error(what + ": expected an object, got " + obj.dump().substr(0, 80));
    }
    const auto it = obj.find(key);
    if (it == obj.end()) {
        throw std::runtime_error(what + ": missing required key '" + key + "'");
    }
    return *it;
}

// The object's key set must equal `expected` exactly: nothing missing, nothing silently ignored.
void requireExactKeys(const json& obj, const std::set<std::string>& expected, const std::string& what) {
    if (!obj.is_object()) {
        throw std::runtime_error(what + ": expected an object");
    }
    std::set<std::string> actual;
    for (const auto& item : obj.items()) {
        actual.insert(item.key());
    }
    for (const std::string& k : expected) {
        if (actual.count(k) == 0) {
            throw std::runtime_error(what + ": missing key '" + k + "'");
        }
    }
    for (const std::string& k : actual) {
        if (expected.count(k) == 0) {
            throw std::runtime_error(what + ": unexpected key '" + k + "'");
        }
    }
}

const std::set<std::string> kFeatureVectorFields = {
    "transaction_id",
    "transaction_dt",
    "entity_key_has_missing_component",
    "txn_count_1h",
    "txn_count_24h",
    "entity_has_prior_txn",
    "time_since_entity_last_txn_seconds",
    "frequency_table_version",
    "freq_card1",
    "freq_card2",
    "freq_card3",
    "freq_card5",
    "freq_addr1",
    "freq_addr2",
    "amount_zscore_vs_entity_history",
    "entity_amount_history_sufficient",
};

const std::set<std::string> kInputFields = {
    "transaction_id", "transaction_dt", "transaction_amt", "card1", "card2", "card3", "card5", "addr1", "addr2",
};

const std::set<std::string> kFrequencyFields = {"card1", "card2", "card3", "card5", "addr1", "addr2"};

// ---------------------------------------------------------------------------------------
// Fixture loading and structural validation
// ---------------------------------------------------------------------------------------
void requireContractInt(const json& node, const std::string& what, std::int64_t cpp_value) {
    const std::int64_t fixture_value = asInt64(node, what);
    if (fixture_value != cpp_value) {
        std::ostringstream os;
        os << "contract mismatch at " << what << ": fixture=" << fixture_value << " C++=" << cpp_value
           << " (the fixture was generated against different contract constants)";
        throw std::runtime_error(os.str());
    }
}

void validateFixtureStructure(const json& doc) {
    requireExactKeys(doc,
                     {"schema_version", "generated_by", "expected_values_source", "processing_rule",
                      "contract_constants", "feature_field_kinds", "frequency_tables", "scenarios"},
                     "fixture root");

    const std::string schema = asString(doc.at("schema_version"), "schema_version");
    if (schema != kSupportedSchemaVersion) {
        throw std::runtime_error("unsupported schema_version '" + schema + "' (this test supports '" +
                                 kSupportedSchemaVersion + "')");
    }

    // Constants the fixture declares must equal what the C++ code actually defines.
    const json& cc = doc.at("contract_constants");
    requireExactKeys(cc,
                     {"k_hist", "max_retained_window_seconds", "window_1h_seconds", "window_24h_seconds",
                      "null_placeholders"},
                     "contract_constants");
    requireContractInt(cc.at("k_hist"), "contract_constants.k_hist",
                       static_cast<std::int64_t>(ent::EntityAmountHistory::kHist));
    requireContractInt(cc.at("max_retained_window_seconds"), "contract_constants.max_retained_window_seconds",
                       ent::EntityHistoryManager::kMaxRetainedWindowSeconds);
    requireContractInt(cc.at("window_1h_seconds"), "contract_constants.window_1h_seconds", kWindow1hSeconds);
    requireContractInt(cc.at("window_24h_seconds"), "contract_constants.window_24h_seconds", kWindow24hSeconds);
    const json& ph = cc.at("null_placeholders");
    requireExactKeys(ph, {"card2", "card3", "card5", "addr1"}, "contract_constants.null_placeholders");
    requireContractInt(ph.at("card2"), "contract_constants.null_placeholders.card2", ent::kCard2NullPlaceholder);
    requireContractInt(ph.at("card3"), "contract_constants.null_placeholders.card3", ent::kCard3NullPlaceholder);
    requireContractInt(ph.at("card5"), "contract_constants.null_placeholders.card5", ent::kCard5NullPlaceholder);
    requireContractInt(ph.at("addr1"), "contract_constants.null_placeholders.addr1", ent::kAddr1NullPlaceholder);

    // Every FeatureVector field must have a declared kind, and nothing else.
    const json& kinds = doc.at("feature_field_kinds");
    requireExactKeys(kinds, kFeatureVectorFields, "feature_field_kinds");
    for (const auto& item : kinds.items()) {
        const std::string kind = asString(item.value(), "feature_field_kinds." + item.key());
        if (kind != "int" && kind != "bool" && kind != "string" && kind != "float") {
            throw std::runtime_error("feature_field_kinds." + item.key() + ": unknown kind '" + kind + "'");
        }
    }

    const json& tables = doc.at("frequency_tables");
    if (!tables.is_object() || tables.empty()) {
        throw std::runtime_error("frequency_tables: expected a non-empty object");
    }
    for (const auto& t : tables.items()) {
        const std::string what = "frequency_tables." + t.key();
        requireExactKeys(t.value(), {"frequency_table_version", "n_train_rows", "alpha", "fields"}, what);
        requireExactKeys(t.value().at("fields"), kFrequencyFields, what + ".fields");
    }

    const json& scenarios = doc.at("scenarios");
    if (!scenarios.is_array() || scenarios.empty()) {
        throw std::runtime_error("scenarios: expected a non-empty array");
    }
    std::set<std::string> names;
    std::size_t index = 0;
    for (const json& s : scenarios) {
        ++index;
        const std::string idx = "scenarios[" + std::to_string(index) + "]";
        const std::string name = asString(requireKey(s, "name", idx), idx + ".name");
        const std::string what = "scenario '" + name + "'";
        if (!names.insert(name).second) {
            throw std::runtime_error(what + ": duplicate scenario name");
        }
        const std::string table_id = asString(requireKey(s, "frequency_table_id", what), what + ".frequency_table_id");
        if (!tables.contains(table_id)) {
            throw std::runtime_error(what + ": unknown frequency_table_id '" + table_id + "'");
        }
        const json& txns = requireKey(s, "transactions", what);
        if (!txns.is_array() || txns.empty()) {
            throw std::runtime_error(what + ": 'transactions' must be a non-empty array");
        }
        std::size_t seq = 0;
        for (const json& entry : txns) {
            ++seq;
            const std::string tw = what + " transaction #" + std::to_string(seq);
            requireExactKeys(entry, {"input", "expected"}, tw);
            requireExactKeys(entry.at("input"), kInputFields, tw + ".input");
            requireExactKeys(entry.at("expected"), kFeatureVectorFields, tw + ".expected");
        }
    }
}

struct FixtureLoad {
    bool ok = false;
    std::string error;
    std::string path;
    json doc;
};

std::string resolveFixturePath() {
    if (const char* env = std::getenv("PARITY_GOLDEN_VECTORS")) {
        if (env[0] != '\0') {
            return env;
        }
    }
    return PARITY_GOLDEN_VECTORS_PATH;
}

FixtureLoad loadFixture() {
    FixtureLoad out;
    out.path = resolveFixturePath();
    std::error_code ec;
    const std::filesystem::path abs = std::filesystem::absolute(out.path, ec);
    const std::string shown = ec ? out.path : abs.string();

    std::ifstream stream(out.path, std::ios::binary);
    if (!stream) {
        out.error = "cannot open golden-vector fixture '" + shown +
                    "' (generate it with experiments/amount_zscore/generate_parity_vectors.py, or set "
                    "PARITY_GOLDEN_VECTORS to its location)";
        return out;
    }
    try {
        out.doc = json::parse(stream);
    } catch (const std::exception& ex) {
        out.error = "golden-vector fixture '" + shown + "' is not valid JSON: " + ex.what();
        return out;
    }
    try {
        validateFixtureStructure(out.doc);
    } catch (const std::exception& ex) {
        out.error = "golden-vector fixture '" + shown + "' is structurally inconsistent: " + ex.what();
        return out;
    }
    out.ok = true;
    return out;
}

const FixtureLoad& fixture() {
    static const FixtureLoad loaded = loadFixture();
    return loaded;
}

// ---------------------------------------------------------------------------------------
// Fixture -> C++ objects
// ---------------------------------------------------------------------------------------
rd::FrequencyTableProvider::FieldFrequencyTable parseFieldTable(const json& j, const std::string& what) {
    requireExactKeys(j, {"k", "counts"}, what);
    rd::FrequencyTableProvider::FieldFrequencyTable table;
    table.k = asInt32(j.at("k"), what + ".k");
    const json& counts = j.at("counts");
    if (!counts.is_array()) {
        throw std::runtime_error(what + ".counts: expected an array of [value, count] pairs");
    }
    for (const json& pair : counts) {
        if (!pair.is_array() || pair.size() != 2) {
            throw std::runtime_error(what + ".counts: expected [value, count] pair, got " + pair.dump());
        }
        const std::int32_t value = asInt32(pair.at(0), what + ".counts[value]");
        const std::int64_t count = asInt64(pair.at(1), what + ".counts[count]");
        if (!table.counts.emplace(value, count).second) {
            throw std::runtime_error(what + ".counts: duplicate value " + std::to_string(value));
        }
    }
    return table;
}

rd::FrequencyTableProvider parseProvider(const std::string& id, const json& j) {
    const std::string what = "frequency_tables." + id;
    const json& f = j.at("fields");
    return rd::FrequencyTableProvider(
        asString(j.at("frequency_table_version"), what + ".frequency_table_version"),
        asInt64(j.at("n_train_rows"), what + ".n_train_rows"), asDouble(j.at("alpha"), what + ".alpha"),
        parseFieldTable(f.at("card1"), what + ".fields.card1"), parseFieldTable(f.at("card2"), what + ".fields.card2"),
        parseFieldTable(f.at("card3"), what + ".fields.card3"), parseFieldTable(f.at("card5"), what + ".fields.card5"),
        parseFieldTable(f.at("addr1"), what + ".fields.addr1"), parseFieldTable(f.at("addr2"), what + ".fields.addr2"));
}

struct TxnInput {
    std::string id;
    std::int64_t dt = 0;
    double amount = 0.0;
    std::int32_t card1 = 0;
    std::optional<std::int32_t> card2, card3, card5, addr1, addr2;
};

TxnInput parseInput(const json& in, const std::string& what) {
    TxnInput t;
    t.id = asString(in.at("transaction_id"), what + ".transaction_id");
    t.dt = asInt64(in.at("transaction_dt"), what + ".transaction_dt");
    t.amount = asDouble(in.at("transaction_amt"), what + ".transaction_amt");
    t.card1 = asInt32(in.at("card1"), what + ".card1");
    t.card2 = asOptInt32(in.at("card2"), what + ".card2");
    t.card3 = asOptInt32(in.at("card3"), what + ".card3");
    t.card5 = asOptInt32(in.at("card5"), what + ".card5");
    t.addr1 = asOptInt32(in.at("addr1"), what + ".addr1");
    t.addr2 = asOptInt32(in.at("addr2"), what + ".addr2");
    return t;
}

// ---------------------------------------------------------------------------------------
// Composition of the existing C++ components. No feature logic lives here.
// ---------------------------------------------------------------------------------------
class Engine {
public:
    explicit Engine(const rd::FrequencyTableProvider& table)
        : table_(table),
          count_1h_(kWindow1hSeconds),
          count_24h_(kWindow24hSeconds),
          freq_card1_(rd::FrequencyField::kCard1),
          freq_card2_(rd::FrequencyField::kCard2),
          freq_card3_(rd::FrequencyField::kCard3),
          freq_card5_(rd::FrequencyField::kCard5),
          freq_addr1_(rd::FrequencyField::kAddr1),
          freq_addr2_(rd::FrequencyField::kAddr2) {}

    // Phase 1: READ ONLY. const => the compiler guarantees the stores are not mutated, so the
    // current transaction is invisible to its own features (strict point-in-time).
    vec::FeatureVector compute(const TxnInput& in) const {
        const ent::ProxyEntityKeyResult kr = ent::buildProxyEntityKey(in.card1, in.card2, in.card3, in.card5, in.addr1);

        vec::FeatureVector v;
        v.transaction_id = in.id;
        v.transaction_dt = in.dt;
        v.entity_key_has_missing_component = kr.has_missing_component;
        v.txn_count_1h = count_1h_.compute(history_, kr.key, in.dt);
        v.txn_count_24h = count_24h_.compute(history_, kr.key, in.dt);

        const beh::TimeSinceEntityLastTxnFeature::Result since = time_since_.compute(history_, kr.key, in.dt);
        v.entity_has_prior_txn = since.entity_has_prior_txn;
        v.time_since_entity_last_txn_seconds = since.time_since_entity_last_txn_seconds;

        v.frequency_table_version = table_.frequencyTableVersion();
        v.freq_card1 = freq_card1_.compute(table_, std::optional<std::int32_t>{in.card1});
        v.freq_card2 = freq_card2_.compute(table_, in.card2);
        v.freq_card3 = freq_card3_.compute(table_, in.card3);
        v.freq_card5 = freq_card5_.compute(table_, in.card5);
        v.freq_addr1 = freq_addr1_.compute(table_, in.addr1);
        v.freq_addr2 = freq_addr2_.compute(table_, in.addr2);

        const beh::AmountZscoreResult z =
            beh::computeAmountZscoreVsEntityHistory(amounts_, kr.key, in.dt, in.amount);
        v.amount_zscore_vs_entity_history = z.zscore;
        v.entity_amount_history_sufficient = z.history_sufficient;
        return v;
    }

    // Phase 2: WRITE, exactly once per transaction, into both stores, only after compute().
    void record(const TxnInput& in) {
        const ent::ProxyEntityKey key =
            ent::buildProxyEntityKey(in.card1, in.card2, in.card3, in.card5, in.addr1).key;
        history_.recordTransaction(key, in.dt);
        amounts_.recordTransaction(key, in.dt, in.amount);
    }

private:
    const rd::FrequencyTableProvider& table_;
    ent::EntityHistoryManager history_;
    ent::EntityAmountHistory amounts_;
    beh::TxnCountRecentWindowFeature count_1h_;
    beh::TxnCountRecentWindowFeature count_24h_;
    beh::TimeSinceEntityLastTxnFeature time_since_;
    feat::FrequencyEncodingFeature freq_card1_;
    feat::FrequencyEncodingFeature freq_card2_;
    feat::FrequencyEncodingFeature freq_card3_;
    feat::FrequencyEncodingFeature freq_card5_;
    feat::FrequencyEncodingFeature freq_addr1_;
    feat::FrequencyEncodingFeature freq_addr2_;
};

// ---------------------------------------------------------------------------------------
// Comparison and diagnostics
// ---------------------------------------------------------------------------------------
using Value = std::variant<std::int64_t, bool, std::string, double>;
using FieldMap = std::map<std::string, Value>;

FieldMap toFieldMap(const vec::FeatureVector& v) {
    FieldMap m;
    m.emplace("transaction_id", Value{std::in_place_type<std::string>, v.transaction_id});
    m.emplace("transaction_dt", Value{std::in_place_type<std::int64_t>, v.transaction_dt});
    m.emplace("entity_key_has_missing_component", Value{std::in_place_type<bool>, v.entity_key_has_missing_component});
    m.emplace("txn_count_1h", Value{std::in_place_type<std::int64_t>, v.txn_count_1h});
    m.emplace("txn_count_24h", Value{std::in_place_type<std::int64_t>, v.txn_count_24h});
    m.emplace("entity_has_prior_txn", Value{std::in_place_type<bool>, v.entity_has_prior_txn});
    m.emplace("time_since_entity_last_txn_seconds",
              Value{std::in_place_type<std::int64_t>, v.time_since_entity_last_txn_seconds});
    m.emplace("frequency_table_version", Value{std::in_place_type<std::string>, v.frequency_table_version});
    m.emplace("freq_card1", Value{std::in_place_type<double>, v.freq_card1});
    m.emplace("freq_card2", Value{std::in_place_type<double>, v.freq_card2});
    m.emplace("freq_card3", Value{std::in_place_type<double>, v.freq_card3});
    m.emplace("freq_card5", Value{std::in_place_type<double>, v.freq_card5});
    m.emplace("freq_addr1", Value{std::in_place_type<double>, v.freq_addr1});
    m.emplace("freq_addr2", Value{std::in_place_type<double>, v.freq_addr2});
    m.emplace("amount_zscore_vs_entity_history",
              Value{std::in_place_type<double>, v.amount_zscore_vs_entity_history});
    m.emplace("entity_amount_history_sufficient",
              Value{std::in_place_type<bool>, v.entity_amount_history_sufficient});
    return m;
}

struct Context {
    std::string scenario;
    std::size_t seq = 0;  // 1-based position inside the scenario
    std::string txn_id;
};

struct Report {
    std::size_t scenarios_run = 0;
    std::size_t scenarios_failed = 0;
    std::size_t transactions_processed = 0;
    std::size_t fields_compared = 0;
    std::size_t mismatches = 0;
    std::vector<std::string> lines;  // first kMaxReportedMismatches only

    void add(std::string line) {
        ++mismatches;
        if (lines.size() < kMaxReportedMismatches) {
            lines.push_back(std::move(line));
        }
    }
};

std::string head(const Context& c, const std::string& field) {
    std::ostringstream os;
    os << "PARITY MISMATCH scenario='" << c.scenario << "' seq=" << c.seq << " transaction_id='" << c.txn_id
       << "' field='" << field << "': ";
    return os.str();
}

std::string fmtDouble(double v) {
    std::ostringstream os;
    os << std::setprecision(17) << v;
    return os.str();
}

void compareVectors(const Context& c, const json& expected, const json& kinds, const FieldMap& actual, Report& rep) {
    // Declared kinds, the fixture's expected object and the C++ field map must agree on the field set.
    if (actual.size() != kinds.size()) {
        rep.add(head(c, "<field set>") + "C++ produced " + std::to_string(actual.size()) +
                " fields but the fixture declares " + std::to_string(kinds.size()));
    }
    for (const auto& item : kinds.items()) {
        const std::string& name = item.key();
        const std::string kind = item.value().get<std::string>();
        ++rep.fields_compared;

        if (!expected.contains(name)) {
            rep.add(head(c, name) + "field is missing from the fixture's expected vector");
            continue;
        }
        const auto ait = actual.find(name);
        if (ait == actual.end()) {
            rep.add(head(c, name) + "field has no counterpart in the C++ FeatureVector mapping");
            continue;
        }
        const json& e = expected.at(name);
        const Value& a = ait->second;

        if (kind == "int") {
            if (!e.is_number_integer() || !std::holds_alternative<std::int64_t>(a)) {
                rep.add(head(c, name) + "type mismatch (kind=int), expected JSON value " + e.dump());
                continue;
            }
            const std::int64_t ev = e.get<std::int64_t>();
            const std::int64_t av = std::get<std::int64_t>(a);
            if (ev != av) {
                rep.add(head(c, name) + "expected=" + std::to_string(ev) + " actual=" + std::to_string(av));
            }
        } else if (kind == "bool") {
            if (!e.is_boolean() || !std::holds_alternative<bool>(a)) {
                rep.add(head(c, name) + "type mismatch (kind=bool), expected JSON value " + e.dump());
                continue;
            }
            const bool ev = e.get<bool>();
            const bool av = std::get<bool>(a);
            if (ev != av) {
                rep.add(head(c, name) + std::string("expected=") + (ev ? "true" : "false") +
                        " actual=" + (av ? "true" : "false"));
            }
        } else if (kind == "string") {
            if (!e.is_string() || !std::holds_alternative<std::string>(a)) {
                rep.add(head(c, name) + "type mismatch (kind=string), expected JSON value " + e.dump());
                continue;
            }
            const std::string ev = e.get<std::string>();
            const std::string& av = std::get<std::string>(a);
            if (ev != av) {
                rep.add(head(c, name) + "expected='" + ev + "' actual='" + av + "'");
            }
        } else {  // "float" (kinds were validated at load time)
            if (!e.is_number() || !std::holds_alternative<double>(a)) {
                rep.add(head(c, name) + "type mismatch (kind=float), expected JSON value " + e.dump());
                continue;
            }
            const double ev = e.get<double>();
            const double av = std::get<double>(a);
            if (!std::isfinite(ev) || !std::isfinite(av)) {
                rep.add(head(c, name) + "non-finite value expected=" + fmtDouble(ev) + " actual=" + fmtDouble(av));
                continue;
            }
            const double diff = std::fabs(av - ev);
            if (!(diff <= kFloatAbsTolerance)) {
                rep.add(head(c, name) + "expected=" + fmtDouble(ev) + " actual=" + fmtDouble(av) +
                        " abs_diff=" + fmtDouble(diff) + " tolerance=" + fmtDouble(kFloatAbsTolerance));
            }
        }
    }
}

void runScenario(const json& scenario, const std::map<std::string, rd::FrequencyTableProvider>& tables,
                 const json& kinds, Report& rep) {
    ++rep.scenarios_run;
    const std::size_t mismatches_before = rep.mismatches;
    const std::string name = scenario.at("name").get<std::string>();
    const std::string table_id = scenario.at("frequency_table_id").get<std::string>();

    Engine engine(tables.at(table_id));  // fresh, empty history stores for every scenario
    std::size_t processed_here = 0;
    std::size_t seq = 0;
    std::int64_t previous_dt = std::numeric_limits<std::int64_t>::min();

    for (const json& entry : scenario.at("transactions")) {
        ++seq;
        Context ctx{name, seq, "<unparsed>"};
        try {
            const TxnInput in = parseInput(entry.at("input"), "scenario '" + name + "' #" + std::to_string(seq) + ".input");
            ctx.txn_id = in.id;

            // The C++ stores assume nondecreasing dt and finite amounts (assert()s, Debug only).
            // Refuse to feed them anything else instead of crashing or silently mis-computing.
            if (in.dt < previous_dt) {
                throw std::runtime_error("fixture violates the V1 nondecreasing-transaction_dt assumption (" +
                                         std::to_string(in.dt) + " < " + std::to_string(previous_dt) + ")");
            }
            previous_dt = in.dt;

            const vec::FeatureVector actual = engine.compute(in);  // 1. read-only
            compareVectors(ctx, entry.at("expected"), kinds, toFieldMap(actual), rep);
            engine.record(in);  // 2. record exactly once, after all reads
            ++rep.transactions_processed;
            ++processed_here;
        } catch (const std::exception& ex) {
            rep.add(head(ctx, "<processing>") + ex.what() +
                    " -- scenario aborted because later transactions depend on this state");
            break;
        }
    }

    const std::size_t scenario_mismatches = rep.mismatches - mismatches_before;
    if (scenario_mismatches != 0) {
        ++rep.scenarios_failed;
    }
    std::cout << "[parity] " << (scenario_mismatches == 0 ? "PASS" : "FAIL") << " scenario=" << name
              << " transactions=" << processed_here << "/" << scenario.at("transactions").size()
              << " mismatches=" << scenario_mismatches << std::endl;
}

}  // namespace

// ---------------------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------------------
TEST(PythonCppParity, FixtureIsPresentWellFormedAndMatchesCppContract) {
    const FixtureLoad& f = fixture();
    ASSERT_TRUE(f.ok) << f.error;

    std::size_t transactions = 0;
    for (const json& s : f.doc.at("scenarios")) {
        transactions += s.at("transactions").size();
    }
    EXPECT_GT(transactions, 0u);
    std::cout << "[parity] fixture=" << f.path << " scenarios=" << f.doc.at("scenarios").size()
              << " transactions=" << transactions << std::endl;
}

TEST(PythonCppParity, ReplaysEveryGoldenTransactionInOrder) {
    const FixtureLoad& f = fixture();
    ASSERT_TRUE(f.ok) << f.error;
    const json& doc = f.doc;

    std::map<std::string, rd::FrequencyTableProvider> tables;
    try {
        for (const auto& item : doc.at("frequency_tables").items()) {
            tables.emplace(item.key(), parseProvider(item.key(), item.value()));
        }
    } catch (const std::exception& ex) {
        FAIL() << "golden-vector fixture '" << f.path << "': invalid frequency table: " << ex.what();
    }

    std::size_t fixture_transactions = 0;
    for (const json& s : doc.at("scenarios")) {
        fixture_transactions += s.at("transactions").size();
    }

    const json& kinds = doc.at("feature_field_kinds");
    Report rep;
    for (const json& scenario : doc.at("scenarios")) {
        runScenario(scenario, tables, kinds, rep);
    }

    std::cout << "[parity] scenarios=" << rep.scenarios_run << " failed_scenarios=" << rep.scenarios_failed
              << " transactions_processed=" << rep.transactions_processed << "/" << fixture_transactions
              << " fields_compared=" << rep.fields_compared << " mismatches=" << rep.mismatches << std::endl;

    for (const std::string& line : rep.lines) {
        ADD_FAILURE() << line;
    }
    if (rep.mismatches > rep.lines.size()) {
        ADD_FAILURE() << (rep.mismatches - rep.lines.size()) << " further mismatch(es) not shown (first "
                      << kMaxReportedMismatches << " printed)";
    }
    EXPECT_EQ(rep.scenarios_run, doc.at("scenarios").size()) << "not every fixture scenario was run";
    EXPECT_EQ(rep.transactions_processed, fixture_transactions) << "not every fixture transaction was processed";
    EXPECT_EQ(rep.fields_compared, fixture_transactions * kinds.size()) << "not every field was compared";
    EXPECT_EQ(rep.mismatches, 0u);
}