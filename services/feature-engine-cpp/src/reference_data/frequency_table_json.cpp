#include "feature_engine/reference_data/frequency_table_json.hpp"

#include <nlohmann/json.hpp>

#include <array>
#include <charconv>
#include <cmath>
#include <fstream>
#include <limits>
#include <sstream>
#include <stdexcept>
#include <string_view>
#include <unordered_set>
#include <vector>

#include "feature_engine/reference_data/sha256.hpp"

namespace feature_engine::reference_data {

namespace {

using json = nlohmann::json;

[[noreturn]] void bad(const std::string& where, const std::string& what) {
    throw std::runtime_error("frequency table: " + where + ": " + what);
}

const json& need(const json& obj, const char* key, std::string_view where) {
    const auto it = obj.find(key);
    if (it == obj.end()) bad(std::string(where), std::string("missing key '") + key + "'");
    return *it;
}

void onlyKeys(const json& obj, std::initializer_list<const char*> allowed, const std::string& where) {
    for (auto it = obj.begin(); it != obj.end(); ++it) {
        bool ok = false;
        for (const char* a : allowed) ok = ok || it.key() == a;
        if (!ok) bad(where, "unknown key '" + it.key() + "'");
    }
}

std::int64_t asInt64(const json& v, const std::string& where) {
    if (!v.is_number_integer()) bad(where, "expected an integer");
    if (v.is_number_unsigned() &&
        v.get<std::uint64_t>() > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())) {
        bad(where, "integer does not fit in int64");
    }
    return v.get<std::int64_t>();
}

std::int32_t parseInt32Key(const std::string& s, const std::string& where) {
    std::int32_t out = 0;
    const char* first = s.data();
    const char* last = s.data() + s.size();
    const auto [ptr, ec] = std::from_chars(first, last, out);
    if (s.empty() || ec != std::errc{} || ptr != last || (s.size() > 1 && s[0] == '0') ||
        (s.size() > 2 && s[0] == '-' && s[1] == '0') || s == "-0") {
        bad(where, "counts key '" + s + "' is not a canonical decimal int32");
    }
    return out;
}

struct ReservedPlaceholder {
    std::int32_t value;
    std::string_view field;
};

constexpr std::array<ReservedPlaceholder, 5> kReservedPlaceholders{{
    {-1, "card2"},
    {-2, "card3"},
    {-3, "card5"},
    {-4, "addr1"},
    {-5, "addr2"},
}};

void checkReservedPlaceholderKey(const std::string& field, std::int32_t key, const std::string& where) {
    for (const auto& reserved : kReservedPlaceholders) {
        if (key != reserved.value) continue;
        if (field == reserved.field) return;
        if (field == "card1") {
            bad(where, "card1 has no reserved missing-value placeholder; key '" + std::to_string(key) +
                           "' is reserved for field '" + std::string(reserved.field) + "'");
        }
        bad(where, "reserved placeholder '" + std::to_string(key) + "' belongs to field '" +
                       std::string(reserved.field) + "', not '" + field + "'");
    }
}

// --- duplicate object keys -----------------------------------------------------------------------
// nlohmann/json accepts {"a":1,"a":2} and keeps the last value. For this artifact that would let a
// repeated "counts" key or a repeated field silently replace data, so it is an error. Tracked with
// the library's own parse callback: one set of seen keys per currently-open object.
class DuplicateKeyDetector {
public:
    bool operator()(int /*depth*/, json::parse_event_t event, json& parsed) {
        if (event == json::parse_event_t::object_start) {
            open_objects_.emplace_back();
        } else if (event == json::parse_event_t::object_end) {
            if (!open_objects_.empty()) open_objects_.pop_back();
        } else if (event == json::parse_event_t::key && !open_objects_.empty()) {
            const std::string& key = parsed.get_ref<const std::string&>();
            if (!open_objects_.back().insert(key).second && first_duplicate_.empty()) first_duplicate_ = key;
        }
        return true;  // never discard anything
    }
    const std::string& firstDuplicate() const { return first_duplicate_; }

private:
    std::vector<std::unordered_set<std::string>> open_objects_;
    std::string first_duplicate_;
};

// --- artifact_schema_version: strict MAJOR.MINOR.PATCH --------------------------------------------
bool parseNumericComponent(std::string_view s, unsigned& out) {
    if (s.empty() || s.size() > 9) return false;  // <= 9 digits always fits in unsigned
    if (s.size() > 1 && s[0] == '0') return false;  // no leading zeros
    unsigned v = 0;
    for (const char c : s) {
        if (c < '0' || c > '9') return false;
        v = v * 10u + static_cast<unsigned>(c - '0');
    }
    out = v;
    return true;
}

void checkArtifactSchemaVersion(const json& v) {
    if (!v.is_string()) bad("artifact_schema_version", "expected a string");
    const std::string s = v.get<std::string>();
    const auto d1 = s.find('.');
    const auto d2 = (d1 == std::string::npos) ? std::string::npos : s.find('.', d1 + 1);
    const auto d3 = (d2 == std::string::npos) ? std::string::npos : s.find('.', d2 + 1);
    unsigned major = 0, minor = 0, patch = 0;
    if (d1 == std::string::npos || d2 == std::string::npos || d3 != std::string::npos ||
        !parseNumericComponent(std::string_view(s).substr(0, d1), major) ||
        !parseNumericComponent(std::string_view(s).substr(d1 + 1, d2 - d1 - 1), minor) ||
        !parseNumericComponent(std::string_view(s).substr(d2 + 1), patch)) {
        bad("artifact_schema_version", "'" + s + "' is not a strict MAJOR.MINOR.PATCH version");
    }
    if (major != kArtifactSchemaMajor) {
        bad("artifact_schema_version", "unsupported major version " + std::to_string(major) +
                                           " (this loader reads major " + std::to_string(kArtifactSchemaMajor) + ")");
    }
    if (minor > kArtifactSchemaMaxMinor) {
        bad("artifact_schema_version", "minor version " + std::to_string(minor) + " is newer than this loader supports (" +
                                           std::to_string(kArtifactSchemaMaxMinor) + ")");
    }
}

// --- frequency_table_version: identifier ---------------------------------------------------------
void checkTableVersionLabel(const json& v) {
    if (!v.is_string()) bad("frequency_table_version", "expected a string");
    const std::string& s = v.get_ref<const std::string&>();
    const auto alnum = [](char c) { return (c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z'); };
    bool ok = !s.empty() && s.size() <= 64 && alnum(s[0]);
    for (const char c : s) ok = ok && (alnum(c) || c == '.' || c == '_' || c == '-');
    if (!ok) bad("frequency_table_version", "must be 1..64 characters from [A-Za-z0-9._-], starting with a letter or digit");
}

FrequencyTableProvider::FieldFrequencyTable parseField(const json& f, const std::string& name,
                                                       std::int64_t n_train_rows, double alpha) {
    const std::string where = "fields." + name;
    if (!f.is_object()) bad(where, "expected an object");
    onlyKeys(f, {"k", "counts"}, where);

    FrequencyTableProvider::FieldFrequencyTable t;
    const std::int64_t k = asInt64(need(f, "k", where), where + ".k");
    if (k < 1 || k > std::numeric_limits<std::int32_t>::max()) bad(where + ".k", "must be in [1, 2^31-1]");
    t.k = static_cast<std::int32_t>(k);

    const json& counts = need(f, "counts", where);
    if (!counts.is_object()) bad(where + ".counts", "expected an object");

    std::int64_t sum = 0;
    for (auto it = counts.begin(); it != counts.end(); ++it) {
        const std::string at = where + ".counts['" + it.key() + "']";
        const std::int32_t value = parseInt32Key(it.key(), where + ".counts");
        checkReservedPlaceholderKey(name, value, at);
        const std::int64_t c = asInt64(it.value(), at);
        if (c < 1) bad(at, "count must be >= 1 (a level that was not observed in TRAIN is not listed)");
        // sum + c would exceed n_train_rows; compared this way round so it cannot overflow.
        if (c > n_train_rows - sum) bad(where + ".counts", "counts sum to more than n_train_rows");
        sum += c;
        t.counts.emplace(value, c);
    }
    if (sum != n_train_rows) {
        bad(where + ".counts", "counts sum to " + std::to_string(sum) + " but n_train_rows is " +
                                   std::to_string(n_train_rows) +
                                   " (every TRAIN row, including missing-value rows, must be counted)");
    }
    if (static_cast<std::int64_t>(t.counts.size()) != t.k) {
        bad(where, "k is " + std::to_string(t.k) + " but counts lists " + std::to_string(t.counts.size()) +
                       " levels (the table must list every level; k == counts.size())");
    }
    if (!std::isfinite(static_cast<double>(n_train_rows) + alpha * static_cast<double>(t.k))) {
        bad(where, "n_train_rows + alpha*k is not finite");
    }
    return t;
}

}  // namespace

FrequencyTableProvider parseFrequencyTableJson(std::string_view text,
                                               std::string_view expected_feature_contract_version) {
    DuplicateKeyDetector duplicates;
    const json doc = json::parse(
        text, [&duplicates](int depth, json::parse_event_t event, json& parsed) { return duplicates(depth, event, parsed); },
        /*allow_exceptions=*/false);
    if (doc.is_discarded()) bad("document", "not valid JSON");
    if (!duplicates.firstDuplicate().empty()) bad("document", "duplicate object key '" + duplicates.firstDuplicate() + "'");
    if (!doc.is_object()) bad("document", "top-level value is not an object");
    onlyKeys(doc,
             {"artifact_schema_version", "feature_contract_version", "frequency_table_version", "n_train_rows",
              "alpha", "fields"},
             "document");

    checkArtifactSchemaVersion(need(doc, "artifact_schema_version", "document"));

    const json& fcv = need(doc, "feature_contract_version", "document");
    if (!fcv.is_string()) bad("feature_contract_version", "expected a string");
    if (fcv.get_ref<const std::string&>() != expected_feature_contract_version) {
        bad("feature_contract_version", "table was fit for contract revision '" + fcv.get<std::string>() +
                                            "' but this build implements '" + std::string(expected_feature_contract_version) + "'");
    }

    const json& ver = need(doc, "frequency_table_version", "document");
    checkTableVersionLabel(ver);

    const std::int64_t n = asInt64(need(doc, "n_train_rows", "document"), "n_train_rows");
    if (n < 1 || n > kMaxExactTrainRows) bad("n_train_rows", "must be in [1, 2^53]");

    const json& a = need(doc, "alpha", "document");
    if (!a.is_number()) bad("alpha", "expected a number");
    const double alpha = a.get<double>();
    if (!std::isfinite(alpha) || !(alpha > 0.0)) bad("alpha", "must be finite and > 0");

    const json& fields = need(doc, "fields", "document");
    if (!fields.is_object()) bad("fields", "expected an object");
    onlyKeys(fields, {"card1", "card2", "card3", "card5", "addr1", "addr2"}, "fields");

    return FrequencyTableProvider(ver.get<std::string>(), n, alpha,
                                  parseField(need(fields, "card1", "fields"), "card1", n, alpha),
                                  parseField(need(fields, "card2", "fields"), "card2", n, alpha),
                                  parseField(need(fields, "card3", "fields"), "card3", n, alpha),
                                  parseField(need(fields, "card5", "fields"), "card5", n, alpha),
                                  parseField(need(fields, "addr1", "fields"), "addr1", n, alpha),
                                  parseField(need(fields, "addr2", "fields"), "addr2", n, alpha));
}

LoadedFrequencyTable loadFrequencyTableJsonFile(const std::string& path,
                                                std::string_view expected_feature_contract_version) {
    std::ifstream in(path, std::ios::binary);
    if (!in) throw std::runtime_error("frequency table: cannot open '" + path + "'");
    std::ostringstream ss;
    ss << in.rdbuf();
    if (in.bad()) throw std::runtime_error("frequency table: read error on '" + path + "'");
    const std::string bytes = ss.str();
    return LoadedFrequencyTable{parseFrequencyTableJson(bytes, expected_feature_contract_version), sha256Hex(bytes)};
}

}  // namespace feature_engine::reference_data
