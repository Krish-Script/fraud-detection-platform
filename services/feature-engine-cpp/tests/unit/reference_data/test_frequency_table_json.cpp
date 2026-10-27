#include <gtest/gtest.h>

#include <nlohmann/json.hpp>

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "feature_engine/reference_data/frequency_table_json.hpp"
#include "feature_engine/reference_data/sha256.hpp"

namespace {

namespace rd = feature_engine::reference_data;
using nlohmann::json;
using FF = rd::FrequencyTableProvider;

constexpr const char* kContract = "1.8";
constexpr std::int64_t kN = 1000;

// A field whose counts are given explicitly; k is derived so the field is internally consistent.
json fieldOf(const std::vector<std::pair<std::string, std::int64_t>>& counts) {
    json c = json::object();
    for (const auto& [key, count] : counts) c[key] = count;
    return json{{"k", static_cast<std::int64_t>(counts.size())}, {"counts", std::move(c)}};
}

// Every field sums to kN and lists every level: the artifact's invariants hold.
json validDoc() {
    return json{{"artifact_schema_version", "1.0.0"},
                {"feature_contract_version", kContract},
                {"frequency_table_version", "freq-table-1"},
                {"n_train_rows", kN},
                {"alpha", 1.0},
                {"fields",
                 {{"card1", fieldOf({{"1111", 950}, {"2222", 50}})},
                  {"card2", fieldOf({{"-1", 100}, {"452", 900}})},  // -1 = locked card2 placeholder
                  {"card3", fieldOf({{"-2", 10}, {"150", 990}})},
                  {"card5", fieldOf({{"-3", 5}, {"226", 995}})},
                  {"addr1", fieldOf({{"-4", 200}, {"315", 800}})},
                  {"addr2", fieldOf({{"87", 930}, {"60", 70}})}}}};
}

FF parse(const json& doc, const char* contract = kContract) {
    return rd::parseFrequencyTableJson(doc.dump(), contract);
}

void expectRejected(const std::string& text, const std::string& needle, const char* contract = kContract) {
    try {
        rd::parseFrequencyTableJson(text, contract);
        ADD_FAILURE() << "expected rejection mentioning '" << needle << "'";
    } catch (const std::runtime_error& e) {
        EXPECT_NE(std::string(e.what()).find(needle), std::string::npos) << e.what();
    }
}
void expectRejected(const json& doc, const std::string& needle) { expectRejected(doc.dump(), needle); }

// ---------------------------------------------------------------------------------------------
TEST(FrequencyTableJson, ValidDocumentLoadsEveryValue) {
    const FF t = parse(validDoc());
    EXPECT_EQ(t.frequencyTableVersion(), "freq-table-1");
    EXPECT_EQ(t.n(), kN);
    EXPECT_EQ(t.alpha(), 1.0);
    EXPECT_EQ(t.k(rd::FrequencyField::kCard1), 2);
    EXPECT_EQ(t.count(rd::FrequencyField::kCard1, 1111), 950);
    EXPECT_EQ(t.count(rd::FrequencyField::kCard2, -1), 100);  // negative placeholder keys
    EXPECT_EQ(t.count(rd::FrequencyField::kCard1, 42), 0);    // unseen
    EXPECT_EQ(t.count(rd::FrequencyField::kAddr2, 60), 70);
    EXPECT_EQ(t.k(rd::FrequencyField::kAddr1), 2);
}

// --- field-specific reserved missing-value placeholders -----------------------------------------
void replaceCountKey(json& doc, const char* field, const char* old_key, const char* new_key) {
    auto& counts = doc["fields"][field]["counts"];
    const std::int64_t count = counts.at(old_key).get<std::int64_t>();
    counts.erase(old_key);
    counts[new_key] = count;
}

TEST(FrequencyTableJson, ReservedPlaceholderIsAllowedOnlyForItsOwnField) {
    // The valid baseline already proves that card2=-1, card3=-2, card5=-3 and addr1=-4 are allowed.
    // addr2=-5 is also allowed when present.
    json with_addr2_placeholder = validDoc();
    with_addr2_placeholder["fields"]["addr2"]["counts"] = json{{"-5", 10}, {"87", 920}, {"60", 70}};
    with_addr2_placeholder["fields"]["addr2"]["k"] = 3;
    EXPECT_NO_THROW(parse(with_addr2_placeholder));

    // A field does not have to contain its placeholder if no TRAIN row was missing.
    EXPECT_NO_THROW(parse(validDoc()));  // addr2 has no -5 level here
}

TEST(FrequencyTableJson, RejectsReservedPlaceholderUnderWrongField) {
    struct Case {
        const char* field;
        const char* existing_key;
        const char* reserved_key;
        const char* owner;
    };
    const Case cases[] = {
        {"card2", "452", "-2", "card3"},
        {"card2", "452", "-3", "card5"},
        {"card2", "452", "-4", "addr1"},
        {"card2", "452", "-5", "addr2"},
        {"card3", "150", "-1", "card2"},
        {"card3", "150", "-3", "card5"},
        {"card3", "150", "-4", "addr1"},
        {"card3", "150", "-5", "addr2"},
        {"card5", "226", "-1", "card2"},
        {"card5", "226", "-2", "card3"},
        {"card5", "226", "-4", "addr1"},
        {"card5", "226", "-5", "addr2"},
        {"addr1", "315", "-1", "card2"},
        {"addr1", "315", "-2", "card3"},
        {"addr1", "315", "-3", "card5"},
        {"addr1", "315", "-5", "addr2"},
        {"addr2", "87", "-1", "card2"},
        {"addr2", "87", "-2", "card3"},
        {"addr2", "87", "-3", "card5"},
        {"addr2", "87", "-4", "addr1"},
    };
    for (const auto& c : cases) {
        json d = validDoc();
        replaceCountKey(d, c.field, c.existing_key, c.reserved_key);
        expectRejected(d, std::string("reserved placeholder '") + c.reserved_key +
                             "' belongs to field '" + c.owner + "'");
    }
}

TEST(FrequencyTableJson, Card1RejectsEveryReservedPlaceholder) {
    for (const char* reserved : {"-1", "-2", "-3", "-4", "-5"}) {
        json d = validDoc();
        replaceCountKey(d, "card1", "1111", reserved);
        expectRejected(d, "card1 has no reserved missing-value placeholder");
    }
}

TEST(FrequencyTableJson, RejectsStructuralProblems) {
    expectRejected(json::array(), "not an object");
    {
        json d = validDoc();
        d["surprise"] = 1;
        expectRejected(d, "unknown key 'surprise'");
    }
    for (const char* k : {"artifact_schema_version", "feature_contract_version", "frequency_table_version",
                          "n_train_rows", "alpha", "fields"}) {
        json d = validDoc();
        d.erase(k);
        expectRejected(d, std::string("missing key '") + k + "'");
    }
    {
        json d = validDoc();
        d["fields"].erase("addr2");
        expectRejected(d, "missing key 'addr2'");
    }
    {
        json d = validDoc();
        d["fields"]["card4"] = d["fields"]["card1"];
        expectRejected(d, "unknown key 'card4'");
    }
    {
        json d = validDoc();
        d["fields"]["card1"]["extra"] = 1;
        expectRejected(d, "unknown key 'extra'");
    }
    EXPECT_THROW(rd::parseFrequencyTableJson("{broken", kContract), std::runtime_error);
    expectRejected(validDoc().dump() + " trailing", "not valid JSON");
}

TEST(FrequencyTableJson, RejectsBadScalarValues) {
    {
        json d = validDoc();
        d["n_train_rows"] = 0;
        expectRejected(d, "n_train_rows");
    }
    {
        json d = validDoc();
        d["n_train_rows"] = 1000.0;  // a float literal is not an integer count
        expectRejected(d, "expected an integer");
    }
    for (double bad : {0.0, -1.0}) {
        json d = validDoc();
        d["alpha"] = bad;
        expectRejected(d, "alpha");
    }
    {
        json d = validDoc();
        d["alpha"] = "1";
        expectRejected(d, "alpha");
    }
    // An overflowing literal must not slip through as +inf (or anything else).
    {
        std::string text = validDoc().dump();
        const auto pos = text.find("\"alpha\":1.0");
        ASSERT_NE(pos, std::string::npos);
        text.replace(pos, std::string("\"alpha\":1.0").size(), "\"alpha\":1e999");
        EXPECT_THROW(rd::parseFrequencyTableJson(text, kContract), std::runtime_error);
    }
    {
        json d = validDoc();
        d["fields"]["card1"]["k"] = 0;
        expectRejected(d, "fields.card1.k");
    }
    for (const char* key : {"abc", "01", "1.5", "", "+3", "-0", "99999999999", " 1", "1 ", "0x10"}) {
        json d = validDoc();
        d["fields"]["card2"]["counts"] = json{{key, kN}};
        d["fields"]["card2"]["k"] = 1;
        expectRejected(d, "canonical decimal int32");
    }
    {
        json d = validDoc();
        d["fields"]["card2"]["counts"]["452"] = 1.5;
        expectRejected(d, "expected an integer");
    }
}

// --- gap 1: duplicate object keys ------------------------------------------------------------
TEST(FrequencyTableJson, RejectsDuplicateObjectKeysAtEveryLevel) {
    const std::string base = validDoc().dump();
    ASSERT_EQ(base.back(), '}');
    // top level: a second "alpha" (nlohmann alone would silently keep the last)
    expectRejected(base.substr(0, base.size() - 1) + ",\"alpha\":2.0}", "duplicate object key 'alpha'");
    // fields level: a second "card1" block
    {
        std::string t = base;
        const std::string needle = "\"fields\":{";
        const auto pos = t.find(needle);
        ASSERT_NE(pos, std::string::npos);
        t.insert(pos + needle.size(), "\"card1\":{\"k\":1,\"counts\":{\"7\":1000}},");
        expectRejected(t, "duplicate object key 'card1'");
    }
    // counts level: the same level listed twice
    {
        const std::string text =
            R"({"artifact_schema_version":"1.0.0","feature_contract_version":"1.8","frequency_table_version":"v",)"
            R"("n_train_rows":10,"alpha":1.0,"fields":{)"
            R"("card1":{"k":2,"counts":{"5":4,"5":6}},)"
            R"("card2":{"k":1,"counts":{"1":10}},"card3":{"k":1,"counts":{"1":10}},"card5":{"k":1,"counts":{"1":10}},)"
            R"("addr1":{"k":1,"counts":{"1":10}},"addr2":{"k":1,"counts":{"1":10}}}})";
        expectRejected(text, "duplicate object key '5'");
        // control: the same document without the duplicate parses
        std::string fixed = text;
        fixed.replace(fixed.find("\"5\":4,\"5\":6"), std::string("\"5\":4,\"5\":6").size(), "\"5\":4,\"6\":6");
        EXPECT_NO_THROW(rd::parseFrequencyTableJson(fixed, kContract));
    }
    // the same key in DIFFERENT objects ("k"/"counts" in every field) is fine: covered by the valid doc.
    EXPECT_NO_THROW(parse(validDoc()));
}

// --- gap 2: strict artifact_schema_version -----------------------------------------------------
TEST(FrequencyTableJson, ArtifactSchemaVersionIsStrictSemverWithMajorAndMinorPolicy) {
    for (const char* ok : {"1.0.0", "1.0.7", "1.0.123456789"}) {
        json d = validDoc();
        d["artifact_schema_version"] = ok;
        EXPECT_NO_THROW(parse(d)) << ok;
    }
    // not strict MAJOR.MINOR.PATCH (the old "starts with 1." check accepted several of these)
    for (const char* bad : {"", "1", "1.", "1.0", "1.0.", "1.0.0.0", "1.x.0", "1.0.x", "v1.0.0", " 1.0.0", "1.0.0 ",
                            "1.0.0-rc1", "1.0.0+build", "01.0.0", "1.00.0", "1.0.00", "1..0", "1.0.1234567890",
                            "1.0.-1", "1.garbage"}) {
        json d = validDoc();
        d["artifact_schema_version"] = bad;
        expectRejected(d, "artifact_schema_version");
    }
    {
        json d = validDoc();
        d["artifact_schema_version"] = 1;
        expectRejected(d, "expected a string");
    }
    for (const char* major : {"0.9.0", "2.0.0", "10.0.0"}) {
        json d = validDoc();
        d["artifact_schema_version"] = major;
        expectRejected(d, "unsupported major version");
    }
    {
        json d = validDoc();
        d["artifact_schema_version"] = "1.1.0";  // newer MINOR = additive field this loader does not know
        expectRejected(d, "newer than this loader supports");
    }
}

// --- gap 3: k / counts / n_train_rows consistency -----------------------------------------------
TEST(FrequencyTableJson, KMustEqualNumberOfListedLevels) {
    for (int wrong_k : {1, 3, 100}) {
        json d = validDoc();
        d["fields"]["card1"]["k"] = wrong_k;
        expectRejected(d, "k == counts.size()");
    }
}

TEST(FrequencyTableJson, EveryListedCountMustBeAtLeastOne) {
    json d = validDoc();
    d["fields"]["card1"]["counts"]["2222"] = 0;
    d["fields"]["card1"]["counts"]["1111"] = kN;  // keep the sum right so only the zero is wrong
    expectRejected(d, "count must be >= 1");
    json neg = validDoc();
    neg["fields"]["card2"]["counts"]["452"] = -1;
    expectRejected(neg, "count must be >= 1");
}

TEST(FrequencyTableJson, CountsMustSumToNTrainRowsForEveryField) {
    for (const char* field : {"card1", "card2", "card3", "card5", "addr1", "addr2"}) {
        json less = validDoc();
        auto& c = less["fields"][field]["counts"];
        c[c.begin().key()] = c.begin().value().get<std::int64_t>() - 1;  // one row short
        expectRejected(less, "n_train_rows is");
        json more = validDoc();
        auto& c2 = more["fields"][field]["counts"];
        c2[c2.begin().key()] = c2.begin().value().get<std::int64_t>() + 1;  // one row too many
        expectRejected(more, "sum to more than n_train_rows");
    }
    // a pruned table (a rare level dropped, k reduced to match) is exactly what the sum check catches
    json pruned = validDoc();
    pruned["fields"]["card1"]["counts"].erase("2222");
    pruned["fields"]["card1"]["k"] = 1;
    expectRejected(pruned, "n_train_rows is");
}

TEST(FrequencyTableJson, HugeCountsCannotOverflowTheSumCheck) {
    json d = validDoc();
    d["fields"]["card1"]["counts"]["1111"] = std::int64_t{9223372036854775807};
    expectRejected(d, "sum to more than n_train_rows");
    json u = validDoc();
    u["fields"]["card1"]["counts"]["1111"] = std::uint64_t{18446744073709551615ull};
    expectRejected(u, "does not fit in int64");
    // A running sum that is already > 0 when the huge count arrives: a naive `sum + c > n` would
    // overflow int64 here (undefined behaviour) instead of being reported as an excess.
    json o = validDoc();
    o["fields"]["card1"] = fieldOf({{"1111", 5}, {"2222", std::int64_t{9223372036854775807}}});
    expectRejected(o, "sum to more than n_train_rows");
}

TEST(FrequencyTableJson, NTrainRowsIsBoundedByExactDoubleRange) {
    // 2^53 is accepted when the counts really sum to it; 2^53 + 1 is not representable and is refused.
    auto docWithN = [](std::int64_t n) {
        json d = validDoc();
        d["n_train_rows"] = n;
        for (const char* f : {"card1", "card2", "card3", "card5", "addr1", "addr2"}) {
            d["fields"][f] = fieldOf({{"1", n - 1}, {"2", 1}});
        }
        return d;
    };
    EXPECT_NO_THROW(parse(docWithN(rd::kMaxExactTrainRows)));
    expectRejected(docWithN(rd::kMaxExactTrainRows + 1), "n_train_rows");
}

TEST(FrequencyTableJson, DenominatorMustBeFinite) {
    json d = validDoc();
    d["alpha"] = 1e308;  // n + alpha*k overflows to +inf for k >= 2
    expectRejected(d, "not finite");
}

// --- frequency_table_version / contract binding --------------------------------------------------
TEST(FrequencyTableJson, FrequencyTableVersionMustBeAnIdentifier) {
    for (const char* ok : {"freq-table-1", "FT_2026.10.24-a", "a", "0"}) {
        json d = validDoc();
        d["frequency_table_version"] = ok;
        EXPECT_EQ(parse(d).frequencyTableVersion(), ok);
    }
    {
        json d = validDoc();
        d["frequency_table_version"] = std::string(64, 'x');
        EXPECT_NO_THROW(parse(d));
    }
    std::vector<std::string> bad = {"", " a", "a b", "-a", ".a", "a/b", "a\\b", "a\n", "naïve", "a\"b", std::string(65, 'x')};
    for (const std::string& b : bad) {
        json d = validDoc();
        d["frequency_table_version"] = b;
        expectRejected(d, "frequency_table_version");
    }
    json n = validDoc();
    n["frequency_table_version"] = 7;
    expectRejected(n, "expected a string");
}

TEST(FrequencyTableJson, TableMustMatchTheContractRevisionTheCodeImplements) {
    json d = validDoc();
    d["feature_contract_version"] = "1.6";
    expectRejected(d, "fit for contract revision '1.6'");
    // and it is the CALLER's revision that counts
    EXPECT_NO_THROW(rd::parseFrequencyTableJson(d.dump(), "1.6"));
    json n = validDoc();
    n["feature_contract_version"] = 1.7;
    expectRejected(n, "expected a string");
}

// --- SHA-256 + file loading ---------------------------------------------------------------------
TEST(Sha256, MatchesFipsAndHashlibReferenceDigests) {
    EXPECT_EQ(rd::sha256Hex(""), "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
    EXPECT_EQ(rd::sha256Hex("abc"), "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
    EXPECT_EQ(rd::sha256Hex("abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"),
              "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1");
    EXPECT_EQ(rd::sha256Hex("abcdefghbcdefghicdefghijdefghijkefghijklfghijklmghijklmnhijklmnoijklmnopjklmnopqklmnopqrlm"
                            "nopqrsmnopqrstnopqrstu"),
              "cf5b16a778af8380036ce59e7b0492370b249b11e8f07a51afac45037afee9d1");
    EXPECT_EQ(rd::sha256Hex(std::string(1000000, 'a')),
              "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0");
}

TEST(Sha256, PaddingBoundaryLengths) {
    // Lengths around the 55/56 (one vs two final blocks) and 64-byte block boundaries.
    // Reference digests from Python hashlib over bytes((i*7+3) % 256).
    const std::vector<std::pair<std::size_t, const char*>> cases = {
        {55, "e7313d333c272e639f790978283f9eb392e843d0f29b7016828bb1daa4aac70b"},
        {56, "4324d65f3c103567f5589c710bc08f8523f929a9272e3af36fc968e52abc6c27"},
        {57, "35df609437dcfea3279283ab79fd554e2bf78f8f7ae2de532d8ee300b09e8f73"},
        {63, "81c80242132f230c3bd41b3e63bbcff16107339549214a99614ff26664625055"},
        {64, "39e3d7b6b5d075d37d053ad89b24b41bef4f3c29760c84447cab3f3be1882241"},
        {65, "aacca6ff74fdbb296d165a45cecfa04e5127bc008770fbbdd48006f2d2fae95e"},
        {119, "9ce7368e4daf32341631b492e80359dc9f594b48453cd0dd5bf0b19279cc177e"},
        {120, "7836b787757e95e58b3ca5aec90b1b004e8deba1e50e9675af9cabf1a13a04b5"},
        {121, "1189a98a00c71bc1848ea8bdc9700b442bee0be7c3f45172303f1ab0b6f1617e"},
        {128, "d2742f1f4ac6bb7ca2b239ee18402ba8b3f9f8e652d2a72973c2b9ba11c08cf6"},
    };
    for (const auto& [len, expected] : cases) {
        std::string bytes(len, '\0');
        for (std::size_t i = 0; i < len; ++i) bytes[i] = static_cast<char>((i * 7 + 3) % 256);
        EXPECT_EQ(rd::sha256Hex(bytes), expected) << "length " << len;
    }
}

class TempFile {
public:
    explicit TempFile(const std::string& bytes) {
        static int counter = 0;
        path_ = std::filesystem::temp_directory_path() / ("fe_freq_table_test_" + std::to_string(++counter) + ".json");
        std::ofstream out(path_, std::ios::binary);
        out << bytes;
    }
    ~TempFile() {
        std::error_code ec;
        std::filesystem::remove(path_, ec);
    }
    std::string path() const { return path_.string(); }

private:
    std::filesystem::path path_;
};

TEST(FrequencyTableJson, LoadedFileCarriesTheDigestOfItsExactBytes) {
    const std::string bytes = validDoc().dump();
    const TempFile f(bytes);
    const rd::LoadedFrequencyTable loaded = rd::loadFrequencyTableJsonFile(f.path(), kContract);
    EXPECT_EQ(loaded.table.frequencyTableVersion(), "freq-table-1");
    EXPECT_EQ(loaded.sha256_hex, rd::sha256Hex(bytes));
    EXPECT_EQ(loaded.sha256_hex.size(), 64u);

    // Semantically identical JSON with one trailing newline is a DIFFERENT artifact byte-wise: the
    // digest identifies bytes, not meaning (hence "treat the file as binary" in the header).
    const TempFile g(bytes + "\n");
    const rd::LoadedFrequencyTable loaded2 = rd::loadFrequencyTableJsonFile(g.path(), kContract);
    EXPECT_NE(loaded.sha256_hex, loaded2.sha256_hex);
    EXPECT_EQ(loaded2.sha256_hex, rd::sha256Hex(bytes + "\n"));
}

TEST(FrequencyTableJson, MissingOrInvalidFileIsAnError) {
    EXPECT_THROW(rd::loadFrequencyTableJsonFile("/definitely/not/here.json", kContract), std::runtime_error);
    const TempFile empty("");
    EXPECT_THROW(rd::loadFrequencyTableJsonFile(empty.path(), kContract), std::runtime_error);
}

}  // namespace
