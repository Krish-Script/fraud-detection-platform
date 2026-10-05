#pragma once

#include <cstdint>
#include <string>
#include <unordered_map>

namespace feature_engine::reference_data {

// The six fields this project's frequency-encoding feature covers --
// feature_contract.md §C. card4 is explicitly carved out of this group
// per the project's decision record and is not included here.
enum class FrequencyField {
    kCard1,
    kCard2,
    kCard3,
    kCard5,
    kAddr1,
    kAddr2,
};

// In-memory store for the offline-computed per-field frequency tables
// used by features::FrequencyEncodingFeature. This class only holds
// already-computed values -- it does not load, parse, or deserialize
// anything itself (no file I/O, no JSON). That is out of scope here,
// consistent with this project's existing C++ feature-engine scope
// boundary (JSON parsing/serialization has been explicitly excluded from
// prior tasks in this codebase). Whatever offline job produces the
// tables is responsible for constructing one of these, fully populated.
class FrequencyTableProvider {
public:
    using CountTable = std::unordered_map<std::int32_t, std::int64_t>;

    struct FieldFrequencyTable {
        std::int32_t k = 0;  // distinct levels observed in TRAIN for this field
        CountTable counts;   // value -> count(v) observed in TRAIN
    };

    FrequencyTableProvider(std::string frequency_table_version, std::int64_t n_train_rows,
                            double alpha, FieldFrequencyTable card1, FieldFrequencyTable card2,
                            FieldFrequencyTable card3, FieldFrequencyTable card5,
                            FieldFrequencyTable addr1, FieldFrequencyTable addr2);

    const std::string& frequencyTableVersion() const noexcept { return frequency_table_version_; }
    std::int64_t n() const noexcept { return n_; }
    double alpha() const noexcept { return alpha_; }

    // Distinct levels (K) observed in TRAIN for `field`.
    std::int32_t k(FrequencyField field) const;

    // Count of TRAIN rows observing `value` for `field`. Returns 0 if
    // `value` is genuinely unseen in that field's table -- including the
    // case where `value` is itself a locked null-placeholder that
    // happened to have zero occurrences in TRAIN.
    std::int64_t count(FrequencyField field, std::int32_t value) const;

private:
    const FieldFrequencyTable& tableFor(FrequencyField field) const;

    std::string frequency_table_version_;
    std::int64_t n_;
    double alpha_;

    FieldFrequencyTable card1_;
    FieldFrequencyTable card2_;
    FieldFrequencyTable card3_;
    FieldFrequencyTable card5_;
    FieldFrequencyTable addr1_;
    FieldFrequencyTable addr2_;
};

}  // namespace feature_engine::reference_data