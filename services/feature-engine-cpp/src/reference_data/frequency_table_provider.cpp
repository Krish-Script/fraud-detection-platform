#include "feature_engine/reference_data/frequency_table_provider.hpp"

#include <stdexcept>
#include <utility>

namespace feature_engine::reference_data {

FrequencyTableProvider::FrequencyTableProvider(std::string frequency_table_version,
                                                 std::int64_t n_train_rows, double alpha,
                                                 FieldFrequencyTable card1,
                                                 FieldFrequencyTable card2,
                                                 FieldFrequencyTable card3,
                                                 FieldFrequencyTable card5,
                                                 FieldFrequencyTable addr1,
                                                 FieldFrequencyTable addr2)
    : frequency_table_version_(std::move(frequency_table_version)),
      n_(n_train_rows),
      alpha_(alpha),
      card1_(std::move(card1)),
      card2_(std::move(card2)),
      card3_(std::move(card3)),
      card5_(std::move(card5)),
      addr1_(std::move(addr1)),
      addr2_(std::move(addr2)) {}

const FrequencyTableProvider::FieldFrequencyTable& FrequencyTableProvider::tableFor(
    FrequencyField field) const {
    switch (field) {
        case FrequencyField::kCard1:
            return card1_;
        case FrequencyField::kCard2:
            return card2_;
        case FrequencyField::kCard3:
            return card3_;
        case FrequencyField::kCard5:
            return card5_;
        case FrequencyField::kAddr1:
            return addr1_;
        case FrequencyField::kAddr2:
            return addr2_;
    }
    throw std::invalid_argument("FrequencyTableProvider: unknown FrequencyField");
}

std::int32_t FrequencyTableProvider::k(FrequencyField field) const { return tableFor(field).k; }

std::int64_t FrequencyTableProvider::count(FrequencyField field, std::int32_t value) const {
    const CountTable& counts = tableFor(field).counts;
    const auto it = counts.find(value);
    return it == counts.end() ? 0 : it->second;
}

}  // namespace feature_engine::reference_data