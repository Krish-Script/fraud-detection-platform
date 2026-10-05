#include "feature_engine/features/frequency_encoding.hpp"

#include "feature_engine/entity/proxy_entity_key.hpp"

namespace feature_engine::features {

namespace {

// Maps a FrequencyField to its locked null-placeholder, reusing the same
// named constants entity::buildProxyEntityKey uses (not a re-declared
// copy) so the two call sites cannot drift apart. Returns std::nullopt
// for card1 (required/non-null; no placeholder exists) and for addr2 (no
// placeholder is locked for it anywhere in the contract -- see the
// header comment). A std::nullopt return here means "treat as genuinely
// unseen," not "this field cannot be null."
std::optional<std::int32_t> nullPlaceholderFor(reference_data::FrequencyField field) {
    switch (field) {
        case reference_data::FrequencyField::kCard2:
            return entity::kCard2NullPlaceholder;
        case reference_data::FrequencyField::kCard3:
            return entity::kCard3NullPlaceholder;
        case reference_data::FrequencyField::kCard5:
            return entity::kCard5NullPlaceholder;
        case reference_data::FrequencyField::kAddr1:
            return entity::kAddr1NullPlaceholder;
        case reference_data::FrequencyField::kCard1:
        case reference_data::FrequencyField::kAddr2:
            return std::nullopt;
    }
    return std::nullopt;  // unreachable; defensive against future enum growth
}

}  // namespace

FrequencyEncodingFeature::FrequencyEncodingFeature(reference_data::FrequencyField field)
    : field_(field) {}

double FrequencyEncodingFeature::compute(const reference_data::FrequencyTableProvider& table,
                                          std::optional<std::int32_t> value) const {
    std::int64_t observed_count = 0;

    if (value.has_value()) {
        observed_count = table.count(field_, *value);
    } else {
        const std::optional<std::int32_t> placeholder = nullPlaceholderFor(field_);
        if (placeholder.has_value()) {
            observed_count = table.count(field_, *placeholder);
        }
        // No placeholder for this field (card1, addr2): observed_count
        // stays 0 -- deliberately routed into the same "unseen value"
        // path used below, not a special case.
    }

    const double n = static_cast<double>(table.n());
    const double alpha = table.alpha();
    const double k = static_cast<double>(table.k(field_));
    return (static_cast<double>(observed_count) + alpha) / (n + alpha * k);
}

}  // namespace feature_engine::features