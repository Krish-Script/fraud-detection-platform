#pragma once

#include <cstdint>
#include <optional>

#include "feature_engine/reference_data/frequency_table_provider.hpp"

namespace feature_engine::features {

// Laplace-smoothed frequency-encoding rate for one of the six reference
// fields (card1, card2, card3, card5, addr1, addr2) -- feature_contract.md
// §C: (count(v) + alpha) / (N + alpha * K). One instance per field, each
// constructed with the FrequencyField it serves, mirroring how
// features::behavioral::TxnCountRecentWindowFeature is parameterized by
// window_seconds rather than duplicated per window.
//
// Holds no state of its own; every call reads through to the shared
// reference_data::FrequencyTableProvider supplied by the caller.
class FrequencyEncodingFeature {
public:
    explicit FrequencyEncodingFeature(reference_data::FrequencyField field);

    // value: the raw field value for this transaction, or std::nullopt if
    // the field was null.
    //
    // For card2/card3/card5/addr1, a nullopt resolves to that field's
    // locked null-placeholder (feature_contract.md §D, Revision 1.7)
    // before lookup -- the same named constants entity::buildProxyEntityKey
    // uses, not a re-declared copy of them. A caller that already holds a
    // resolved entity::ProxyEntityKey may equivalently pass
    // std::optional<std::int32_t>{key.card2} etc. directly; the result is
    // identical either way, since a present value is looked up as-is.
    //
    // card1 is required/non-null per the inter-service data contract and
    // should never be passed as nullopt in practice; if it is, this
    // behaves the same as addr2 (see next line), since no placeholder is
    // locked for card1 either.
    //
    // addr2 has no locked null-placeholder anywhere in the contract. A
    // nullopt here does not attempt any placeholder lookup -- it falls
    // straight through to the "genuinely unseen" path (count treated as
    // 0), which is already the behavior this feature defines for any
    // unseen value. See frequency_encoding.cpp for the full note.
    double compute(const reference_data::FrequencyTableProvider& table,
                    std::optional<std::int32_t> value) const;

    reference_data::FrequencyField field() const noexcept { return field_; }

private:
    reference_data::FrequencyField field_;
};

}  // namespace feature_engine::features