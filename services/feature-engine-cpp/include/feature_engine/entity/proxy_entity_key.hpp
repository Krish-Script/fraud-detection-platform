#pragma once

#include <cstdint>
#include <functional>
#include <optional>

namespace feature_engine::entity {

// Locked, Revision 1.7: fixed literal placeholder constants for the
// nullable entity-key components. See feature_contract.md §D,
// "Entity-key null-component handling -- LOCKED." These are approved
// project constants, established via Stage 2 domain profiling against the
// real TRAIN/VALIDATION population -- not implementation-chosen defaults.
inline constexpr std::int32_t kCard2NullPlaceholder = -1;
inline constexpr std::int32_t kCard3NullPlaceholder = -2;
inline constexpr std::int32_t kCard5NullPlaceholder = -3;
inline constexpr std::int32_t kAddr1NullPlaceholder = -4;

struct ProxyEntityKey {
    std::int32_t card1;
    std::int32_t card2;   // resolved: real value or kCard2NullPlaceholder
    std::int32_t card3;   // resolved: real value or kCard3NullPlaceholder
    std::int32_t card5;   // resolved: real value or kCard5NullPlaceholder
    std::int32_t addr1;   // resolved: real value or kAddr1NullPlaceholder

    bool operator==(const ProxyEntityKey& other) const noexcept;
};

struct ProxyEntityKeyHash {
    std::size_t operator()(const ProxyEntityKey& key) const noexcept;
};

struct ProxyEntityKeyResult {
    ProxyEntityKey key;
    bool has_missing_component = false;
};

// Constructs the composite pseudo-entity key (card1 + card2 + card3 +
// card5 + addr1), substituting the locked per-field placeholder for any
// null component. card1 is required/non-null per the inter-service data
// contract and is taken as a plain value, not std::optional. Also reports
// entity_key_has_missing_component: true if any of the four nullable
// components was null at construction time.
ProxyEntityKeyResult buildProxyEntityKey(std::int32_t card1,
                                          std::optional<std::int32_t> card2,
                                          std::optional<std::int32_t> card3,
                                          std::optional<std::int32_t> card5,
                                          std::optional<std::int32_t> addr1);

}  // namespace feature_engine::entity