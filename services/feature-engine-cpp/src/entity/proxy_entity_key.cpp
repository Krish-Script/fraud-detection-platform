#include "feature_engine/entity/proxy_entity_key.hpp"

namespace feature_engine::entity {

bool ProxyEntityKey::operator==(const ProxyEntityKey& other) const noexcept {
    return card1 == other.card1 && card2 == other.card2 && card3 == other.card3 &&
           card5 == other.card5 && addr1 == other.addr1;
}

std::size_t ProxyEntityKeyHash::operator()(const ProxyEntityKey& key) const noexcept {
    std::size_t h = std::hash<std::int32_t>{}(key.card1);
    auto mix = [&h](std::int32_t v) {
        h ^= std::hash<std::int32_t>{}(v) + 0x9e3779b9u + (h << 6) + (h >> 2);
    };
    mix(key.card2);
    mix(key.card3);
    mix(key.card5);
    mix(key.addr1);
    return h;
}

ProxyEntityKeyResult buildProxyEntityKey(std::int32_t card1,
                                          std::optional<std::int32_t> card2,
                                          std::optional<std::int32_t> card3,
                                          std::optional<std::int32_t> card5,
                                          std::optional<std::int32_t> addr1) {
    ProxyEntityKeyResult result;
    result.key = ProxyEntityKey{
        card1,
        card2.value_or(kCard2NullPlaceholder),
        card3.value_or(kCard3NullPlaceholder),
        card5.value_or(kCard5NullPlaceholder),
        addr1.value_or(kAddr1NullPlaceholder),
    };
    result.has_missing_component =
        !card2.has_value() || !card3.has_value() || !card5.has_value() || !addr1.has_value();
    return result;
}

}  // namespace feature_engine::entity