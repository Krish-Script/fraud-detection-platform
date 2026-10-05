#pragma once

#include <cstdint>

#include "feature_engine/entity/entity_history_manager.hpp"
#include "feature_engine/entity/proxy_entity_key.hpp"

namespace feature_engine::features::behavioral {

// Stateful same-entity transaction count within a fixed trailing window,
// inclusive at the boundary. Used for both txn_count_1h (window_seconds =
// 3600) and txn_count_24h (window_seconds = 86400) -- feature_contract.md
// §D.2 -- by constructing two instances with different window_seconds
// rather than duplicating near-identical logic across two classes.
//
// Holds no history itself; every call reads through to the shared
// entity::EntityHistoryManager supplied by the caller, so this class
// cannot drift out of sync with any other feature reading the same
// entity's history.
class TxnCountRecentWindowFeature {
public:
    explicit TxnCountRecentWindowFeature(std::int64_t window_seconds);

    // Purely observational: does not mutate `history`. The caller is
    // responsible for calling history.recordTransaction(key,
    // transaction_dt) separately, and only after every feature for this
    // transaction (including this one) has been computed.
    std::int64_t compute(const entity::EntityHistoryManager& history,
                          const entity::ProxyEntityKey& key,
                          std::int64_t transaction_dt) const;

    std::int64_t windowSeconds() const noexcept { return window_seconds_; }

private:
    std::int64_t window_seconds_;
};

}  // namespace feature_engine::features::behavioral