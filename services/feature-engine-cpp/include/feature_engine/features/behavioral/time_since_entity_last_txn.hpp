#pragma once

#include <cstdint>

#include "feature_engine/entity/entity_history_manager.hpp"
#include "feature_engine/entity/proxy_entity_key.hpp"

namespace feature_engine::features::behavioral {

// entity_has_prior_txn and time_since_entity_last_txn_seconds --
// feature_contract.md §D.3. Both values come from the same underlying
// lookup (the single most recent strictly-prior same-entity transaction,
// with no window bound), so they are computed and returned together
// rather than as two feature classes duplicating that lookup.
//
// Holds no history itself; every call reads through to the shared
// entity::EntityHistoryManager supplied by the caller.
class TimeSinceEntityLastTxnFeature {
public:
    struct Result {
        bool entity_has_prior_txn = false;
        std::int64_t time_since_entity_last_txn_seconds = -1;
    };

    // Purely observational: does not mutate `history`. The caller is
    // responsible for calling history.recordTransaction(key,
    // transaction_dt) separately, and only after every feature for this
    // transaction (including this one) has been computed.
    Result compute(const entity::EntityHistoryManager& history, const entity::ProxyEntityKey& key,
                    std::int64_t transaction_dt) const;
};

}  // namespace feature_engine::features::behavioral