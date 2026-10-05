#include "feature_engine/features/behavioral/txn_count_recent_window.hpp"

namespace feature_engine::features::behavioral {

TxnCountRecentWindowFeature::TxnCountRecentWindowFeature(std::int64_t window_seconds)
    : window_seconds_(window_seconds) {}

std::int64_t TxnCountRecentWindowFeature::compute(const entity::EntityHistoryManager& history,
                                                    const entity::ProxyEntityKey& key,
                                                    std::int64_t transaction_dt) const {
    return history.countWithinWindow(key, transaction_dt, window_seconds_);
}

}  // namespace feature_engine::features::behavioral