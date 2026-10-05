#include "feature_engine/features/behavioral/time_since_entity_last_txn.hpp"

namespace feature_engine::features::behavioral {

TimeSinceEntityLastTxnFeature::Result TimeSinceEntityLastTxnFeature::compute(
    const entity::EntityHistoryManager& history, const entity::ProxyEntityKey& key,
    std::int64_t transaction_dt) const {
    const entity::EntityHistoryManager::PriorTransactionInfo info =
        history.mostRecentPrior(key, transaction_dt);

    Result result;
    result.entity_has_prior_txn = info.has_prior;
    result.time_since_entity_last_txn_seconds = info.time_since_seconds;
    return result;
}

}  // namespace feature_engine::features::behavioral