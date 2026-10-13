#include "feature_engine/pipeline/feature_pipeline.hpp"

#include <cmath>
#include <stdexcept>
#include <string>

#include "feature_engine/features/behavioral/amount_zscore_vs_entity_history.hpp"

namespace feature_engine::pipeline {

namespace {

// Same constants, same derivation, as the parity-test Engine.
constexpr std::int64_t kWindow1hSeconds = 3600;
constexpr std::int64_t kWindow24hSeconds = entity::EntityHistoryManager::kMaxRetainedWindowSeconds;

}  // namespace

FeaturePipeline::FeaturePipeline(const reference_data::FrequencyTableProvider& table)
    : table_(table),
      count_1h_(kWindow1hSeconds),
      count_24h_(kWindow24hSeconds),
      freq_card1_(reference_data::FrequencyField::kCard1),
      freq_card2_(reference_data::FrequencyField::kCard2),
      freq_card3_(reference_data::FrequencyField::kCard3),
      freq_card5_(reference_data::FrequencyField::kCard5),
      freq_addr1_(reference_data::FrequencyField::kAddr1),
      freq_addr2_(reference_data::FrequencyField::kAddr2) {}

feature_engine::vector::FeatureVector FeaturePipeline::process(const RawTransaction& txn) {
    // 0. Validate. Nothing below this block runs, and no state is touched, if it throws.
    if (last_dt_.has_value() && txn.dt < *last_dt_) {
        throw std::invalid_argument(
            "FeaturePipeline: transaction_dt " + std::to_string(txn.dt) + " < previous " +
            std::to_string(*last_dt_) + " (V1 requires nondecreasing transaction_dt)");
    }
    if (!std::isfinite(txn.amount)) {
        throw std::invalid_argument("FeaturePipeline: transaction amount must be finite");
    }

    // 1. Entity key for T (pure function; used for both the read and the write phase).
    const entity::ProxyEntityKeyResult key_result =
        entity::buildProxyEntityKey(txn.card1, txn.card2, txn.card3, txn.card5, txn.addr1);

    // 2-3. Read phase: every feature from state strictly before T, then the vector.
    feature_engine::vector::FeatureVector result = computeFeatures(txn, key_result);

    // 4. Write phase: exactly once, only now that the vector is complete.
    history_.recordTransaction(key_result.key, txn.dt);
    amounts_.recordTransaction(key_result.key, txn.dt, txn.amount);
    last_dt_ = txn.dt;

    // 5.
    return result;
}

// const: history_ and amounts_ are not mutable, so nothing in here can record T.
feature_engine::vector::FeatureVector FeaturePipeline::computeFeatures(
    const RawTransaction& txn, const entity::ProxyEntityKeyResult& key_result) const {
    const entity::ProxyEntityKey& key = key_result.key;

    feature_engine::vector::FeatureVector v;
    v.transaction_id = txn.id;
    v.transaction_dt = txn.dt;
    v.entity_key_has_missing_component = key_result.has_missing_component;
    v.txn_count_1h = count_1h_.compute(history_, key, txn.dt);
    v.txn_count_24h = count_24h_.compute(history_, key, txn.dt);

    const features::behavioral::TimeSinceEntityLastTxnFeature::Result since =
        time_since_.compute(history_, key, txn.dt);
    v.entity_has_prior_txn = since.entity_has_prior_txn;
    v.time_since_entity_last_txn_seconds = since.time_since_entity_last_txn_seconds;

    v.frequency_table_version = table_.frequencyTableVersion();
    v.freq_card1 = freq_card1_.compute(table_, std::optional<std::int32_t>{txn.card1});
    v.freq_card2 = freq_card2_.compute(table_, txn.card2);
    v.freq_card3 = freq_card3_.compute(table_, txn.card3);
    v.freq_card5 = freq_card5_.compute(table_, txn.card5);
    v.freq_addr1 = freq_addr1_.compute(table_, txn.addr1);
    v.freq_addr2 = freq_addr2_.compute(table_, txn.addr2);

    const features::behavioral::AmountZscoreResult z =
        features::behavioral::computeAmountZscoreVsEntityHistory(amounts_, key, txn.dt,
                                                                 txn.amount);
    v.amount_zscore_vs_entity_history = z.zscore;
    v.entity_amount_history_sufficient = z.history_sufficient;
    return v;
}

}  // namespace feature_engine::pipeline