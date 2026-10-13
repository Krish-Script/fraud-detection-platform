#pragma once

#include <cstdint>
#include <optional>
#include <string>

#include "feature_engine/entity/entity_amount_history.hpp"
#include "feature_engine/entity/entity_history_manager.hpp"
#include "feature_engine/entity/proxy_entity_key.hpp"
#include "feature_engine/features/behavioral/time_since_entity_last_txn.hpp"
#include "feature_engine/features/behavioral/txn_count_recent_window.hpp"
#include "feature_engine/features/frequency_encoding.hpp"
#include "feature_engine/reference_data/frequency_table_provider.hpp"
#include "feature_engine/vector/feature_vector.hpp"

namespace feature_engine::pipeline {

// Raw transaction payload accepted by FeaturePipeline::process(). Field names
// and types deliberately mirror the TxnInput struct that the parity test
// (tests/parity/test_python_cpp_parity.cpp) already feeds to its hand-composed
// Engine, so that test can later be switched to the pipeline without touching
// its fixtures. No label field exists here by design: labels are never
// available on the live path (methodology lock 1).
struct RawTransaction {
    std::string id;
    std::int64_t dt = 0;  // transaction_dt, seconds; V1 requires nondecreasing across calls
    double amount = 0.0;  // transaction_amt; must be finite
    std::int32_t card1 = 0;
    std::optional<std::int32_t> card2, card3, card5, addr1, addr2;
};

// Thin orchestration over the existing, parity-locked feature components.
// No feature logic lives here.
//
// process(T) is the only public operation and always runs, in this order:
//   0. validate T (throws; no state touched)
//   1. build the proxy entity key for T
//   2. compute EVERY feature from state as it was before T   (const phase)
//   3. assemble the FeatureVector                             (const phase)
//   4. record T into EntityHistoryManager and EntityAmountHistory
//   5. return the FeatureVector
//
// Steps 2-3 live in a private const member function. The history stores are
// plain (non-mutable) members, so the compiler rejects any attempt to write to
// them from that phase -- the same guarantee the parity test's Engine::compute
// relies on.
//
// Ownership: the FrequencyTableProvider is held BY REFERENCE, exactly as the
// parity-test Engine holds it. The caller must keep it alive for the pipeline's
// whole lifetime. Binding a temporary is a compile error (deleted overload).
//
// State: the pipeline owns the per-entity history and therefore cannot be
// copied or moved; a copy would silently fork history. Not thread-safe -- one
// pipeline instance must be driven from one thread (V1 single-partition,
// timestamp-ordered replay; see methodology lock 6).
class FeaturePipeline {
public:
    explicit FeaturePipeline(const reference_data::FrequencyTableProvider& table);
    explicit FeaturePipeline(const reference_data::FrequencyTableProvider&&) = delete;

    FeaturePipeline(const FeaturePipeline&) = delete;
    FeaturePipeline& operator=(const FeaturePipeline&) = delete;

    // Throws std::invalid_argument, BEFORE any state is read or written, if
    //  * txn.dt is smaller than the dt of the previously accepted transaction
    //    (the stores only assert() this in debug builds; in NDEBUG builds
    //    out-of-order input would silently produce wrong features), or
    //  * txn.amount is not finite (same assert()-only situation).
    // A rejected transaction leaves the pipeline exactly as it was.
    feature_engine::vector::FeatureVector process(const RawTransaction& txn);

private:
    feature_engine::vector::FeatureVector computeFeatures(
        const RawTransaction& txn, const entity::ProxyEntityKeyResult& key_result) const;

    const reference_data::FrequencyTableProvider& table_;

    entity::EntityHistoryManager history_;
    entity::EntityAmountHistory amounts_;

    features::behavioral::TxnCountRecentWindowFeature count_1h_;
    features::behavioral::TxnCountRecentWindowFeature count_24h_;
    features::behavioral::TimeSinceEntityLastTxnFeature time_since_;
    features::FrequencyEncodingFeature freq_card1_;
    features::FrequencyEncodingFeature freq_card2_;
    features::FrequencyEncodingFeature freq_card3_;
    features::FrequencyEncodingFeature freq_card5_;
    features::FrequencyEncodingFeature freq_addr1_;
    features::FrequencyEncodingFeature freq_addr2_;

    std::optional<std::int64_t> last_dt_;  // dt of the last ACCEPTED transaction
};

}  // namespace feature_engine::pipeline