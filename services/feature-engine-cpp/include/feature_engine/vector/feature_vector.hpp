#pragma once

#include <cstdint>
#include <string>

namespace feature_engine::vector {

// Output DTO. Covers entity-key construction/null-handling, 1h/24h
// counts, entity_has_prior_txn, time_since_entity_last_txn_seconds, the
// six per-field frequency-encoding rates (feature_contract.md §C), and --
// as of this revision -- amount_zscore_vs_entity_history together with its
// sufficiency flag (feature_contract.md §D.1).
struct FeatureVector {
    std::string transaction_id;
    std::int64_t transaction_dt = 0;
    bool entity_key_has_missing_component = false;
    std::int64_t txn_count_1h = 0;
    std::int64_t txn_count_24h = 0;
    bool entity_has_prior_txn = false;
    std::int64_t time_since_entity_last_txn_seconds = -1;

    std::string frequency_table_version;
    double freq_card1 = 0.0;
    double freq_card2 = 0.0;
    double freq_card3 = 0.0;
    double freq_card5 = 0.0;
    double freq_addr1 = 0.0;
    double freq_addr2 = 0.0;

    // (current_amount - mean) / population_std over the same entity's most
    // recent K_HIST strictly-prior amounts (feature_contract.md §D.1;
    // population std, ddof = 0).
    //
    // Locked fallback: exactly 0.0 together with
    // entity_amount_history_sufficient == false when there are fewer than 2
    // eligible priors or the prior amounts have zero variance. Because 0.0
    // is also a legitimate z-score, consumers MUST read
    // entity_amount_history_sufficient to tell "no information" from "an
    // amount exactly at the entity's mean". Never NaN, never a sentinel
    // outside the legitimate range.
    double amount_zscore_vs_entity_history = 0.0;
    bool entity_amount_history_sufficient = false;
};

}  // namespace feature_engine::vector