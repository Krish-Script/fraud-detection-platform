#pragma once

#include <cstddef>
#include <cstdint>
#include <deque>
#include <unordered_map>
#include <vector>

#include "feature_engine/entity/proxy_entity_key.hpp"

namespace feature_engine::entity {

// Per-entity store of (transaction_dt, TransactionAmt) for the most recent
// strictly-prior transactions. Sibling of EntityHistoryManager, which is
// unchanged: that class retains timestamps only and prunes by AGE (24h),
// while amount_zscore_vs_entity_history needs the last K_HIST amounts
// regardless of age, i.e. count-bounded retention. Mixing the two policies
// in one struct would be wrong for both, hence a separate store.
//
// Caller contract (identical to EntityHistoryManager, enforced by convention
// and const-correctness, not by a runtime guard): for a given transaction,
// read via priorAmounts() FIRST, then call recordTransaction() exactly once
// after every feature for that transaction has been computed. The current
// transaction is therefore never visible to its own features. In the
// pipeline, this recordTransaction call belongs next to the existing
// EntityHistoryManager::recordTransaction call.
//
// Assumptions (explicit, not hidden):
//  * V1 transaction_dt is nondecreasing across the whole input sequence.
//    Out-of-order/late events are out of scope. Violations are caught by
//    assert() in debug builds only; in NDEBUG builds the behavior on
//    out-of-order input is undefined (silently wrong statistics).
//  * Amounts are finite (assert() in debug builds).
//  * Ties: transactions with equal transaction_dt are NOT strict priors of
//    each other. Retention therefore keeps K_HIST entries PLUS the current
//    trailing run of equal-dt entries, so a long run of ties cannot evict
//    entries that are still valid strict priors for the tied queries.
//  * Memory is O(min(n, K_HIST + tie_run)) per entity; entities are never
//    evicted. No memory or latency figures are claimed; measure before
//    quoting any.
class EntityAmountHistory {
public:
    // K_HIST from feature_contract.md. DRAFT working default (500); changing it
    // is a contract change, not a local tweak. Single source of truth for both
    // retention and the feature's cap.
    static constexpr std::size_t kHist = 500;

    // The same-entity amounts with prior_dt < transaction_dt (strict), capped to
    // the kHist most recently recorded of them, ordered OLDEST FIRST. Empty for
    // an unknown entity. Purely observational: never mutates state.
    std::vector<double> priorAmounts(const ProxyEntityKey& key,
                                     std::int64_t transaction_dt) const;

    // Records the current transaction. Exactly once per transaction, after all
    // reads for that transaction (see class-level contract).
    void recordTransaction(const ProxyEntityKey& key, std::int64_t transaction_dt,
                           double amount);

    // Visits the most recent kHist strict priors in oldest-first order.
    // The callback receives each amount by value; no temporary vector is created.
    template <typename Visitor>
    void forEachPriorAmount(const ProxyEntityKey& key,
                            std::int64_t transaction_dt,
                            Visitor&& visitor) const {
        const auto it = history_.find(key);
        if (it == history_.end()) {
            return;
        }

        const std::deque<Entry>& entries = it->second.entries;
        std::size_t end = entries.size();

        while (end > 0 && entries[end - 1].dt >= transaction_dt) {
            --end;
        }

        const std::size_t n = end < kHist ? end : kHist;
        for (std::size_t i = end - n; i < end; ++i) {
            visitor(entries[i].amount);
        }
    }

private:
    struct Entry {
        std::int64_t dt;
        double amount;
    };
    struct EntityAmounts {
        // Ascending by dt (nondecreasing arrival order), oldest at the front.
        std::deque<Entry> entries;
        // Length of the run of entries at the back sharing entries.back().dt.
        std::size_t trailing_tie_count = 0;
    };

    std::unordered_map<ProxyEntityKey, EntityAmounts, ProxyEntityKeyHash> history_;
};

}  // namespace feature_engine::entity