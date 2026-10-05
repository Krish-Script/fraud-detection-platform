#pragma once

#include <cstdint>
#include <deque>
#include <optional>
#include <unordered_map>

#include "feature_engine/entity/proxy_entity_key.hpp"

namespace feature_engine::entity {

// Single authoritative per-entity transaction-history store, shared by
// every behavioral feature that needs same-entity history
// (features/behavioral/*). Not present in the originally sketched
// directory layout; added here -- see the accompanying explanation for
// why it lives in entity/ alongside ProxyEntityKey rather than under
// features/behavioral/, and why it exists at all.
//
// Contract for callers (enforced by convention/const-correctness, not by
// a runtime guard): for a given transaction, call the read methods
// (countWithinWindow, mostRecentPrior) as many times as needed FIRST,
// then call recordTransaction(key, transaction_dt) exactly once, after
// every feature for that transaction has been computed. The current
// transaction must never be visible to its own features -- the read
// methods are const and never mutate state, so this ordering is what
// actually guarantees that, not anything internal to this class.
//
// V1 assumes transaction_dt is nondecreasing across the whole input
// sequence (not just per entity). Out-of-order correction, watermarks,
// buffering, and late-event reconciliation are explicitly out of scope
// and not implemented here.
class EntityHistoryManager {
public:
    struct PriorTransactionInfo {
        bool has_prior = false;
        std::int64_t time_since_seconds = -1;
    };

    // Largest window, in seconds, that countWithinWindow can answer
    // correctly. Fixed at 24h because that is the largest window this
    // project currently needs (feature_contract.md §D.2); raising it
    // would require retaining more history, not just changing this
    // constant -- see countWithinWindow's assert.
    static constexpr std::int64_t kMaxRetainedWindowSeconds = 86400;

    // Count of same-entity, strictly-prior transactions (prior_dt 
    // transaction_dt) with (transaction_dt - prior_dt) <= window_seconds,
    // inclusive at the boundary. window_seconds must be > 0 and <=
    // kMaxRetainedWindowSeconds. Purely observational: never mutates
    // state.
    std::int64_t countWithinWindow(const ProxyEntityKey& key, std::int64_t transaction_dt,
                                    std::int64_t window_seconds) const;

    // The single most recent strictly-prior (prior_dt < transaction_dt)
    // same-entity transaction, with NO window bound -- unlike
    // countWithinWindow, this is never pruned away by age. Purely
    // observational: never mutates state.
    PriorTransactionInfo mostRecentPrior(const ProxyEntityKey& key,
                                          std::int64_t transaction_dt) const;

    // Records the current transaction into this entity's history. Must be
    // called exactly once per transaction, and only after every read for
    // that transaction has already happened (see class-level contract
    // above).
    void recordTransaction(const ProxyEntityKey& key, std::int64_t transaction_dt);

private:
    struct EntityHistory {
        // Same-entity transaction_dt values, sorted ascending (append-only
        // under the V1 nondecreasing-order assumption), pruned to the
        // trailing kMaxRetainedWindowSeconds relative to the most recently
        // *recorded* transaction_dt for this entity. Correctness of
        // countWithinWindow does not depend on this pruning being
        // perfectly in sync with the transaction_dt being queried --
        // pruning here is a memory-management optimization, not a
        // correctness requirement; see countWithinWindow's implementation
        // comment.
        std::deque<std::int64_t> recent_window;

        // Deliberately unpruned, O(1) per entity -- mostRecentPrior has no
        // window bound and must stay correct even once an entity's last
        // activity falls outside recent_window's retention. latest_dt is
        // the transaction_dt of the most recently recorded transaction for
        // this entity (may equal the transaction_dt currently being
        // queried, in the case of a tie). second_latest_distinct_dt is the
        // transaction_dt of the most recent transaction strictly before
        // latest_dt -- i.e. skipping over any run of transaction_dt ties
        // sitting at the top of this entity's history.
        std::optional<std::int64_t> latest_dt;
        std::optional<std::int64_t> second_latest_distinct_dt;
    };

    std::unordered_map<ProxyEntityKey, EntityHistory, ProxyEntityKeyHash> history_;
};

}  // namespace feature_engine::entity