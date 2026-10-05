#include "feature_engine/entity/entity_history_manager.hpp"

#include <algorithm>
#include <cassert>

namespace feature_engine::entity {

std::int64_t EntityHistoryManager::countWithinWindow(const ProxyEntityKey& key,
                                                       std::int64_t transaction_dt,
                                                       std::int64_t window_seconds) const {
    assert(window_seconds > 0 && window_seconds <= kMaxRetainedWindowSeconds);

    const auto it = history_.find(key);
    if (it == history_.end()) {
        return 0;
    }
    const std::deque<std::int64_t>& recent = it->second.recent_window;

    // recent is sorted ascending. upper = first entry >= transaction_dt,
    // which excludes both transaction_dt ties and anything not strictly
    // prior. lower = first entry >= (transaction_dt - window_seconds),
    // searched within [begin, upper) only. distance(lower, upper) is the
    // count of entries satisfying prior_dt < transaction_dt AND
    // (transaction_dt - prior_dt) <= window_seconds -- exactly the
    // required semantics, inclusive at the window boundary. This does not
    // depend on recent having already been pruned relative to
    // transaction_dt specifically -- correctness comes from these two
    // bounds, not from prior pruning (pruning in recordTransaction is a
    // memory optimization only).
    const auto upper = std::lower_bound(recent.begin(), recent.end(), transaction_dt);
    const std::int64_t threshold = transaction_dt - window_seconds;
    const auto lower = std::lower_bound(recent.begin(), upper, threshold);
    return static_cast<std::int64_t>(upper - lower);
}

EntityHistoryManager::PriorTransactionInfo EntityHistoryManager::mostRecentPrior(
    const ProxyEntityKey& key, std::int64_t transaction_dt) const {
    PriorTransactionInfo result;

    const auto it = history_.find(key);
    if (it == history_.end() || !it->second.latest_dt.has_value()) {
        return result;  // has_prior=false, time_since_seconds=-1
    }

    const EntityHistory& hist = it->second;
    if (*hist.latest_dt < transaction_dt) {
        result.has_prior = true;
        result.time_since_seconds = transaction_dt - *hist.latest_dt;
    } else if (*hist.latest_dt == transaction_dt && hist.second_latest_distinct_dt.has_value()) {
        // latest_dt ties transaction_dt -> not strictly prior; fall back
        // to the most recent entry strictly before the tie run.
        result.has_prior = true;
        result.time_since_seconds = transaction_dt - *hist.second_latest_distinct_dt;
    }
    // *hist.latest_dt > transaction_dt should not occur under the V1
    // nondecreasing-order assumption; recordTransaction asserts against it.

    return result;
}

void EntityHistoryManager::recordTransaction(const ProxyEntityKey& key,
                                              std::int64_t transaction_dt) {
    EntityHistory& hist = history_[key];

    // V1 ordering assumption this implementation relies on: transaction_dt
    // is nondecreasing across the input sequence. Violated input silently
    // breaks pruning and second-latest-distinct tracking; this assert
    // surfaces that in debug/test builds and is compiled out under
    // NDEBUG, consistent with the instruction not to implement
    // out-of-order handling here.
    assert(!hist.latest_dt.has_value() || transaction_dt >= *hist.latest_dt);

    if (hist.latest_dt.has_value() && *hist.latest_dt < transaction_dt) {
        hist.second_latest_distinct_dt = hist.latest_dt;
    }
    hist.latest_dt = transaction_dt;

    hist.recent_window.push_back(transaction_dt);
    while (!hist.recent_window.empty() &&
           (transaction_dt - hist.recent_window.front()) > kMaxRetainedWindowSeconds) {
        hist.recent_window.pop_front();
    }
}

}  // namespace feature_engine::entity