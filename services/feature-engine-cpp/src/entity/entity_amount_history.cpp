#include "feature_engine/entity/entity_amount_history.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>

namespace feature_engine::entity {

std::vector<double> EntityAmountHistory::priorAmounts(const ProxyEntityKey& key,
                                                      std::int64_t transaction_dt) const {
    const auto it = history_.find(key);
    if (it == history_.end()) {
        return {};
    }
    const std::deque<Entry>& entries = it->second.entries;

    // Entries are ascending by dt, so everything with dt >= transaction_dt
    // (a tie with the current transaction, or later) is a suffix. Skip it:
    // strict prior_dt < transaction_dt.
    std::size_t end = entries.size();
    while (end > 0 && entries[end - 1].dt >= transaction_dt) {
        --end;
    }

    const std::size_t n = std::min(end, kHist);
    std::vector<double> out;
    out.reserve(n);
    for (std::size_t i = end - n; i < end; ++i) {
        out.push_back(entries[i].amount);
    }
    return out;
}

void EntityAmountHistory::recordTransaction(const ProxyEntityKey& key,
                                            std::int64_t transaction_dt, double amount) {
    assert(std::isfinite(amount) && "amounts must be finite");

    EntityAmounts& h = history_[key];
    assert((h.entries.empty() || transaction_dt >= h.entries.back().dt) &&
           "V1 requires nondecreasing transaction_dt");

    if (!h.entries.empty() && h.entries.back().dt == transaction_dt) {
        ++h.trailing_tie_count;
    } else {
        h.trailing_tie_count = 1;
    }
    h.entries.push_back(Entry{transaction_dt, amount});

    // Retain kHist entries plus the trailing equal-dt run. Why this is exactly enough:
    //  * query at T > latest dt needs the last kHist entries            (<= kHist + run)
    //  * query at T == latest dt skips the run, then needs kHist more   (== kHist + run)
    // and the bound is preserved by the next record() whether it extends the run
    // (boundary index unchanged) or starts a new one (run resets to 1, need shrinks).
    while (h.entries.size() > kHist + h.trailing_tie_count) {
        h.entries.pop_front();
    }
}

}  // namespace feature_engine::entity