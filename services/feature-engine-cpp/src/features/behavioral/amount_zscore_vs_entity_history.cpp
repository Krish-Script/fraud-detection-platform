#include "feature_engine/features/behavioral/amount_zscore_vs_entity_history.hpp"

#include <cassert>
#include <cmath>

namespace feature_engine::features::behavioral {

AmountZscoreResult computeAmountZscoreFromPriors(const std::vector<double>& prior_amounts,
                                                 double current_amount) {
    assert(std::isfinite(current_amount) && "current_amount must be finite");
    assert(prior_amounts.size() <= kAmountZscoreKHist && "caller must pass the capped prior set");

    const std::size_t n = prior_amounts.size();
    if (n < 2) {
        return AmountZscoreResult{};  // fewer than 2 eligible priors -> fallback
    }

    double min_v = prior_amounts[0];
    double max_v = prior_amounts[0];
    for (const double x : prior_amounts) {
        assert(std::isfinite(x) && "prior amounts must be finite");
        if (x < min_v) min_v = x;
        if (x > max_v) max_v = x;
    }
    if (min_v == max_v) {
        return AmountZscoreResult{};  // zero variance (exact test, no epsilon) -> fallback
    }

    // Sequential, oldest -> newest, two passes. Must stay in lockstep with the Python reference.
    const double count = static_cast<double>(n);
    double total = 0.0;
    for (const double x : prior_amounts) {
        total += x;
    }
    const double mean = total / count;

    double squared_dev = 0.0;
    for (const double x : prior_amounts) {
        const double d = x - mean;
        squared_dev += d * d;
    }
    const double pop_std = std::sqrt(squared_dev / count);  // ddof = 0

    if (!(pop_std > 0.0)) {
        return AmountZscoreResult{};  // underflow-only guard; avoids division by zero
    }

    AmountZscoreResult result;
    result.zscore = (current_amount - mean) / pop_std;
    result.history_sufficient = true;
    return result;
}

AmountZscoreResult computeAmountZscoreVsEntityHistory(const entity::EntityAmountHistory& history,
                                                      const entity::ProxyEntityKey& key,
                                                      std::int64_t transaction_dt,
                                                      double current_amount) {
    assert(std::isfinite(current_amount) && "current_amount must be finite");

    std::size_t n = 0;
    double min_v = 0.0;
    double max_v = 0.0;

    history.forEachPriorAmount(key, transaction_dt, [&](double x) {
        assert(std::isfinite(x) && "prior amounts must be finite");
        if (n == 0) {
            min_v = x;
            max_v = x;
        } else {
            if (x < min_v) min_v = x;
            if (x > max_v) max_v = x;
        }
        ++n;
    });

    if (n < 2 || min_v == max_v) {
        return AmountZscoreResult{};
    }

    const double count = static_cast<double>(n);
    double total = 0.0;
    history.forEachPriorAmount(key, transaction_dt, [&](double x) {
        total += x;
    });
    const double mean = total / count;

    double squared_dev = 0.0;
    history.forEachPriorAmount(key, transaction_dt, [&](double x) {
        const double d = x - mean;
        squared_dev += d * d;
    });
    const double pop_std = std::sqrt(squared_dev / count);

    if (!(pop_std > 0.0)) {
        return AmountZscoreResult{};
    }

    AmountZscoreResult result;
    result.zscore = (current_amount - mean) / pop_std;
    result.history_sufficient = true;
    return result;
}

}  // namespace feature_engine::features::behavioral