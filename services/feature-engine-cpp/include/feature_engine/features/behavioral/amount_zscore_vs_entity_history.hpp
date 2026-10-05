#pragma once

#include <cstddef>
#include <cstdint>
#include <vector>

#include "feature_engine/entity/entity_amount_history.hpp"
#include "feature_engine/entity/proxy_entity_key.hpp"

namespace feature_engine::features::behavioral {

// amount_zscore_vs_entity_history (feature_contract.md §D.1)
//
//   prior set = same-ProxyEntityKey amounts with prior_dt < transaction_dt (strict),
//               the K_HIST most recent of them. The current transaction is never in it.
//   mean      = sum / n                       (sequential, oldest first, two-pass)
//   pop_std   = sqrt(sum((x - mean)^2) / n)   (POPULATION std, ddof = 0; locked)
//   z         = (current_amount - mean) / pop_std
//
// Fallback (z = 0.0, history_sufficient = false): fewer than 2 priors, or zero variance.
// No epsilon / near-zero clamp. Mapping into the output DTO:
//   FeatureVector::amount_zscore_vs_entity_history  = result.zscore
//   FeatureVector::entity_amount_history_sufficient = result.history_sufficient
//
// Numerical assumptions (mirrored exactly by the Python reference,
// reference/amount_zscore_vs_entity_history_reference.py):
//  * Zero variance is detected by an EXACT min == max over the priors, not by comparing a
//    computed std with 0.0 (sum/n of identical doubles may differ from the value by an ulp,
//    giving a tiny nonzero std and an enormous spurious z). This is an exact test, not an epsilon.
//  * If min != max but the computed std is not strictly positive (floating-point underflow
//    only), the fallback applies too; this prevents division by zero.
//  * Plain sequential IEEE-754 double summation. Bit-exact agreement with the Python reference
//    is expected on x86-64 default flags; compilers that contract a*b+c into FMA (e.g. GCC on
//    AArch64) may differ in the last ulps, so parity is checked with a tolerance, not equality.
//  * current_amount and all prior amounts must be finite (assert in debug builds).
//
// Stateless: free functions only; all state lives in the EntityAmountHistory passed in.
// Read-before-record: call compute() for a transaction BEFORE
// EntityAmountHistory::recordTransaction() for that same transaction.

struct AmountZscoreResult {
    double zscore = 0.0;              // 0.0 whenever history_sufficient is false
    bool history_sufficient = false;  // false => fallback; 0.0 then means "no information"
};

// Re-export of the contract's K_HIST (single source of truth lives in the history store).
inline constexpr std::size_t kAmountZscoreKHist = entity::EntityAmountHistory::kHist;

// Pure statistic over an already-selected prior population (oldest first, at most
// kAmountZscoreKHist values). Exposed separately so the arithmetic is testable on its own.
AmountZscoreResult computeAmountZscoreFromPriors(const std::vector<double>& prior_amounts,
                                                 double current_amount);

// Full feature: selects the eligible priors for (key, transaction_dt) from `history`
// and computes the z-score of current_amount against them. Does not mutate `history`.
AmountZscoreResult computeAmountZscoreVsEntityHistory(const entity::EntityAmountHistory& history,
                                                      const entity::ProxyEntityKey& key,
                                                      std::int64_t transaction_dt,
                                                      double current_amount);

}  // namespace feature_engine::features::behavioral