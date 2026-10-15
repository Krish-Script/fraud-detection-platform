# Prior Amounts Benchmark Baseline

## Environment

- Project: Payment Fraud Detection — C++ Feature Engine
- Build configuration: Release
- Compiler: GCC 16.2.0 (MSYS2 UCRT64)
- Optimization: `-O3 -DNDEBUG`
- Benchmark: `BM_AmountHistory_PriorAmounts`
- History retention limit: `kHist = 500`
- Benchmark command: `--benchmark_min_time=2s --benchmark_repetitions=5 --benchmark_report_aggregates_only=true`
- Workload: One entity, distinct increasing timestamps, query after all transactions.

## Results

| Inserted history | Returned amounts | Median CPU time | Returned data size |
|---:|---:|---:|---:|
| 100 | 100 | 159 ns | 800 bytes |
| 500 | 500 | 543 ns | 4,000 bytes |
| 1,000 | 500 | 515 ns | 4,000 bytes |
| 5,000 | 500 | 515 ns | 4,000 bytes |

## Observations

- Latency increases when the returned history grows from 100 to 500 amounts.
- For inserted histories of 1,000 and 5,000, the function returns 500 amounts due to the retention limit.
- The 1,000- and 5,000-entry measurements were stable across repetitions.
- The 100-entry measurements had several noisy repetitions; the median is more representative than the mean.
- The initial 500-entry measurement of approximately 1,796 ns was an outlier and is not used as the baseline.

## Interpretation and limitations

These measurements are a component-level baseline, not end-to-end pipeline latency. The returned data size is calculated from the number of returned `double` values; it is not a direct measurement of total memory traffic or allocation overhead.

No production code was changed for this benchmark.

## Follow-up

- Compare future measurements using the same compiler, build flags, workload, and benchmark settings.
- Investigate end-to-end pipeline bottlenecks before making production optimizations.
- Re-run this benchmark after changes to `EntityAmountHistory` or `priorAmounts`.