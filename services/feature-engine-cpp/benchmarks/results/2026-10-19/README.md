# Amount Z-Score Optimization Benchmark Results

## Purpose

These reports record benchmark measurements associated with the amount Z-score optimization. They cover both the feature pipeline and individual benchmark components.

## Raw JSON metadata redaction

Six JSON reports in this directory had two machine-specific metadata fields redacted:

- `context.host_name`
- `context.executable`

Their values were replaced with `[REDACTED]`. Benchmark measurements and other JSON data were preserved and verified against the original files. The original JSON files and their SHA-256 hashes were backed up privately outside the repository before editing.

This redaction applies only to the current files. It does not remove machine-specific strings that might exist in earlier Git history.

## Pipeline benchmark interpretation

The pipeline benchmark uses a synthetic workload with 10 entities and a 30-second processing step. Results were collected on one machine using Release builds and GCC 16.2.0. Runs were performed sequentially in separate baseline and optimized worktrees.

A subsequent benchmark was rebuilt and run from the current `main` checkout. The production implementation files in that checkout match the optimized implementation commit, but this run should be treated as an additional validation measurement, not a perfectly paired experiment.

### Experimental A/B Comparison (Median)

The sequential baseline and optimized worktree runs recorded a median pipeline CPU time reduction of **4.06%**, from **1,650.04 ns to 1,583.08 ns**. Median real-time decreased by **3.75%**.

These figures describe the experimental A/B comparison and are distinct from the later benchmark run rebuilt from the current `main` checkout. Because the runs were sequential rather than paired, the results indicate a measured improvement under the tested conditions, not a guaranteed production performance gain.

### Latest main-checkout run

The recorded steady-state benchmark reported:

| Metric | Result |
|---|---:|
| Mean wall time | 1,591 ns |
| Mean CPU time | 1,581 ns |
| Median wall time | 1,589 ns |
| Median CPU time | 1,569 ns |
| Mean throughput | 632.538k items/s |
| Throughput coefficient of variation | 1.07% |

The saved earlier baseline run reported mean CPU time of 1,624 ns and mean throughput of 615.889k items/s. Relative to those figures, the latest main-checkout run had approximately 2.6% lower mean CPU time and 2.7% higher mean throughput.

These differences are indicative, not a definitive causal estimate: the runs were sequential rather than paired, and environmental variation may affect the measurements. Throughput is reported by the same benchmark and is not an independent measurement.

## Component benchmark caveats

Component benchmarks are diagnostic and should not be interpreted as equivalent pipeline-level gains. The end-to-end Z-score benchmark showed an improvement in some runs, while the arithmetic-only benchmark was effectively unchanged. Prior-amount history results varied with history depth and exhibited substantial noise in some measurements.

Do not generalize an isolated component speedup to production traffic without representative workload testing and repeated, controlled measurements.

## Reproducibility limitations

- Results come from one machine and a synthetic workload.
- Baseline and optimized runs were sequential, not paired.
- Saved reports do not contain every provenance detail needed to independently reconstruct each historical executable.
- Executable hashes and build metadata should be recorded for future runs. Do not infer missing historical metadata.
- Older performance claims that cannot be traced to the saved reports should not be treated as validated results.

## Recommended follow-up

For stronger evidence, run multiple alternating baseline/optimized benchmark rounds under the same conditions, retain raw outputs, and record each source commit, compiler version, build configuration, executable SHA-256, and benchmark command.
