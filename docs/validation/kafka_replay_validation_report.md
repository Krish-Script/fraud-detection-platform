# Kafka Replay Validation Report

**Status:** PASS
**Validation date:** 2026-10-29
**Scope:** Read-only validation of the existing Kafka replay output.

## Environment and artifacts

- Input topic: `transaction.events`
- Output topic: `feature.vector`
- Expected input/output records: `295270`
- Feature contract version: `1.8`
- Frequency-table version: `freq-c1.8-a1-dd3be4cac0ce`
- Frequency-table artifact: `experiments/frequency_table_artifacts/freq-c1.8-a1-dd3be4cac0ce.json`
- Frequency-table SHA-256: `809ad0ef58cfc314284d692867ef24f4237b93d948da7a5a43b22c6f917b28bd`

## Validation results

- Input records read: `295270`
- Output records read: `295270`
- Preserved-field comparisons passed: `1,181,080`
- Independent frequency calculations passed: `1,771,620 / 1,771,620`
- Feature contract and frequency-table versions matched the artifact.
- No Kafka records were published or modified by the validation script.

## Reproduction

From the repository root, with Docker and the existing `fraud-kafka` container available:

```powershell
python .\validate_kafka_replay.py
```

The script reads both topics from partition 0 starting at offset 0 and compares the existing records. It is intended to be read-only.

## Interpretation and limitations

This validation provides evidence that the existing replay has matching input/output record counts, preserved transaction fields, frequency features consistent with the frequency-table artifact, and matching contract/table version metadata.

It does **not**, by itself, establish production readiness or validate fraud-model quality, model inference, recovery after failures, multi-partition behavior, monitoring, or operational security.

The replay must not be run again against the same output topic for this validation, because doing so would append duplicate output records. Keep the existing Kafka topics unchanged.
