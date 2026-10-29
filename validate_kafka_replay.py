#!/usr/bin/env python3
"""Read-only end-to-end validation of existing Kafka replay topics.

Reads transaction.events and feature.vector from offset 0; does not publish,
commit, delete, or modify any Kafka records.
"""
import json
import math
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
ARTIFACT = ROOT / "experiments" / "frequency_table_artifacts" / "freq-c1.8-a1-dd3be4cac0ce.json"
BROKER = "localhost:9092"
CONTAINER = "fraud-kafka"
EXPECTED = 295270
FIELDS = ("card1", "card2", "card3", "card5", "addr1", "addr2")
PLACEHOLDERS = {"card2": -1, "card3": -2, "card5": -3, "addr1": -4, "addr2": -5}
PRESERVED = ("transaction_id", "transaction_dt", "transaction_amt", "card4")
TOL = 1e-12


def fail(message):
    print(f"FAIL: {message}", file=sys.stderr)
    raise SystemExit(1)


def stream_topic(topic):
    cmd = [
        "docker", "exec", CONTAINER,
        "/opt/kafka/bin/kafka-console-consumer.sh",
        "--bootstrap-server", BROKER,
        "--topic", topic,
        "--partition", "0",
        "--offset", "0",
        "--max-messages", str(EXPECTED),
        "--timeout-ms", "60000",
    ]
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, encoding="utf-8")
    assert proc.stdout is not None
    try:
        for line_no, line in enumerate(proc.stdout, 1):
            line = line.strip()
            if not line:
                continue
            try:
                yield json.loads(line)
            except json.JSONDecodeError as exc:
                proc.kill()
                fail(f"{topic} line {line_no} is not JSON: {exc}")
    finally:
        proc.stdout.close()
        code = proc.wait()
        if code != 0:
            fail(f"Kafka consumer for {topic} exited with code {code}")


def frequency_value(artifact, field, raw_value):
    value = raw_value
    if value is None:
        if field not in PLACEHOLDERS:
            fail(f"unexpected null in required input field {field}")
        value = PLACEHOLDERS[field]
    table = artifact["fields"][field]
    count = table["counts"].get(str(value), 0)
    return (count + artifact["alpha"]) / (
        artifact["n_train_rows"] + artifact["alpha"] * table["k"]
    )


def main():
    if not ARTIFACT.exists():
        fail(f"artifact not found: {ARTIFACT}\nCopy this script into the repository root before running it.")
    with ARTIFACT.open(encoding="utf-8") as f:
        artifact = json.load(f)
    if artifact.get("feature_contract_version") != "1.8":
        fail("artifact feature_contract_version is not 1.8")
    if artifact.get("frequency_table_version") != "freq-c1.8-a1-dd3be4cac0ce":
        fail("unexpected frequency_table_version")

    print("Reading existing Kafka topics (read-only)...", flush=True)
    by_id = {}
    input_count = 0
    for i, event in enumerate(stream_topic("transaction.events")):
        input_count += 1
        tid = str(event.get("transaction_id", ""))
        if not tid or tid in by_id:
            fail(f"missing/duplicate input transaction_id at input index {i}")
        by_id[tid] = event
    print(f"Input records: {input_count}", flush=True)
    if input_count != EXPECTED:
        fail(f"expected {EXPECTED} input records")

    preserved_checks = 0
    frequency_checks = 0
    output_count = 0
    errors = []
    for i, output in enumerate(stream_topic("feature.vector")):
        output_count += 1
        tid = str(output.get("transaction_id", ""))
        event = by_id.get(tid)
        if event is None:
            errors.append(f"output index {i}: no matching input transaction_id={tid!r}")
            if len(errors) >= 10:
                break
            continue
        for key in PRESERVED:
            if output.get(key) != event.get(key):
                errors.append(f"{tid} {key}: input={event.get(key)!r}, output={output.get(key)!r}")
                if len(errors) >= 10:
                    break
            else:
                preserved_checks += 1
        if len(errors) >= 10:
            break
        if output.get("feature_contract_version") != "1.8":
            errors.append(f"{tid}: unexpected feature_contract_version")
        if output.get("frequency_table_version") != artifact["frequency_table_version"]:
            errors.append(f"{tid}: unexpected frequency_table_version")
        for field in FIELDS:
            expected = frequency_value(artifact, field, event.get(field))
            actual = output.get("freq_" + field)
            if not isinstance(actual, (int, float)) or not math.isfinite(actual) or not math.isclose(actual, expected, rel_tol=TOL, abs_tol=TOL):
                errors.append(f"{tid} freq_{field}: expected={expected:.17g}, actual={actual!r}")
                if len(errors) >= 10:
                    break
            else:
                frequency_checks += 1
        if len(errors) >= 10:
            break

    print(f"Output records: {output_count}")
    if output_count != EXPECTED:
        fail(f"expected {EXPECTED} output records")
    if errors:
        print("Validation errors (first 10):")
        for error in errors:
            print(" -", error)
        fail("replay validation did not pass")

    print(f"PASS: preserved-field comparisons = {preserved_checks}")
    print(f"PASS: independent frequency calculations = {frequency_checks}/{EXPECTED * len(FIELDS)}")
    print("PASS: contract/table versions match the artifact")
    print("No Kafka records were published or modified.")


if __name__ == "__main__":
    main()
