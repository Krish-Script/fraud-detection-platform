# Numerical-Domain Audit — TRAIN and VALIDATION

**Status:** COMPLETED — empirical audit passed  
**Audit date:** 2026-11-09  
**Scope:** TRAIN and VALIDATION only  
**Dataset:** IEEE-CIS `train_transaction.csv`  
**Purpose:** Verify whether observed `TransactionAmt` values in TRAIN and VALIDATION fall within the proposed numerical domain used in the numerical-stability analysis.

---

## 1. Objective

This audit measures the numerical characteristics of `TransactionAmt` in the TRAIN and VALIDATION portions of the IEEE-CIS transaction dataset.

The proposed mathematical domain under investigation is:

\[
D_{\text{math}}:
\quad
0 < |x| \in [2^{-390}, 2^{500}]
\]

Exact zero is also accounted for separately and is not treated as a domain violation by the audit.

The audit is intended to establish empirical dataset evidence. It does not independently prove the mathematical theorem or establish that every possible serving input satisfies the proposed domain.

## 2. Dataset and Environment

**Dataset path:**

`D:\fraud-detection-platform\data\raw\ieee-cis\train_transaction.csv`

| Property | Observed value |
|---|---|
| File size | 683,351,067 bytes |
| File modification time (UTC) | 2026-09-11T13:06:06.165578+00:00 |
| Python version | 3.11.7 |
| Platform | Windows 10, build 26300 |
| Audit timestamp (UTC) | 2026-11-09T11:09:23.693698+00:00 |

The dataset was opened in binary, unbuffered read-only mode.

## 3. Scope and Split Definitions

The audit used the split boundaries and expected row counts documented in `feature_contract.md`, §A (LOCKED).

| Split | TransactionDT range | Expected rows |
|---|---:|---:|
| TRAIN | 86,400–7,306,520 | 295,270 |
| VALIDATION | 7,306,535–11,246,605 | 147,635 |
| FINAL HOLDOUT | 11,246,665–15,811,131 | **Not inspected** |

The audit processed exactly 442,905 data rows: TRAIN followed by VALIDATION.

FINAL HOLDOUT was excluded. No HOLDOUT rows, including labels, were intentionally inspected or parsed.

## 4. Audit Method

The audit script:

1. Opened the CSV in binary mode with `buffering=0`.
2. Read only until the expected header and TRAIN+VALIDATION row boundary was reached.
3. Used bounded reads, requesting no more bytes than the remaining newline count needed to reach that boundary.
4. Located the `TransactionID`, `TransactionDT`, and `TransactionAmt` columns from the header.
5. Checked timestamp ordering and split membership.
6. Extracted and evaluated amounts only for rows within TRAIN and VALIDATION.
7. Checked amount strings against the decimal-format regular expression:

   `-?[0-9]+(\.[0-9]+)?`

8. Parsed accepted values as Python floating-point numbers and checked finiteness.
9. Counted exact zero, negative zero, underflow-to-zero, negative nonzero, and positive nonzero values separately.
10. Checked nonzero absolute amounts against:

   \[
   [2^{-390}, 2^{500}]
   \]

11. Recorded minimum and maximum nonzero absolute amounts and their corresponding transaction IDs.
12. Checked fractional precision descriptively.

The script did not extract, decode, or interpret the `isFraud` field.

The script did not modify the dataset.

## 5. Results

### 5.1 Scan accounting

| Check | Result |
|---|---:|
| Expected data rows | 442,905 |
| Data rows processed | 442,905 |
| Expected newlines (header + data) | 442,906 |
| Newlines observed | 442,906 |
| Stop reason | `count` |
| Read calls | 19,523 |
| Bytes received | 512,611,761 |
| Malformed rows | 0 |
| Rows before TRAIN | 0 |
| Rows in TRAIN/VALIDATION gap | 0 |
| Rows beyond VALIDATION | 0 |
| Timestamp-order violations | 0 |

### 5.2 TRAIN

| Measurement | Result |
|---|---:|
| Rows observed | 295,270 |
| Expected rows | 295,270 |
| First TransactionDT | 86,400 |
| Last TransactionDT | 7,306,520 |
| Regex-rejected amounts | 0 |
| Non-finite amounts | 0 |
| Exact zero amounts | 0 |
| Negative zero amounts | 0 |
| Underflow-to-zero amounts | 0 |
| Negative nonzero amounts | 0 |
| Positive nonzero amounts | 295,270 |
| Below \(2^{-390}\) | 0 |
| Above \(2^{500}\) | 0 |
| Within proposed domain | 295,270 |
| Minimum nonzero absolute amount | 0.292 |
| TransactionID at minimum | 3016976 |
| Maximum absolute amount | 31,937.391 |
| TransactionID at maximum | 3261336 |
| Maximum fractional digits | 3 |
| Amounts with more than 3 fractional digits | 0 |

### 5.3 VALIDATION

| Measurement | Result |
|---|---:|
| Rows observed | 147,635 |
| Expected rows | 147,635 |
| First TransactionDT | 7,306,535 |
| Last TransactionDT | 11,246,605 |
| Regex-rejected amounts | 0 |
| Non-finite amounts | 0 |
| Exact zero amounts | 0 |
| Negative zero amounts | 0 |
| Underflow-to-zero amounts | 0 |
| Negative nonzero amounts | 0 |
| Positive nonzero amounts | 147,635 |
| Below \(2^{-390}\) | 0 |
| Above \(2^{500}\) | 0 |
| Within proposed domain | 147,635 |
| Minimum nonzero absolute amount | 0.251 |
| TransactionID at minimum | 3361299 |
| Maximum absolute amount | 6,450.97 |
| TransactionID at maximum | 3283021 |
| Maximum fractional digits | 3 |
| Amounts with more than 3 fractional digits | 0 |

### 5.4 Domain coverage summary

| Category | TRAIN | VALIDATION |
|---|---:|---:|
| Regex rejected | 0 | 0 |
| Non-finite | 0 | 0 |
| Underflow to zero | 0 | 0 |
| Below lower bound | 0 | 0 |
| Above upper bound | 0 | 0 |
| Exact zero | 0 | 0 |
| In-domain nonzero | 295,270 | 147,635 |

No amount-domain violations were observed in either audited split.

## 6. Verdict

**SCAN_VALID**

The audit satisfied all of the following:

- Expected TRAIN and VALIDATION row counts.
- Expected first and last `TransactionDT` boundaries.
- Chronological ordering, with zero timestamp decreases.
- Zero malformed, before-TRAIN, gap, or beyond-VALIDATION rows.
- At least one finite nonzero amount in each split.
- Exact processing of the expected 442,905 data rows.

**DOMAIN_COVERED**

Every audited TRAIN and VALIDATION amount was accepted by the audit's decimal-format check and was finite. Every nonzero amount fell within:

\[
[2^{-390}, 2^{500}]
\]

No exact-zero amounts were observed.

## 7. Interpretation and Limitations

This result establishes that the observed `TransactionAmt` values in the audited TRAIN and VALIDATION data satisfy the proposed numerical-domain checks.

It provides empirical support for considering the proposed domain in the numerical-stability analysis.

It does **not** establish:

- A mathematical proof of theorem T.
- Correctness of the numerical error-bound derivation.
- Cross-language equivalence between Java, Python, and C++ parsing for every possible input.
- That every future or external serving input will satisfy the proposed domain.
- That inputs outside the proposed domain are rejected or handled safely by the current implementation.
- Anything about FINAL HOLDOUT, which was deliberately excluded.

The audit's decimal-format check and Python floating-point parsing are the checks actually performed. Equivalence with Java parsing has not been established by this audit.

The dataset's physical row ordering was independently checked over the same 442,905-row prefix before this audit. That separate check also found zero timestamp decreases and matching split counts and boundaries.

## 8. Reproducibility Evidence

Preserve the following alongside this report or in the project's audit archive:

- Exact PowerShell/Python audit script used.
- Complete terminal output from the successful run.
- Dataset path, file size, and modification timestamp recorded above.
- The version or commit of `feature_contract.md` used for the split constants.

The audit script and terminal output should be retained verbatim so that the result can be reproduced and independently reviewed.

## 9. Decision Status

This report records empirical evidence only.

It does not amend `feature_contract.md`, approve Option B, or update DEC-4 in `rev1.9_decision_register.md`.

Formal adoption of a supported numerical domain remains subject to independent mathematical review and the outstanding numerical-validation work.

---

**Final audit result: TRAIN + VALIDATION numerical-domain scan passed. FINAL HOLDOUT not inspected.**