---
description: "Monetary precision ($0.00 law), DuckDB vs PySpark/Delta parity, bi-temporal immutability, small-cell suppression, and zero-PHI prefixes."
---

# Precision and Parity

## $0.00 Monetary Precision Law
- Represent all monetary values in Python with `decimal.Decimal` quantized to 2 decimal places (`Decimal("0.01")`) and reject `float` inputs at validation time.
- Persist monetary columns as Arrow/Parquet `decimal128(18, 2)` and Spark/Delta `DecimalType(18, 2)`.
- Always enable `spark.sql.ansi.enabled=true` on every Spark session to prevent silent overflow or precision loss.

## Cross-Engine Parity (DuckDB vs PySpark/Delta)
- Every migration parity check must assert:
  - `row_count_delta == 0`
  - `max_monetary_abs_delta == Decimal("0.00")`
  - `total_billed_delta == Decimal("0.00")`, `total_paid_delta == Decimal("0.00")`, `total_co45_delta == Decimal("0.00")`
  - `deterministic_content_sha256_match is True`
  - `schema_precision_verified is True`

## Bi-Temporal Non-Retroactivity
- Enforce `posting_date >= service_date` and, when `valid_to` is present, `valid_to >= valid_from`.
- Late-arriving adjustments must post in subsequent close months without mutating already-closed prior month snapshots.

## Small-Cell Suppression & Zero-PHI Identifiers
- Default `min_cell_size=10`. When a cohort cell is suppressed (`suppressed=True`), `distinct_patient_count` must be `None`; when `suppressed=False`, `distinct_patient_count` must be populated.
- All synthetic identifiers must carry approved prefixes: `SYN-PAT-`, `SYN-ENC-`, `SYN-CLM-`, `SYN-PRV-`, `SYN-PAY-`, `SYN-CLN-`.
