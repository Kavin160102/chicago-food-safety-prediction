# ADR 0003: Separate Hard Quarantine Rules from Domain-Valid Nullable / Exempt Keys

## Status
Accepted (2026-12-16)

## Context
During data profiling, two distinct classes of anomalies emerged:
1. **Structural / impossible data corruption:** Business License records with inverted dates (`term_expiration_date < term_start_date`: 2,967 rows), NULL term start/end dates (2,889 rows), impossible expiration years (`0206-08-17` or `9999-01-01`: 6 rows), or Food Inspections with missing/unclassified `Risk` tier (`NULL` or `"All"`: 181 rows) or missing `Inspection Type` (1 row).
2. **Domain-valid missing attributes:** Food Inspections for public schools, shelters, churches, and special events legitimately carry `License # = 0` or `NULL` (823 rows in Silver) or have no business-license match (16,627 total rows). Similarly, 28.3% of inspections have NULL `Violations` text because clean passes have no violations, and ~3,648 `Fail` records lack narrative text.

## Options Considered
1. **Strict drop / quarantine on any NULL or unmatched foreign key:** Would quarantine ~16,627 legitimate food inspections (including public schools and shelters), biasing citywide safety KPIs and hiding food safety risks at non-commercial institutions.
2. **Silent imputation / coercion in Silver:** Hides corrupted dates and unknown risk tiers, violating Day 4's data quality transparency standards.
3. **Two-tier policy — Hard Quarantine vs. Soft Silver Flags (Chosen):** Route structurally invalid records to Quarantine with explicit `failed_rules` arrays; retain domain-valid inspections with missing optional fields in Silver using explicit boolean flags (`is_license_exempt_or_zero`, `has_coordinates`, `has_violations_text`) and a sentinel `license_sk = -1` row.

## Decision
* **Hard Quarantine (routed to `data/quarantine/`):** Corrupt/inverted dates, out-of-range dates, missing primary keys, invalid `Risk` tier, missing `Inspection Type`, invalid `Results`, out-of-bounds Chicago coordinates.
  * Result: **182** Food Inspection rows (0.06%) and **5,833** Business License rows (0.48%) quarantined with auditable reasons.
* **Soft Warnings (retained in Silver, documented in `data_quality_report.md`):** Exempt/zero licenses, missing coordinates, missing `Facility Type` (mapped to `'Unknown'`), and missing narrative violation text.

## Consequences
* **Positive:** Preserves **99.94%** of Food Inspections and **99.52%** of Business Licenses with **100% exact row reconciliation** (`Bronze == Silver + Quarantine + Duplicates`), avoids survivorship bias against schools/shelters, and keeps every anomaly auditable.
* **Negative / Trade-offs:** Downstream analysts must filter `community_area > 0` or `license_sk > 0` when performing strictly neighborhood-level or licensed-business-only analyses (handled automatically in `gold_kpi_community_area` and `gold_kpi_repeat_offenders`).
