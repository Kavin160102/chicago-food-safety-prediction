# Automated Data Quality & Reconciliation Report

> **Generated UTC:** `2026-12-16T17:47:43.199197+00:00`  
> **Pipeline Stage:** Bronze → Silver & Quarantine (DuckDB + Parquet)

## 1. End-to-End Row Reconciliation

Every record ingested into Bronze is accounted for in either Silver, Quarantine, or Deduplication (`Bronze == Silver + Quarantine + Duplicates`):

| Dataset | Bronze Rows | Silver Passed | Quarantined | Duplicates Removed | Pass Rate (%) | Reconciliation |
| :--- | ---: | ---: | ---: | ---: | ---: | :---: |
| `food_inspections` | 319,877 | 319,695 | 182 | 0 | 99.94% | **PASS** |
| `business_licenses` | 1,214,299 | 1,208,466 | 5,833 | 0 | 99.52% | **PASS** |

## 2. Quarantine Breakdown by Validation Rule

*(Note: A single quarantined row may violate more than one rule, so rule failure counts can sum to slightly more than total quarantined rows.)*

### `food_inspections` Hard Quarantine Rules

| Rule Name | Failing Row Count |
| :--- | ---: |
| `valid_risk_tier` | 181 |
| `non_empty_inspection_type` | 1 |

### `business_licenses` Hard Quarantine Rules

| Rule Name | Failing Row Count |
| :--- | ---: |
| `term_expiration_on_or_after_start` | 2,967 |
| `non_null_term_start_date` | 2,719 |
| `non_null_term_expiration_date` | 170 |
| `term_expiration_in_valid_range` | 6 |
| `valid_license_number` | 1 |

## 3. Retained Soft Warnings (Domain-Valid Imperfections)

Records with non-fatal completeness gaps (e.g., license-exempt public schools with `License # = 0` or out-of-city license records without a Chicago community area) are retained in Silver with explicit boolean flags rather than discarded (see [ADR-0003](adr/0003-quarantine-vs-nullable-keys.md)):

### `food_inspections` Silver Completeness Flags

| Warning / Flag | Row Count | Share of Silver (%) |
| :--- | ---: | ---: |
| `exempt_or_zero_license` | 823 | 0.26% |
| `missing_coordinates` | 1,065 | 0.33% |
| `missing_facility_type` | 5,234 | 1.64% |
| `fail_without_violation_text` | 3,648 | 1.14% |

### `business_licenses` Silver Completeness Flags

| Warning / Flag | Row Count | Share of Silver (%) |
| :--- | ---: | ---: |
| `missing_community_area` | 99,088 | 8.20% |
| `missing_neighborhood` | 100,132 | 8.29% |
| `missing_business_activity` | 547,576 | 45.31% |
