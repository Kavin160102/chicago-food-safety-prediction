# ADR 0002: Model `dim_business_license` as SCD Type 2 to Prevent Join Fan-Out

## Status
Accepted (2026-12-16)

## Context
Joining Food Inspections to Business Licenses on `License # = LICENSE NUMBER` is essential to enrich inspections with Chicago Community Area, Neighborhood, Ward, License Status (`AAI`, `AAC`, `REV`), and License Application Type (`ISSUE` vs. `RENEW`).

However, profiling (`src/pipeline/profile_sources.py`) revealed that `Business_Licenses` is not unique on `LICENSE NUMBER`:
* **351,360** distinct license numbers span **1,214,298** non-null rows (mean **3.46** renewal terms per license, max **26**; **210,264** licenses have multiple terms).
* A naive `INNER JOIN` on `License # = LICENSE NUMBER` inflates **303,275** matched inspections into **2,069,616** rows — a **6.82× fan-out multiplier** that silently corrupts every count and rate KPI.

## Options Considered
1. **Deduplicate Business Licenses to "latest row only" (SCD Type 1):** Prevents fan-out, but overwrites historical state—an inspection from 2014 would erroneously inherit a business's 2025 cancellation or license renewal status (temporal leakage).
2. **SCD Type 2 Temporal Dimension (`dim_business_license`) with Point-in-Time Join (Chosen):** Preserve every renewal version with non-overlapping `[scd_valid_from, scd_valid_to]` intervals and match each inspection to the exact license version active on `inspection_date`.

## Decision
Build `dim_business_license` as a **Kimball SCD Type 2** dimension:
1. Resolve same-day `(license_number, term_start_date)` collisions by taking the latest `date_issued` and highest `license_id`.
2. Assign continuous effective intervals (`scd_valid_from = term_start_date`, `scd_valid_to = COALESCE(next_term_start_date - 1 DAY, DATE '9999-12-31')`, plus `is_current`).
3. Add a sentinel row (`license_sk = -1`) for unmatched/exempt inspections so `fact_food_inspections` never contains NULL foreign keys.
4. Match each inspection with explicit priority:
   * Priority 1 (`EXACT_SCD2_TERM`): `inspection_date BETWEEN scd_valid_from AND scd_valid_to` (256,636 rows).
   * Priority 2 (`PRE_TERM_INITIAL`): Pre-opening inspections occurring before `version_number = 1`'s start date (46,432 rows).
   * Priority 3 (`UNMATCHED_EXEMPT`): Sentinel `license_sk = -1` (16,627 rows).

## Consequences
* **Positive:**
  * Guarantees **strictly 1:1 fact grain** (`fact_food_inspections` = **319,695 rows** == `silver_food_inspections`, **0.00% fan-out**, enforced by `pytest`).
  * Preserves point-in-time accuracy and unlocks actionable lifecycle findings (e.g., Pre-Opening inspections fail at **29.60%** vs. **20.86%** for mature licenses; Revoked licenses fail at **38.79%** vs. **21.98%** for Issued).
* **Negative / Trade-offs:**
  * Slightly more complex SQL and larger `dim_business_license` table (1.21M version rows vs. 351k collapsed rows), still processed in ~1 second by DuckDB.
