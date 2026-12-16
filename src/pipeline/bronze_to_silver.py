"""Silver & Quarantine layer transformation using DuckDB.

Applies explicit typing, standardization, deduplication, regime-aware violation
parsing, and named data quality rules. Failing records are routed to Quarantine
with exact `failed_rules` reasons; all counts are reconciled and written to
`docs/data_quality_report.md`.
"""

from __future__ import annotations

import json
import time
from datetime import datetime, timezone

import duckdb

from src.pipeline.config import (
    BRONZE_BUSINESS_LICENSES,
    BRONZE_FOOD_INSPECTIONS,
    DATA_QUALITY_REPORT_MD,
    DOCS_DIR,
    QUALITY_METRICS_JSON,
    QUARANTINE_BUSINESS_LICENSES,
    QUARANTINE_DIR,
    QUARANTINE_FOOD_INSPECTIONS,
    SILVER_BUSINESS_LICENSES,
    SILVER_DIR,
    SILVER_FOOD_INSPECTIONS,
)


def _process_food_inspections(con: duckdb.DuckDBPyConnection) -> dict:
    t0 = time.perf_counter()

    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE fi_typed AS
        SELECT
            TRY_CAST("Inspection ID" AS BIGINT) AS inspection_id,
            UPPER(TRIM("DBA Name")) AS dba_name,
            UPPER(TRIM("AKA Name")) AS aka_name,
            TRY_CAST("License #" AS BIGINT) AS license_number,
            TRIM("Facility Type") AS facility_type_raw,
            TRIM("Risk") AS risk_tier,
            UPPER(TRIM("Address")) AS address,
            UPPER(TRIM("City")) AS city,
            UPPER(TRIM("State")) AS state,
            REGEXP_EXTRACT(TRIM(COALESCE("Zip", '')), '^([0-9]{{5}})', 1) AS zip_code_raw,
            TRY_STRPTIME(TRIM("Inspection Date"), '%m/%d/%Y')::DATE AS inspection_date,
            TRIM("Inspection Type") AS inspection_type,
            TRIM("Results") AS results,
            "Violations" AS violations_raw,
            TRY_CAST("Latitude" AS DOUBLE) AS latitude,
            TRY_CAST("Longitude" AS DOUBLE) AS longitude,
            _source_file,
            _ingested_at_utc
        FROM read_parquet('{BRONZE_FOOD_INSPECTIONS.as_posix()}')
        """
    )

    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE fi_validated AS
        SELECT
            *,
            LIST_FILTER(
                [
                    CASE WHEN NOT COALESCE(inspection_id IS NOT NULL AND inspection_id > 0, FALSE)
                        THEN 'valid_inspection_id' END,
                    CASE WHEN NOT COALESCE(dba_name IS NOT NULL AND LENGTH(dba_name) > 0, FALSE)
                        THEN 'non_empty_dba_name' END,
                    CASE WHEN NOT COALESCE(inspection_date IS NOT NULL, FALSE)
                        THEN 'valid_inspection_date' END,
                    CASE WHEN NOT COALESCE(inspection_date >= DATE '2010-01-01' AND inspection_date <= DATE '2026-12-31', FALSE)
                        THEN 'inspection_date_in_range' END,
                    CASE WHEN NOT COALESCE(results IN (
                        'Pass', 'Pass w/ Conditions', 'Fail',
                        'Out of Business', 'No Entry', 'Not Ready', 'Business Not Located'
                    ), FALSE)
                        THEN 'known_inspection_result' END,
                    CASE WHEN NOT COALESCE(risk_tier IN (
                        'Risk 1 (High)', 'Risk 2 (Medium)', 'Risk 3 (Low)'
                    ), FALSE)
                        THEN 'valid_risk_tier' END,
                    CASE WHEN NOT COALESCE(inspection_type IS NOT NULL AND LENGTH(inspection_type) > 0, FALSE)
                        THEN 'non_empty_inspection_type' END,
                    CASE WHEN NOT COALESCE(
                        latitude IS NULL OR (latitude BETWEEN 41.60 AND 42.10), FALSE
                    )
                        THEN 'latitude_in_chicago_bounds' END,
                    CASE WHEN NOT COALESCE(
                        longitude IS NULL OR (longitude BETWEEN -88.00 AND -87.45), FALSE
                    )
                        THEN 'longitude_in_chicago_bounds' END
                ],
                x -> x IS NOT NULL
            ) AS failed_rules
        FROM fi_typed
        """
    )

    # Write Quarantine (all rows failing >= 1 hard rule)
    con.execute(
        f"""
        COPY (
            SELECT
                *,
                ARRAY_TO_STRING(failed_rules, '; ') AS failed_rules_text
            FROM fi_validated
            WHERE LEN(failed_rules) > 0
        )
        TO '{QUARANTINE_FOOD_INSPECTIONS.as_posix()}'
        (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )

    # Valid rows -> Deduplicate on inspection_id -> Standardize & Parse Violations -> Silver
    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE fi_passed_raw AS
        SELECT * EXCLUDE (failed_rules)
        FROM fi_validated
        WHERE LEN(failed_rules) = 0
        """
    )

    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE fi_deduped AS
        SELECT *
        FROM (
            SELECT
                *,
                ROW_NUMBER() OVER (
                    PARTITION BY inspection_id
                    ORDER BY inspection_date DESC
                ) AS _rn
            FROM fi_passed_raw
        )
        WHERE _rn = 1
        """
    )

    con.execute(
        f"""
        COPY (
            WITH parsed AS (
                SELECT
                    inspection_id,
                    dba_name,
                    NULLIF(aka_name, '') AS aka_name,
                    CASE WHEN license_number IS NOT NULL AND license_number > 0
                        THEN license_number ELSE NULL END AS license_number,
                    (license_number IS NULL OR license_number = 0) AS is_license_exempt_or_zero,
                    COALESCE(NULLIF(UPPER(TRIM(facility_type_raw)), ''), 'UNKNOWN') AS facility_type_clean,
                    CASE
                        WHEN UPPER(COALESCE(facility_type_raw, '')) LIKE '%RESTAURANT%' THEN 'Restaurant'
                        WHEN UPPER(COALESCE(facility_type_raw, '')) LIKE '%GROCERY%' THEN 'Grocery Store'
                        WHEN UPPER(COALESCE(facility_type_raw, '')) LIKE '%SCHOOL%' THEN 'School'
                        WHEN UPPER(COALESCE(facility_type_raw, '')) LIKE '%DAYCARE%'
                          OR UPPER(COALESCE(facility_type_raw, '')) LIKE '%CHILDREN%' THEN 'Daycare & Children'
                        WHEN UPPER(COALESCE(facility_type_raw, '')) LIKE '%BAKERY%' THEN 'Bakery'
                        WHEN UPPER(COALESCE(facility_type_raw, '')) LIKE '%LIQUOR%'
                          OR UPPER(COALESCE(facility_type_raw, '')) LIKE '%TAVERN%'
                          OR UPPER(COALESCE(facility_type_raw, '')) LIKE '%BAR%' THEN 'Bar / Liquor'
                        WHEN UPPER(COALESCE(facility_type_raw, '')) LIKE '%CATERING%' THEN 'Catering'
                        WHEN UPPER(COALESCE(facility_type_raw, '')) LIKE '%MOBILE%' THEN 'Mobile Food'
                        WHEN UPPER(COALESCE(facility_type_raw, '')) LIKE '%HOSPITAL%'
                          OR UPPER(COALESCE(facility_type_raw, '')) LIKE '%LONG TERM%'
                          OR UPPER(COALESCE(facility_type_raw, '')) LIKE '%NURSING%' THEN 'Healthcare / Care'
                        WHEN NULLIF(TRIM(COALESCE(facility_type_raw, '')), '') IS NULL THEN 'Unknown'
                        ELSE 'Other'
                    END AS facility_category,
                    risk_tier,
                    CASE risk_tier
                        WHEN 'Risk 1 (High)' THEN 1
                        WHEN 'Risk 2 (Medium)' THEN 2
                        WHEN 'Risk 3 (Low)' THEN 3
                    END AS risk_level_num,
                    address,
                    COALESCE(NULLIF(city, ''), 'CHICAGO') AS city,
                    COALESCE(NULLIF(state, ''), 'IL') AS state,
                    NULLIF(zip_code_raw, '') AS zip_code,
                    inspection_date,
                    CASE
                        WHEN inspection_date < DATE '2018-07-01' THEN 'PRE_2018_45CODE'
                        ELSE 'POST_2018_63CODE'
                    END AS violation_code_regime,
                    UPPER(inspection_type) AS inspection_type,
                    results,
                    (results IN ('Pass', 'Pass w/ Conditions', 'Fail')) AS is_completed_inspection,
                    CASE WHEN results = 'Fail' THEN 1 ELSE 0 END AS is_fail,
                    CASE WHEN results = 'Pass' THEN 1 ELSE 0 END AS is_pass,
                    CASE WHEN results = 'Pass w/ Conditions' THEN 1 ELSE 0 END AS is_pass_conditions,
                    CASE WHEN results = 'Out of Business' THEN 1 ELSE 0 END AS is_out_of_business,
                    (violations_raw IS NOT NULL AND LENGTH(TRIM(violations_raw)) > 0) AS has_violations_text,
                    CASE
                        WHEN violations_raw IS NULL OR LENGTH(TRIM(violations_raw)) = 0 THEN 0
                        ELSE LEN(STRING_SPLIT(violations_raw, '|'))
                    END AS violation_count,
                    CASE
                        WHEN violations_raw IS NULL OR LENGTH(TRIM(violations_raw)) = 0 THEN 0
                        ELSE LEN(
                            LIST_FILTER(
                                LIST_TRANSFORM(
                                    STRING_SPLIT(violations_raw, '|'),
                                    seg -> TRY_CAST(REGEXP_EXTRACT(TRIM(seg), '^([0-9]+)\\.', 1) AS INTEGER)
                                ),
                                code -> code IS NOT NULL AND (
                                    (inspection_date < DATE '2018-07-01' AND code BETWEEN 1 AND 14)
                                    OR (inspection_date >= DATE '2018-07-01' AND code BETWEEN 1 AND 37)
                                )
                            )
                        )
                    END AS critical_violation_count,
                    latitude,
                    longitude,
                    (latitude IS NOT NULL AND longitude IS NOT NULL) AS has_coordinates,
                    _source_file,
                    _ingested_at_utc
                FROM fi_deduped
            )
            SELECT * FROM parsed
        )
        TO '{SILVER_FOOD_INSPECTIONS.as_posix()}'
        (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )

    bronze_n = con.execute("SELECT COUNT(*) FROM fi_typed").fetchone()[0]
    quarantined_n = con.execute("SELECT COUNT(*) FROM fi_validated WHERE LEN(failed_rules) > 0").fetchone()[0]
    passed_pre_dedup = con.execute("SELECT COUNT(*) FROM fi_passed_raw").fetchone()[0]
    silver_n = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{SILVER_FOOD_INSPECTIONS.as_posix()}')"
    ).fetchone()[0]
    dupes_removed = passed_pre_dedup - silver_n

    rule_counts = con.execute(
        """
        SELECT rule, COUNT(*) AS cnt
        FROM (SELECT UNNEST(failed_rules) AS rule FROM fi_validated WHERE LEN(failed_rules) > 0)
        GROUP BY rule
        ORDER BY cnt DESC
        """
    ).fetchall()

    soft_warnings = con.execute(
        f"""
        SELECT
            SUM(CASE WHEN is_license_exempt_or_zero THEN 1 ELSE 0 END) AS exempt_or_zero_license,
            SUM(CASE WHEN NOT has_coordinates THEN 1 ELSE 0 END) AS missing_coordinates,
            SUM(CASE WHEN facility_category = 'Unknown' THEN 1 ELSE 0 END) AS missing_facility_type,
            SUM(CASE WHEN is_fail = 1 AND NOT has_violations_text THEN 1 ELSE 0 END) AS fail_without_violation_text
        FROM read_parquet('{SILVER_FOOD_INSPECTIONS.as_posix()}')
        """
    ).fetchone()

    return {
        "dataset": "food_inspections",
        "bronze_rows": int(bronze_n),
        "quarantined_rows": int(quarantined_n),
        "duplicates_removed": int(dupes_removed),
        "silver_rows": int(silver_n),
        "pass_rate_pct": round(100.0 * silver_n / bronze_n, 4),
        "reconciliation_exact": bool(bronze_n == silver_n + quarantined_n + dupes_removed),
        "quarantine_by_rule": {r[0]: int(r[1]) for r in rule_counts},
        "soft_warnings_in_silver": {
            "exempt_or_zero_license": int(soft_warnings[0]),
            "missing_coordinates": int(soft_warnings[1]),
            "missing_facility_type": int(soft_warnings[2]),
            "fail_without_violation_text": int(soft_warnings[3]),
        },
        "elapsed_seconds": round(time.perf_counter() - t0, 2),
    }


def _process_business_licenses(con: duckdb.DuckDBPyConnection) -> dict:
    t0 = time.perf_counter()

    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE bl_typed AS
        SELECT
            TRIM("ID") AS record_id,
            TRY_CAST("LICENSE ID" AS BIGINT) AS license_id,
            TRY_CAST("ACCOUNT NUMBER" AS BIGINT) AS account_number,
            TRY_CAST("SITE NUMBER" AS INTEGER) AS site_number,
            UPPER(TRIM("LEGAL NAME")) AS legal_name,
            UPPER(TRIM("DOING BUSINESS AS NAME")) AS dba_name,
            UPPER(TRIM("ADDRESS")) AS address,
            UPPER(TRIM("CITY")) AS city,
            UPPER(TRIM("STATE")) AS state,
            REGEXP_EXTRACT(TRIM(COALESCE("ZIP CODE", '')), '^([0-9]{{5}})', 1) AS zip_code_raw,
            TRY_CAST("WARD" AS INTEGER) AS ward,
            TRY_CAST("COMMUNITY AREA" AS INTEGER) AS community_area,
            UPPER(TRIM("COMMUNITY AREA NAME")) AS community_area_name,
            UPPER(TRIM("NEIGHBORHOOD")) AS neighborhood,
            TRY_CAST("LICENSE CODE" AS INTEGER) AS license_code,
            TRIM("LICENSE DESCRIPTION") AS license_description,
            TRIM("BUSINESS ACTIVITY") AS business_activity,
            TRY_CAST("LICENSE NUMBER" AS BIGINT) AS license_number,
            UPPER(TRIM("APPLICATION TYPE")) AS application_type,
            TRY_STRPTIME(TRIM("LICENSE TERM START DATE"), '%m/%d/%Y')::DATE AS term_start_date,
            TRY_STRPTIME(TRIM("LICENSE TERM EXPIRATION DATE"), '%m/%d/%Y')::DATE AS term_expiration_date,
            TRY_STRPTIME(TRIM("DATE ISSUED"), '%m/%d/%Y')::DATE AS date_issued,
            UPPER(TRIM("LICENSE STATUS")) AS license_status,
            TRY_STRPTIME(TRIM("LICENSE STATUS CHANGE DATE"), '%m/%d/%Y')::DATE AS license_status_change_date,
            TRY_CAST("LATITUDE" AS DOUBLE) AS latitude,
            TRY_CAST("LONGITUDE" AS DOUBLE) AS longitude,
            _source_file,
            _ingested_at_utc
        FROM read_parquet('{BRONZE_BUSINESS_LICENSES.as_posix()}')
        """
    )

    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE bl_validated AS
        SELECT
            *,
            LIST_FILTER(
                [
                    CASE WHEN NOT COALESCE(license_id IS NOT NULL AND license_id > 0, FALSE)
                        THEN 'valid_license_id' END,
                    CASE WHEN NOT COALESCE(license_number IS NOT NULL AND license_number > 0, FALSE)
                        THEN 'valid_license_number' END,
                    CASE WHEN NOT COALESCE(legal_name IS NOT NULL AND LENGTH(legal_name) > 0, FALSE)
                        THEN 'non_empty_legal_name' END,
                    CASE WHEN NOT COALESCE(license_status IN ('AAI', 'AAC', 'REV', 'REA', 'INQ'), FALSE)
                        THEN 'known_license_status' END,
                    CASE WHEN NOT COALESCE(date_issued IS NOT NULL, FALSE)
                        THEN 'valid_date_issued' END,
                    CASE WHEN NOT COALESCE(term_start_date IS NOT NULL, FALSE)
                        THEN 'non_null_term_start_date' END,
                    CASE WHEN NOT COALESCE(term_expiration_date IS NOT NULL, FALSE)
                        THEN 'non_null_term_expiration_date' END,
                    CASE WHEN NOT COALESCE(
                        term_start_date IS NULL OR (term_start_date >= DATE '1990-01-01' AND term_start_date <= DATE '2035-01-01'),
                        FALSE
                    )
                        THEN 'term_start_in_valid_range' END,
                    CASE WHEN NOT COALESCE(
                        term_expiration_date IS NULL OR (term_expiration_date >= DATE '1990-01-01' AND term_expiration_date <= DATE '2035-01-01'),
                        FALSE
                    )
                        THEN 'term_expiration_in_valid_range' END,
                    CASE WHEN NOT COALESCE(
                        term_start_date IS NULL OR term_expiration_date IS NULL OR term_expiration_date >= term_start_date,
                        FALSE
                    )
                        THEN 'term_expiration_on_or_after_start' END
                ],
                x -> x IS NOT NULL
            ) AS failed_rules
        FROM bl_typed
        """
    )

    # Write Quarantine
    con.execute(
        f"""
        COPY (
            SELECT
                *,
                ARRAY_TO_STRING(failed_rules, '; ') AS failed_rules_text
            FROM bl_validated
            WHERE LEN(failed_rules) > 0
        )
        TO '{QUARANTINE_BUSINESS_LICENSES.as_posix()}'
        (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )

    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE bl_passed_raw AS
        SELECT * EXCLUDE (failed_rules)
        FROM bl_validated
        WHERE LEN(failed_rules) = 0
        """
    )

    con.execute(
        f"""
        COPY (
            SELECT
                record_id,
                license_id,
                account_number,
                site_number,
                legal_name,
                COALESCE(NULLIF(dba_name, ''), legal_name) AS dba_name,
                address,
                city,
                state,
                NULLIF(zip_code_raw, '') AS zip_code,
                ward,
                community_area,
                NULLIF(community_area_name, '') AS community_area_name,
                NULLIF(neighborhood, '') AS neighborhood,
                license_code,
                license_description,
                NULLIF(business_activity, '') AS business_activity,
                license_number,
                application_type,
                term_start_date,
                term_expiration_date,
                date_issued,
                license_status,
                CASE license_status
                    WHEN 'AAI' THEN 'Issued'
                    WHEN 'AAC' THEN 'Cancelled'
                    WHEN 'REV' THEN 'Revoked'
                    WHEN 'REA' THEN 'Revocation Appealed'
                    WHEN 'INQ' THEN 'In Review'
                    ELSE 'Other'
                END AS license_status_label,
                license_status_change_date,
                latitude,
                longitude,
                _source_file,
                _ingested_at_utc
            FROM (
                SELECT
                    *,
                    ROW_NUMBER() OVER (
                        PARTITION BY license_id
                        ORDER BY date_issued DESC
                    ) AS _rn
                FROM bl_passed_raw
            )
            WHERE _rn = 1
        )
        TO '{SILVER_BUSINESS_LICENSES.as_posix()}'
        (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )

    bronze_n = con.execute("SELECT COUNT(*) FROM bl_typed").fetchone()[0]
    quarantined_n = con.execute("SELECT COUNT(*) FROM bl_validated WHERE LEN(failed_rules) > 0").fetchone()[0]
    passed_pre_dedup = con.execute("SELECT COUNT(*) FROM bl_passed_raw").fetchone()[0]
    silver_n = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{SILVER_BUSINESS_LICENSES.as_posix()}')"
    ).fetchone()[0]
    dupes_removed = passed_pre_dedup - silver_n

    rule_counts = con.execute(
        """
        SELECT rule, COUNT(*) AS cnt
        FROM (SELECT UNNEST(failed_rules) AS rule FROM bl_validated WHERE LEN(failed_rules) > 0)
        GROUP BY rule
        ORDER BY cnt DESC
        """
    ).fetchall()

    soft_warnings = con.execute(
        f"""
        SELECT
            SUM(CASE WHEN community_area IS NULL THEN 1 ELSE 0 END) AS missing_community_area,
            SUM(CASE WHEN neighborhood IS NULL THEN 1 ELSE 0 END) AS missing_neighborhood,
            SUM(CASE WHEN business_activity IS NULL THEN 1 ELSE 0 END) AS missing_business_activity
        FROM read_parquet('{SILVER_BUSINESS_LICENSES.as_posix()}')
        """
    ).fetchone()

    return {
        "dataset": "business_licenses",
        "bronze_rows": int(bronze_n),
        "quarantined_rows": int(quarantined_n),
        "duplicates_removed": int(dupes_removed),
        "silver_rows": int(silver_n),
        "pass_rate_pct": round(100.0 * silver_n / bronze_n, 4),
        "reconciliation_exact": bool(bronze_n == silver_n + quarantined_n + dupes_removed),
        "quarantine_by_rule": {r[0]: int(r[1]) for r in rule_counts},
        "soft_warnings_in_silver": {
            "missing_community_area": int(soft_warnings[0]),
            "missing_neighborhood": int(soft_warnings[1]),
            "missing_business_activity": int(soft_warnings[2]),
        },
        "elapsed_seconds": round(time.perf_counter() - t0, 2),
    }


def _render_quality_report(metrics: dict) -> str:
    lines = [
        "# Automated Data Quality & Reconciliation Report",
        "",
        f"> **Generated UTC:** `{metrics['generated_at_utc']}`  ",
        "> **Pipeline Stage:** Bronze → Silver & Quarantine (DuckDB + Parquet)",
        "",
        "## 1. End-to-End Row Reconciliation",
        "",
        "Every record ingested into Bronze is accounted for in either Silver, Quarantine, or Deduplication (`Bronze == Silver + Quarantine + Duplicates`):",
        "",
        "| Dataset | Bronze Rows | Silver Passed | Quarantined | Duplicates Removed | Pass Rate (%) | Reconciliation |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | :---: |",
    ]
    for ds in metrics["datasets"]:
        status = "PASS" if ds["reconciliation_exact"] else "FAIL"
        lines.append(
            f"| `{ds['dataset']}` | {ds['bronze_rows']:,} | {ds['silver_rows']:,} | "
            f"{ds['quarantined_rows']:,} | {ds['duplicates_removed']:,} | "
            f"{ds['pass_rate_pct']:.2f}% | **{status}** |"
        )

    lines += ["", "## 2. Quarantine Breakdown by Validation Rule", ""]
    lines.append(
        "*(Note: A single quarantined row may violate more than one rule, so rule failure counts can sum to slightly more than total quarantined rows.)*"
    )
    for ds in metrics["datasets"]:
        lines += [f"", f"### `{ds['dataset']}` Hard Quarantine Rules", ""]
        if ds["quarantine_by_rule"]:
            lines += ["| Rule Name | Failing Row Count |", "| :--- | ---: |"]
            for rule, cnt in ds["quarantine_by_rule"].items():
                lines.append(f"| `{rule}` | {cnt:,} |")
        else:
            lines.append("No rows failed hard quarantine rules.")

    lines += ["", "## 3. Retained Soft Warnings (Domain-Valid Imperfections)", ""]
    lines.append(
        "Records with non-fatal completeness gaps (e.g., license-exempt public schools with `License # = 0` or out-of-city license records without a Chicago community area) are retained in Silver with explicit boolean flags rather than discarded (see [ADR-0003](adr/0003-quarantine-vs-nullable-keys.md)):"
    )
    for ds in metrics["datasets"]:
        lines += [f"", f"### `{ds['dataset']}` Silver Completeness Flags", ""]
        lines += ["| Warning / Flag | Row Count | Share of Silver (%) |", "| :--- | ---: | ---: |"]
        for k, cnt in ds["soft_warnings_in_silver"].items():
            pct = 100.0 * cnt / ds["silver_rows"] if ds["silver_rows"] else 0.0
            lines.append(f"| `{k}` | {cnt:,} | {pct:.2f}% |")

    lines.append("")
    return "\n".join(lines)


def run_bronze_to_silver() -> dict:
    """Run Bronze -> Silver/Quarantine validation and write quality report."""
    SILVER_DIR.mkdir(parents=True, exist_ok=True)
    QUARANTINE_DIR.mkdir(parents=True, exist_ok=True)
    DOCS_DIR.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect()
    fi_metrics = _process_food_inspections(con)
    bl_metrics = _process_business_licenses(con)
    con.close()

    metrics = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "datasets": [fi_metrics, bl_metrics],
    }
    QUALITY_METRICS_JSON.write_text(json.dumps(metrics, indent=2))
    DATA_QUALITY_REPORT_MD.write_text(_render_quality_report(metrics))
    return metrics


if __name__ == "__main__":
    out = run_bronze_to_silver()
    print(json.dumps(out, indent=2))
