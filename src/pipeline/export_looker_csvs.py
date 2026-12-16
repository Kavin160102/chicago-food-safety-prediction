"""Export Looker Studio (Google Data Studio) ready CSVs strictly from the Gold layer.

Generates 4 lightweight, 100% reconciled Gold CSV files for a 5-page dark-theme
Looker Studio report:
  1. 01_gold_bi_looker_cube.csv (~39k rows, ~5 MB)
       Unified yearly Gold BI table across all analytical dimensions + additive
       counts so scorecards, charts, and slicers cross-filter instantly using
       SUM/SUM calculated fields.
  2. 02_gold_kpi_community_area_map.csv (77 rows)
       All 77 Chicago Community Areas with centroid geo_lat_lon ('lat,lon') and
       citywide benchmark deltas for a native Google Map.
  3. 03_gold_kpi_top_repeat_offenders.csv (1,000 rows)
       Top 1,000 repeat-offender establishments for a searchable watchlist table.
  4. 04_gold_kpi_process_outcomes.csv (~3k rows)
       Inspection process breakdown by standardized inspection_type_group,
       results outcome, risk_tier, license_status_label, and code regime.
"""

from __future__ import annotations

import json
import os
import time

import duckdb

from src.pipeline.config import (
    GOLD_DIM_BUSINESS_LICENSE,
    GOLD_DIM_DATE,
    GOLD_DIM_FACILITY,
    GOLD_DIM_GEOGRAPHY,
    GOLD_FACT_FOOD_INSPECTIONS,
    GOLD_KPI_COMMUNITY_AREA,
    GOLD_KPI_REPEAT_OFFENDERS,
    LOOKER_COMMUNITY_MAP_CSV,
    LOOKER_EXPORT_DIR,
    LOOKER_MAIN_CUBE_CSV,
    LOOKER_PROCESS_CSV,
    LOOKER_REPEAT_OFFENDERS_CSV,
)


def run_looker_export() -> dict:
    """Export BI-ready Gold CSV files for Looker Studio (Google Data Studio)."""
    t0 = time.perf_counter()
    LOOKER_EXPORT_DIR.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()

    # 1. Unified Gold BI Cube (yearly grain for instant Looker upload & fast cross-filtering)
    con.execute(
        f"""
        COPY (
            SELECT
                MAKE_DATE(d.year, 1, 1) AS inspection_year_date,
                d.year,
                f.violation_code_regime,
                g.community_area,
                g.community_area_name,
                fac.facility_category,
                fac.risk_tier,
                bl.license_status_label,
                CASE
                    WHEN f.days_since_first_license IS NULL THEN 'Unmatched / Unknown'
                    WHEN f.days_since_first_license < 0 THEN 'Pre-Opening (<0d)'
                    WHEN f.days_since_first_license < 365 THEN 'New (<1 yr)'
                    WHEN f.days_since_first_license < 1095 THEN 'Established (1-3 yr)'
                    ELSE 'Mature (3+ yr)'
                END AS license_tenure_band,
                COUNT(*) AS total_inspections,
                SUM(f.is_completed_inspection) AS completed_inspections,
                SUM(f.is_fail) AS fail_count,
                SUM(f.is_pass) AS pass_count,
                SUM(f.is_pass_conditions) AS pass_conditions_count,
                SUM(f.is_out_of_business) AS out_of_business_count,
                SUM(f.violation_count) AS total_violations,
                SUM(f.critical_violation_count) AS total_critical_violations,
                SUM(CASE WHEN f.is_completed_inspection = 1 AND f.has_critical_violation = 1 THEN 1 ELSE 0 END)
                    AS completed_with_critical_count
            FROM read_parquet('{GOLD_FACT_FOOD_INSPECTIONS.as_posix()}') f
            INNER JOIN read_parquet('{GOLD_DIM_DATE.as_posix()}') d ON f.date_key = d.date_key
            INNER JOIN read_parquet('{GOLD_DIM_GEOGRAPHY.as_posix()}') g ON f.geography_sk = g.geography_sk
            INNER JOIN read_parquet('{GOLD_DIM_FACILITY.as_posix()}') fac ON f.facility_sk = fac.facility_sk
            INNER JOIN read_parquet('{GOLD_DIM_BUSINESS_LICENSE.as_posix()}') bl ON f.license_sk = bl.license_sk
            GROUP BY ALL
            ORDER BY inspection_year_date, g.community_area_name, fac.facility_category
        )
        TO '{LOOKER_MAIN_CUBE_CSV.as_posix()}'
        (HEADER, DELIMITER ',')
        """
    )

    # 2. Community Area Map Mart (77 official areas + centroid lat,lon for Google Maps)
    con.execute(
        f"""
        COPY (
            WITH centroids AS (
                SELECT
                    g.community_area,
                    ROUND(AVG(f.latitude), 6) AS avg_lat,
                    ROUND(AVG(f.longitude), 6) AS avg_lon
                FROM read_parquet('{GOLD_FACT_FOOD_INSPECTIONS.as_posix()}') f
                INNER JOIN read_parquet('{GOLD_DIM_GEOGRAPHY.as_posix()}') g
                    ON f.geography_sk = g.geography_sk
                WHERE g.community_area > 0
                  AND f.latitude IS NOT NULL
                  AND f.longitude IS NOT NULL
                GROUP BY g.community_area
            )
            SELECT
                ca.community_area,
                ca.community_area_name,
                CAST(c.avg_lat AS VARCHAR) || ',' || CAST(c.avg_lon AS VARCHAR) AS geo_lat_lon,
                ca.total_inspections,
                ca.completed_inspections,
                ca.fail_count,
                ca.pass_count,
                ca.pass_conditions_count,
                ca.total_violations,
                ca.completed_with_critical_count,
                ca.distinct_licensed_businesses,
                ca.fail_rate_pct,
                ca.pass_conditions_rate_pct,
                ca.critical_violation_rate_pct,
                ca.avg_violations_per_completed,
                ca.citywide_benchmark_fail_rate_pct,
                ca.fail_rate_vs_citywide_pp
            FROM read_parquet('{GOLD_KPI_COMMUNITY_AREA.as_posix()}') ca
            LEFT JOIN centroids c ON ca.community_area = c.community_area
            ORDER BY ca.fail_rate_pct DESC
        )
        TO '{LOOKER_COMMUNITY_MAP_CSV.as_posix()}'
        (HEADER, DELIMITER ',')
        """
    )

    # 3. Top 1,000 Repeat Offenders Watchlist (with geo_lat_lon)
    con.execute(
        f"""
        COPY (
            WITH latest_geo AS (
                SELECT
                    license_number,
                    ARG_MAX(latitude, inspection_date) AS lat,
                    ARG_MAX(longitude, inspection_date) AS lon
                FROM read_parquet('{GOLD_FACT_FOOD_INSPECTIONS.as_posix()}')
                WHERE license_number IS NOT NULL
                  AND latitude IS NOT NULL
                  AND longitude IS NOT NULL
                GROUP BY license_number
            )
            SELECT
                ro.license_number,
                ro.latest_dba_name,
                ro.community_area_name,
                ro.neighborhood,
                ro.facility_category,
                ro.latest_risk_tier,
                ro.latest_license_status,
                ro.total_inspections,
                ro.completed_inspections,
                ro.fail_count,
                ro.pass_count,
                ro.pass_conditions_count,
                ro.total_violations,
                ro.total_critical_violations,
                ro.fail_rate_pct,
                ro.avg_violations_per_completed,
                ro.first_inspection_date,
                ro.last_inspection_date,
                CASE
                    WHEN lg.lat IS NOT NULL AND lg.lon IS NOT NULL
                    THEN CAST(ROUND(lg.lat, 6) AS VARCHAR) || ',' || CAST(ROUND(lg.lon, 6) AS VARCHAR)
                    ELSE NULL
                END AS geo_lat_lon
            FROM read_parquet('{GOLD_KPI_REPEAT_OFFENDERS.as_posix()}') ro
            LEFT JOIN latest_geo lg ON ro.license_number = lg.license_number
            WHERE ro.is_repeat_offender = TRUE
            ORDER BY ro.fail_count DESC, ro.fail_rate_pct DESC
            LIMIT 1000
        )
        TO '{LOOKER_REPEAT_OFFENDERS_CSV.as_posix()}'
        (HEADER, DELIMITER ',')
        """
    )

    # 4. Inspection Process & Outcomes Mart (powers Page 2: Process)
    con.execute(
        f"""
        COPY (
            SELECT
                d.year,
                f.violation_code_regime,
                CASE
                    WHEN f.inspection_type = 'CANVASS' THEN 'Canvass (Routine)'
                    WHEN f.inspection_type = 'LICENSE' THEN 'License (Pre-Opening)'
                    WHEN f.inspection_type = 'CANVASS RE-INSPECTION' THEN 'Canvass Re-Inspection'
                    WHEN f.inspection_type = 'COMPLAINT' THEN 'Complaint'
                    WHEN f.inspection_type = 'LICENSE RE-INSPECTION' THEN 'License Re-Inspection'
                    WHEN f.inspection_type = 'COMPLAINT RE-INSPECTION' THEN 'Complaint Re-Inspection'
                    WHEN f.inspection_type = 'SHORT FORM COMPLAINT' THEN 'Short Form Complaint'
                    ELSE 'Other Inspection'
                END AS inspection_stage,
                f.results AS outcome,
                CASE
                    WHEN f.results IN ('Pass', 'Pass w/ Conditions') THEN 'Passed (Clean or Conditional)'
                    WHEN f.results = 'Fail' THEN 'Failed Inspection'
                    ELSE 'Not Completed / Closed'
                END AS outcome_group,
                fac.risk_tier,
                bl.license_status_label,
                COUNT(*) AS total_inspections,
                SUM(f.is_completed_inspection) AS completed_inspections,
                SUM(f.is_fail) AS fail_count,
                SUM(f.is_pass) AS pass_count,
                SUM(f.is_pass_conditions) AS pass_conditions_count,
                SUM(f.violation_count) AS total_violations,
                SUM(f.critical_violation_count) AS total_critical_violations,
                SUM(CASE WHEN f.is_completed_inspection = 1 AND f.has_critical_violation = 1 THEN 1 ELSE 0 END)
                    AS completed_with_critical_count
            FROM read_parquet('{GOLD_FACT_FOOD_INSPECTIONS.as_posix()}') f
            INNER JOIN read_parquet('{GOLD_DIM_DATE.as_posix()}') d ON f.date_key = d.date_key
            INNER JOIN read_parquet('{GOLD_DIM_FACILITY.as_posix()}') fac ON f.facility_sk = fac.facility_sk
            INNER JOIN read_parquet('{GOLD_DIM_BUSINESS_LICENSE.as_posix()}') bl ON f.license_sk = bl.license_sk
            GROUP BY ALL
            ORDER BY d.year, total_inspections DESC
        )
        TO '{LOOKER_PROCESS_CSV.as_posix()}'
        (HEADER, DELIMITER ',')
        """
    )

    summary = {
        "files": [
            {
                "file": p.name,
                "rows": int(con.execute(f"SELECT COUNT(*) FROM read_csv_auto('{p.as_posix()}')").fetchone()[0]),
                "size_mb": round(os.path.getsize(p) / 1e6, 2),
            }
            for p in (
                LOOKER_MAIN_CUBE_CSV,
                LOOKER_COMMUNITY_MAP_CSV,
                LOOKER_REPEAT_OFFENDERS_CSV,
                LOOKER_PROCESS_CSV,
            )
        ],
        "elapsed_seconds": round(time.perf_counter() - t0, 2),
    }
    con.close()
    return summary


if __name__ == "__main__":
    print(json.dumps(run_looker_export(), indent=2))
