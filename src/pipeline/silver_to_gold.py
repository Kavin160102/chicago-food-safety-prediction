"""Gold layer dimensional modelling (Kimball Star Schema + SCD Type 2) and KPI marts.

Builds:
  Dimensions:
    - dim_date.parquet
    - dim_facility.parquet
    - dim_business_license.parquet (SCD Type 2 effective-dated by renewal term)
    - dim_geography.parquet
  Fact:
    - fact_food_inspections.parquet (grain: 1 row per inspection_id, zero fan-out)
  BI-Ready KPI Marts (all ratios computed via SUM/SUM with additive columns preserved):
    - gold_kpi_monthly.parquet
    - gold_kpi_community_area.parquet
    - gold_kpi_facility_risk.parquet
    - gold_kpi_license_status.parquet
    - gold_kpi_repeat_offenders.parquet
"""

from __future__ import annotations

import json
import time

import duckdb

from src.pipeline.config import (
    GOLD_DIM_BUSINESS_LICENSE,
    GOLD_DIM_DATE,
    GOLD_DIM_FACILITY,
    GOLD_DIM_GEOGRAPHY,
    GOLD_DIR,
    GOLD_FACT_FOOD_INSPECTIONS,
    GOLD_KPI_COMMUNITY_AREA,
    GOLD_KPI_FACILITY_RISK,
    GOLD_KPI_LICENSE_STATUS,
    GOLD_KPI_MONTHLY,
    GOLD_KPI_REPEAT_OFFENDERS,
    SILVER_BUSINESS_LICENSES,
    SILVER_FOOD_INSPECTIONS,
)


def run_silver_to_gold() -> dict:
    """Construct Gold star schema and aggregated KPI marts from Silver Parquet."""
    t0 = time.perf_counter()
    GOLD_DIR.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect()

    # ------------------------------------------------------------------
    # 1. dim_date (continuous calendar 2010-01-01 to 2026-12-31)
    # ------------------------------------------------------------------
    con.execute(
        f"""
        COPY (
            SELECT
                CAST(STRFTIME(d, '%Y%m%d') AS INTEGER) AS date_key,
                d::DATE AS full_date,
                EXTRACT(YEAR FROM d)::INTEGER AS year,
                EXTRACT(QUARTER FROM d)::INTEGER AS quarter,
                EXTRACT(MONTH FROM d)::INTEGER AS month,
                STRFTIME(d, '%B') AS month_name,
                STRFTIME(d, '%Y-%m') AS year_month,
                EXTRACT(ISODOW FROM d)::INTEGER AS day_of_week,
                STRFTIME(d, '%A') AS day_name,
                (EXTRACT(ISODOW FROM d) IN (6, 7)) AS is_weekend,
                CASE
                    WHEN EXTRACT(MONTH FROM d) IN (12, 1, 2) THEN 'Winter'
                    WHEN EXTRACT(MONTH FROM d) IN (3, 4, 5) THEN 'Spring'
                    WHEN EXTRACT(MONTH FROM d) IN (6, 7, 8) THEN 'Summer'
                    ELSE 'Autumn'
                END AS season
            FROM GENERATE_SERIES(DATE '2010-01-01', DATE '2026-12-31', INTERVAL 1 DAY) AS t(d)
        )
        TO '{GOLD_DIM_DATE.as_posix()}'
        (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )

    # ------------------------------------------------------------------
    # 2. dim_facility (standardized facility category + risk tier)
    # ------------------------------------------------------------------
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE dim_facility_tbl AS
        SELECT
            ROW_NUMBER() OVER (
                ORDER BY facility_category, facility_type_clean, risk_level_num
            )::INTEGER AS facility_sk,
            facility_category,
            facility_type_clean,
            risk_tier,
            risk_level_num
        FROM (
            SELECT DISTINCT
                facility_category,
                facility_type_clean,
                risk_tier,
                risk_level_num
            FROM read_parquet('{SILVER_FOOD_INSPECTIONS.as_posix()}')
        )
        """
    )
    con.execute(
        f"""
        COPY dim_facility_tbl
        TO '{GOLD_DIM_FACILITY.as_posix()}'
        (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )

    # ------------------------------------------------------------------
    # 3. dim_business_license (SCD Type 2 with non-overlapping intervals)
    # ------------------------------------------------------------------
    # Collapse any same-(license_number, term_start_date) collisions by taking
    # the most recently issued record, then compute continuous SCD Type 2 windows.
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE dim_business_license_tbl AS
        WITH dedup_term AS (
            SELECT
                *,
                ROW_NUMBER() OVER (
                    PARTITION BY license_number, term_start_date
                    ORDER BY date_issued DESC, license_id DESC
                ) AS _rn
            FROM read_parquet('{SILVER_BUSINESS_LICENSES.as_posix()}')
        ),
        ordered_terms AS (
            SELECT
                license_id,
                license_number,
                account_number,
                legal_name,
                dba_name,
                license_code,
                license_description,
                business_activity,
                application_type,
                license_status,
                license_status_label,
                community_area,
                community_area_name,
                neighborhood,
                ward,
                zip_code,
                city,
                state,
                term_start_date,
                term_expiration_date,
                date_issued,
                MIN(term_start_date) OVER (PARTITION BY license_number) AS first_term_start_date,
                LEAD(term_start_date) OVER (
                    PARTITION BY license_number
                    ORDER BY term_start_date ASC, date_issued ASC, license_id ASC
                ) AS next_term_start_date,
                ROW_NUMBER() OVER (
                    PARTITION BY license_number
                    ORDER BY term_start_date ASC, date_issued ASC, license_id ASC
                )::INTEGER AS version_number
            FROM dedup_term
            WHERE _rn = 1
        ),
        scd2_rows AS (
            SELECT
                ROW_NUMBER() OVER (ORDER BY license_number, version_number)::INTEGER AS license_sk,
                license_id,
                license_number,
                account_number,
                legal_name,
                dba_name,
                license_code,
                license_description,
                COALESCE(business_activity, 'Not Specified') AS business_activity,
                application_type,
                license_status,
                license_status_label,
                community_area,
                community_area_name,
                neighborhood,
                ward,
                zip_code,
                city,
                state,
                term_start_date,
                term_expiration_date,
                date_issued,
                first_term_start_date,
                term_start_date AS scd_valid_from,
                COALESCE(next_term_start_date - INTERVAL 1 DAY, DATE '9999-12-31')::DATE AS scd_valid_to,
                version_number,
                (next_term_start_date IS NULL) AS is_current
            FROM ordered_terms
        )
        SELECT * FROM scd2_rows
        UNION ALL
        SELECT
            -1::INTEGER AS license_sk,
            -1::BIGINT AS license_id,
            -1::BIGINT AS license_number,
            NULL::BIGINT AS account_number,
            'UNMATCHED / EXEMPT'::VARCHAR AS legal_name,
            'UNMATCHED / EXEMPT'::VARCHAR AS dba_name,
            NULL::INTEGER AS license_code,
            'Unmatched / License-Exempt'::VARCHAR AS license_description,
            'Unmatched / License-Exempt'::VARCHAR AS business_activity,
            'NONE'::VARCHAR AS application_type,
            'UNK'::VARCHAR AS license_status,
            'Unmatched / Exempt'::VARCHAR AS license_status_label,
            NULL::INTEGER AS community_area,
            NULL::VARCHAR AS community_area_name,
            NULL::VARCHAR AS neighborhood,
            NULL::INTEGER AS ward,
            NULL::VARCHAR AS zip_code,
            NULL::VARCHAR AS city,
            NULL::VARCHAR AS state,
            NULL::DATE AS term_start_date,
            NULL::DATE AS term_expiration_date,
            NULL::DATE AS date_issued,
            NULL::DATE AS first_term_start_date,
            DATE '1900-01-01' AS scd_valid_from,
            DATE '9999-12-31' AS scd_valid_to,
            0::INTEGER AS version_number,
            TRUE AS is_current
        """
    )
    con.execute(
        f"""
        COPY dim_business_license_tbl
        TO '{GOLD_DIM_BUSINESS_LICENSE.as_posix()}'
        (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )

    # ------------------------------------------------------------------
    # 4. Point-in-time SCD Type 2 join: Inspections -> dim_business_license
    # ------------------------------------------------------------------
    # Priority 1: Inspection falls inside [scd_valid_from, scd_valid_to]
    # Priority 2: Pre-opening inspection occurred before first_term_start_date
    #             -> link to version_number = 1 (explicitly tagged PRE_TERM_INITIAL)
    # Priority 3: No license record exists -> sentinel license_sk = -1
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE fi_enriched AS
        WITH fi AS (
            SELECT * FROM read_parquet('{SILVER_FOOD_INSPECTIONS.as_posix()}')
        ),
        exact_matches AS (
            SELECT
                fi.inspection_id,
                bl.license_sk,
                bl.community_area,
                bl.community_area_name,
                bl.neighborhood,
                bl.ward,
                bl.first_term_start_date,
                'EXACT_SCD2_TERM' AS license_match_type,
                1 AS _prio
            FROM fi
            INNER JOIN dim_business_license_tbl bl
                ON fi.license_number = bl.license_number
               AND bl.license_sk > 0
               AND fi.inspection_date BETWEEN bl.scd_valid_from AND bl.scd_valid_to
        ),
        pre_term_matches AS (
            SELECT
                fi.inspection_id,
                bl.license_sk,
                bl.community_area,
                bl.community_area_name,
                bl.neighborhood,
                bl.ward,
                bl.first_term_start_date,
                'PRE_TERM_INITIAL' AS license_match_type,
                2 AS _prio
            FROM fi
            INNER JOIN dim_business_license_tbl bl
                ON fi.license_number = bl.license_number
               AND bl.license_sk > 0
               AND bl.version_number = 1
               AND fi.inspection_date < bl.scd_valid_from
        ),
        best_match AS (
            SELECT * EXCLUDE (_rn, _prio)
            FROM (
                SELECT
                    *,
                    ROW_NUMBER() OVER (
                        PARTITION BY inspection_id
                        ORDER BY _prio ASC, license_sk ASC
                    ) AS _rn
                FROM (
                    SELECT * FROM exact_matches
                    UNION ALL
                    SELECT * FROM pre_term_matches
                )
            )
            WHERE _rn = 1
        )
        SELECT
            fi.*,
            COALESCE(bm.license_sk, -1) AS license_sk,
            COALESCE(bm.license_match_type, 'UNMATCHED_EXEMPT') AS license_match_type,
            (bm.license_sk IS NOT NULL) AS has_license_match,
            COALESCE(bm.community_area, -1) AS eff_community_area,
            COALESCE(bm.community_area_name, 'UNKNOWN / UNMAPPED') AS eff_community_area_name,
            COALESCE(bm.neighborhood, 'UNKNOWN / UNMAPPED') AS eff_neighborhood,
            COALESCE(bm.ward, -1) AS eff_ward,
            COALESCE(fi.zip_code, 'UNKNOWN') AS eff_zip_code,
            CASE
                WHEN bm.first_term_start_date IS NOT NULL
                THEN DATE_DIFF('day', bm.first_term_start_date, fi.inspection_date)
                ELSE NULL
            END AS days_since_first_license
        FROM fi
        LEFT JOIN best_match bm ON fi.inspection_id = bm.inspection_id
        """
    )

    # ------------------------------------------------------------------
    # 5. dim_geography (enriched with Community Area, Neighborhood & Ward)
    # ------------------------------------------------------------------
    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE dim_geography_tbl AS
        SELECT
            ROW_NUMBER() OVER (
                ORDER BY eff_community_area, eff_community_area_name, eff_neighborhood, eff_ward, eff_zip_code
            )::INTEGER AS geography_sk,
            eff_community_area AS community_area,
            eff_community_area_name AS community_area_name,
            eff_neighborhood AS neighborhood,
            eff_ward AS ward,
            eff_zip_code AS zip_code,
            city,
            state
        FROM (
            SELECT DISTINCT
                eff_community_area,
                eff_community_area_name,
                eff_neighborhood,
                eff_ward,
                eff_zip_code,
                city,
                state
            FROM fi_enriched
        )
        """
    )
    con.execute(
        f"""
        COPY dim_geography_tbl
        TO '{GOLD_DIM_GEOGRAPHY.as_posix()}'
        (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )

    # ------------------------------------------------------------------
    # 6. fact_food_inspections (grain: 1 row per inspection_id)
    # ------------------------------------------------------------------
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE fact_food_inspections_tbl AS
        SELECT
            e.inspection_id,
            CAST(STRFTIME(e.inspection_date, '%Y%m%d') AS INTEGER) AS date_key,
            e.license_sk,
            g.geography_sk,
            f.facility_sk,
            e.license_number,
            e.dba_name,
            e.inspection_date,
            e.inspection_type,
            e.results,
            e.violation_code_regime,
            e.license_match_type,
            CASE WHEN e.is_completed_inspection THEN 1 ELSE 0 END AS is_completed_inspection,
            e.is_fail,
            e.is_pass,
            e.is_pass_conditions,
            e.is_out_of_business,
            e.violation_count,
            e.critical_violation_count,
            CASE WHEN e.critical_violation_count > 0 THEN 1 ELSE 0 END AS has_critical_violation,
            CASE WHEN e.has_license_match THEN 1 ELSE 0 END AS has_license_match,
            e.days_since_first_license,
            e.latitude,
            e.longitude
        FROM fi_enriched e
        INNER JOIN dim_facility_tbl f
            ON e.facility_category = f.facility_category
           AND e.facility_type_clean = f.facility_type_clean
           AND e.risk_tier = f.risk_tier
        INNER JOIN dim_geography_tbl g
            ON e.eff_community_area = g.community_area
           AND e.eff_community_area_name = g.community_area_name
           AND e.eff_neighborhood = g.neighborhood
           AND e.eff_ward = g.ward
           AND e.eff_zip_code = g.zip_code
           AND e.city = g.city
           AND e.state = g.state
        """
    )
    con.execute(
        f"""
        COPY fact_food_inspections_tbl
        TO '{GOLD_FACT_FOOD_INSPECTIONS.as_posix()}'
        (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )

    # ------------------------------------------------------------------
    # 7. Gold BI-Ready KPI Marts (all ratios via SUM/SUM)
    # ------------------------------------------------------------------

    # 7a. Monthly Citywide KPI Mart
    con.execute(
        f"""
        COPY (
            SELECT
                d.year,
                d.month,
                d.year_month,
                d.season,
                f.violation_code_regime,
                COUNT(*) AS total_inspections,
                SUM(f.is_completed_inspection) AS completed_inspections,
                SUM(f.is_fail) AS fail_count,
                SUM(f.is_pass) AS pass_count,
                SUM(f.is_pass_conditions) AS pass_conditions_count,
                SUM(f.is_out_of_business) AS out_of_business_count,
                SUM(f.violation_count) AS total_violations,
                SUM(f.critical_violation_count) AS total_critical_violations,
                SUM(CASE WHEN f.is_completed_inspection = 1 AND f.has_critical_violation = 1 THEN 1 ELSE 0 END) AS completed_with_critical_count,
                ROUND(100.0 * SUM(f.is_fail) / NULLIF(SUM(f.is_completed_inspection), 0), 2) AS fail_rate_pct,
                ROUND(100.0 * SUM(f.is_pass) / NULLIF(SUM(f.is_completed_inspection), 0), 2) AS pass_rate_pct,
                ROUND(100.0 * SUM(f.is_pass_conditions) / NULLIF(SUM(f.is_completed_inspection), 0), 2) AS pass_conditions_rate_pct,
                ROUND(100.0 * SUM(CASE WHEN f.is_completed_inspection = 1 AND f.has_critical_violation = 1 THEN 1 ELSE 0 END)
                    / NULLIF(SUM(f.is_completed_inspection), 0), 2) AS critical_violation_rate_pct,
                ROUND(1.0 * SUM(f.violation_count) / NULLIF(SUM(f.is_completed_inspection), 0), 2) AS avg_violations_per_completed
            FROM fact_food_inspections_tbl f
            INNER JOIN read_parquet('{GOLD_DIM_DATE.as_posix()}') d ON f.date_key = d.date_key
            GROUP BY 1, 2, 3, 4, 5
            ORDER BY d.year, d.month, f.violation_code_regime
        )
        TO '{GOLD_KPI_MONTHLY.as_posix()}'
        (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )

    # 7b. Community Area KPI Mart (with citywide benchmark comparison)
    con.execute(
        f"""
        COPY (
            WITH base AS (
                SELECT
                    g.community_area,
                    g.community_area_name,
                    COUNT(*) AS total_inspections,
                    SUM(f.is_completed_inspection) AS completed_inspections,
                    SUM(f.is_fail) AS fail_count,
                    SUM(f.is_pass) AS pass_count,
                    SUM(f.is_pass_conditions) AS pass_conditions_count,
                    SUM(f.violation_count) AS total_violations,
                    SUM(f.critical_violation_count) AS total_critical_violations,
                    SUM(CASE WHEN f.is_completed_inspection = 1 AND f.has_critical_violation = 1 THEN 1 ELSE 0 END) AS completed_with_critical_count,
                    COUNT(DISTINCT CASE WHEN f.license_number IS NOT NULL THEN f.license_number END) AS distinct_licensed_businesses
                FROM fact_food_inspections_tbl f
                INNER JOIN dim_geography_tbl g ON f.geography_sk = g.geography_sk
                WHERE g.community_area > 0
                GROUP BY 1, 2
            ),
            city_bench AS (
                SELECT
                    100.0 * SUM(fail_count) / NULLIF(SUM(completed_inspections), 0) AS citywide_fail_rate_pct
                FROM base
            )
            SELECT
                b.*,
                ROUND(100.0 * b.fail_count / NULLIF(b.completed_inspections, 0), 2) AS fail_rate_pct,
                ROUND(100.0 * b.pass_conditions_count / NULLIF(b.completed_inspections, 0), 2) AS pass_conditions_rate_pct,
                ROUND(100.0 * b.completed_with_critical_count / NULLIF(b.completed_inspections, 0), 2) AS critical_violation_rate_pct,
                ROUND(1.0 * b.total_violations / NULLIF(b.completed_inspections, 0), 2) AS avg_violations_per_completed,
                ROUND(c.citywide_fail_rate_pct, 2) AS citywide_benchmark_fail_rate_pct,
                ROUND(
                    (100.0 * b.fail_count / NULLIF(b.completed_inspections, 0)) - c.citywide_fail_rate_pct,
                    2
                ) AS fail_rate_vs_citywide_pp
            FROM base b
            CROSS JOIN city_bench c
            ORDER BY fail_rate_pct DESC
        )
        TO '{GOLD_KPI_COMMUNITY_AREA.as_posix()}'
        (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )

    # 7c. Facility Category × Risk Tier KPI Mart
    con.execute(
        f"""
        COPY (
            SELECT
                fac.facility_category,
                fac.risk_tier,
                fac.risk_level_num,
                COUNT(*) AS total_inspections,
                SUM(f.is_completed_inspection) AS completed_inspections,
                SUM(f.is_fail) AS fail_count,
                SUM(f.is_pass) AS pass_count,
                SUM(f.is_pass_conditions) AS pass_conditions_count,
                SUM(f.violation_count) AS total_violations,
                SUM(f.critical_violation_count) AS total_critical_violations,
                SUM(CASE WHEN f.is_completed_inspection = 1 AND f.has_critical_violation = 1 THEN 1 ELSE 0 END) AS completed_with_critical_count,
                ROUND(100.0 * SUM(f.is_fail) / NULLIF(SUM(f.is_completed_inspection), 0), 2) AS fail_rate_pct,
                ROUND(100.0 * SUM(f.is_pass_conditions) / NULLIF(SUM(f.is_completed_inspection), 0), 2) AS pass_conditions_rate_pct,
                ROUND(100.0 * SUM(CASE WHEN f.is_completed_inspection = 1 AND f.has_critical_violation = 1 THEN 1 ELSE 0 END)
                    / NULLIF(SUM(f.is_completed_inspection), 0), 2) AS critical_violation_rate_pct,
                ROUND(1.0 * SUM(f.violation_count) / NULLIF(SUM(f.is_completed_inspection), 0), 2) AS avg_violations_per_completed
            FROM fact_food_inspections_tbl f
            INNER JOIN dim_facility_tbl fac ON f.facility_sk = fac.facility_sk
            GROUP BY 1, 2, 3
            ORDER BY total_inspections DESC
        )
        TO '{GOLD_KPI_FACILITY_RISK.as_posix()}'
        (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )

    # 7d. License Lifecycle & Application Type KPI Mart (demonstrating value of SCD2 join!)
    con.execute(
        f"""
        COPY (
            SELECT
                bl.license_status,
                bl.license_status_label,
                bl.application_type,
                f.license_match_type,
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
                SUM(f.is_pass_conditions) AS pass_conditions_count,
                SUM(f.violation_count) AS total_violations,
                ROUND(100.0 * SUM(f.is_fail) / NULLIF(SUM(f.is_completed_inspection), 0), 2) AS fail_rate_pct,
                ROUND(100.0 * SUM(f.is_pass_conditions) / NULLIF(SUM(f.is_completed_inspection), 0), 2) AS pass_conditions_rate_pct,
                ROUND(1.0 * SUM(f.violation_count) / NULLIF(SUM(f.is_completed_inspection), 0), 2) AS avg_violations_per_completed
            FROM fact_food_inspections_tbl f
            INNER JOIN dim_business_license_tbl bl ON f.license_sk = bl.license_sk
            GROUP BY 1, 2, 3, 4, 5
            ORDER BY total_inspections DESC
        )
        TO '{GOLD_KPI_LICENSE_STATUS.as_posix()}'
        (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )

    # 7e. Repeat Offender Establishment KPI Mart
    con.execute(
        f"""
        COPY (
            WITH latest_biz AS (
                SELECT
                    f.license_number,
                    ARG_MAX(f.dba_name, f.inspection_date) AS latest_dba_name,
                    ARG_MAX(g.community_area_name, f.inspection_date) AS community_area_name,
                    ARG_MAX(g.neighborhood, f.inspection_date) AS neighborhood,
                    ARG_MAX(fac.facility_category, f.inspection_date) AS facility_category,
                    ARG_MAX(fac.risk_tier, f.inspection_date) AS latest_risk_tier,
                    ARG_MAX(bl.license_status_label, f.inspection_date) AS latest_license_status,
                    COUNT(*) AS total_inspections,
                    SUM(f.is_completed_inspection) AS completed_inspections,
                    SUM(f.is_fail) AS fail_count,
                    SUM(f.is_pass) AS pass_count,
                    SUM(f.is_pass_conditions) AS pass_conditions_count,
                    SUM(f.violation_count) AS total_violations,
                    SUM(f.critical_violation_count) AS total_critical_violations,
                    MIN(f.inspection_date) AS first_inspection_date,
                    MAX(f.inspection_date) AS last_inspection_date
                FROM fact_food_inspections_tbl f
                INNER JOIN dim_geography_tbl g ON f.geography_sk = g.geography_sk
                INNER JOIN dim_facility_tbl fac ON f.facility_sk = fac.facility_sk
                INNER JOIN dim_business_license_tbl bl ON f.license_sk = bl.license_sk
                WHERE f.license_number IS NOT NULL
                GROUP BY f.license_number
            )
            SELECT
                *,
                (fail_count >= 2) AS is_repeat_offender,
                ROUND(100.0 * fail_count / NULLIF(completed_inspections, 0), 2) AS fail_rate_pct,
                ROUND(1.0 * total_violations / NULLIF(completed_inspections, 0), 2) AS avg_violations_per_completed
            FROM latest_biz
            ORDER BY fail_count DESC, fail_rate_pct DESC
        )
        TO '{GOLD_KPI_REPEAT_OFFENDERS.as_posix()}'
        (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )

    # Collect summary stats
    summary = {
        "tables": {
            "dim_date": con.execute(f"SELECT COUNT(*) FROM read_parquet('{GOLD_DIM_DATE.as_posix()}')").fetchone()[0],
            "dim_facility": con.execute(f"SELECT COUNT(*) FROM read_parquet('{GOLD_DIM_FACILITY.as_posix()}')").fetchone()[0],
            "dim_geography": con.execute(f"SELECT COUNT(*) FROM read_parquet('{GOLD_DIM_GEOGRAPHY.as_posix()}')").fetchone()[0],
            "dim_business_license": con.execute(f"SELECT COUNT(*) FROM read_parquet('{GOLD_DIM_BUSINESS_LICENSE.as_posix()}')").fetchone()[0],
            "fact_food_inspections": con.execute(f"SELECT COUNT(*) FROM read_parquet('{GOLD_FACT_FOOD_INSPECTIONS.as_posix()}')").fetchone()[0],
            "gold_kpi_monthly": con.execute(f"SELECT COUNT(*) FROM read_parquet('{GOLD_KPI_MONTHLY.as_posix()}')").fetchone()[0],
            "gold_kpi_community_area": con.execute(f"SELECT COUNT(*) FROM read_parquet('{GOLD_KPI_COMMUNITY_AREA.as_posix()}')").fetchone()[0],
            "gold_kpi_facility_risk": con.execute(f"SELECT COUNT(*) FROM read_parquet('{GOLD_KPI_FACILITY_RISK.as_posix()}')").fetchone()[0],
            "gold_kpi_license_status": con.execute(f"SELECT COUNT(*) FROM read_parquet('{GOLD_KPI_LICENSE_STATUS.as_posix()}')").fetchone()[0],
            "gold_kpi_repeat_offenders": con.execute(f"SELECT COUNT(*) FROM read_parquet('{GOLD_KPI_REPEAT_OFFENDERS.as_posix()}')").fetchone()[0],
        },
        "scd2_match_breakdown": {
            r[0]: int(r[1])
            for r in con.execute(
                """
                SELECT license_match_type, COUNT(*) AS cnt
                FROM fact_food_inspections_tbl
                GROUP BY 1
                ORDER BY cnt DESC
                """
            ).fetchall()
        },
        "elapsed_seconds": round(time.perf_counter() - t0, 2),
    }

    con.close()
    return summary


if __name__ == "__main__":
    print(json.dumps(run_silver_to_gold(), indent=2))
