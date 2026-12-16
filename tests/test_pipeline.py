"""Automated data quality, reconciliation, star schema & semantic KPI tests."""

from __future__ import annotations

import json

import duckdb
import pytest

from src.pipeline.config import (
    BRONZE_BUSINESS_LICENSES,
    BRONZE_FOOD_INSPECTIONS,
    BRONZE_MANIFEST,
    DATA_QUALITY_REPORT_MD,
    GOLD_DIM_BUSINESS_LICENSE,
    GOLD_DIM_DATE,
    GOLD_DIM_FACILITY,
    GOLD_DIM_GEOGRAPHY,
    GOLD_FACT_FOOD_INSPECTIONS,
    GOLD_KPI_COMMUNITY_AREA,
    GOLD_KPI_FACILITY_RISK,
    GOLD_KPI_LICENSE_STATUS,
    GOLD_KPI_MONTHLY,
    GOLD_KPI_REPEAT_OFFENDERS,
    LOOKER_COMMUNITY_MAP_CSV,
    LOOKER_MAIN_CUBE_CSV,
    LOOKER_PROCESS_CSV,
    LOOKER_REPEAT_OFFENDERS_CSV,
    QUALITY_METRICS_JSON,
    QUARANTINE_BUSINESS_LICENSES,
    QUARANTINE_FOOD_INSPECTIONS,
    SILVER_BUSINESS_LICENSES,
    SILVER_FOOD_INSPECTIONS,
)


@pytest.fixture(scope="module")
def con():
    c = duckdb.connect()
    yield c
    c.close()


def test_bronze_artifacts_and_compression():
    assert BRONZE_FOOD_INSPECTIONS.exists()
    assert BRONZE_BUSINESS_LICENSES.exists()
    assert BRONZE_MANIFEST.exists()

    manifest = json.loads(BRONZE_MANIFEST.read_text())
    assert len(manifest["datasets"]) == 2
    for ds in manifest["datasets"]:
        assert ds["row_count"] > 0
        assert ds["compression_ratio"] > 3.0, "Parquet ZSTD should compress CSV >3x"


def test_exact_row_reconciliation(con):
    metrics = json.loads(QUALITY_METRICS_JSON.read_text())
    for ds in metrics["datasets"]:
        assert ds["reconciliation_exact"] is True
        assert (
            ds["bronze_rows"]
            == ds["silver_rows"] + ds["quarantined_rows"] + ds["duplicates_removed"]
        )

    # Cross-check directly against Parquet files
    fi_b = con.execute(f"SELECT COUNT(*) FROM read_parquet('{BRONZE_FOOD_INSPECTIONS.as_posix()}')").fetchone()[0]
    fi_s = con.execute(f"SELECT COUNT(*) FROM read_parquet('{SILVER_FOOD_INSPECTIONS.as_posix()}')").fetchone()[0]
    fi_q = con.execute(f"SELECT COUNT(*) FROM read_parquet('{QUARANTINE_FOOD_INSPECTIONS.as_posix()}')").fetchone()[0]
    assert fi_b == fi_s + fi_q

    bl_b = con.execute(f"SELECT COUNT(*) FROM read_parquet('{BRONZE_BUSINESS_LICENSES.as_posix()}')").fetchone()[0]
    bl_s = con.execute(f"SELECT COUNT(*) FROM read_parquet('{SILVER_BUSINESS_LICENSES.as_posix()}')").fetchone()[0]
    bl_q = con.execute(f"SELECT COUNT(*) FROM read_parquet('{QUARANTINE_BUSINESS_LICENSES.as_posix()}')").fetchone()[0]
    assert bl_b == bl_s + bl_q


def test_quarantine_rows_always_have_reasons(con):
    for q_path in (QUARANTINE_FOOD_INSPECTIONS, QUARANTINE_BUSINESS_LICENSES):
        bad = con.execute(
            f"""
            SELECT COUNT(*)
            FROM read_parquet('{q_path.as_posix()}')
            WHERE LEN(failed_rules) = 0 OR failed_rules_text IS NULL OR LENGTH(failed_rules_text) = 0
            """
        ).fetchone()[0]
        assert bad == 0


def test_silver_business_licenses_dates_valid(con):
    bad_dates = con.execute(
        f"""
        SELECT COUNT(*)
        FROM read_parquet('{SILVER_BUSINESS_LICENSES.as_posix()}')
        WHERE term_start_date IS NULL
           OR term_expiration_date IS NULL
           OR term_expiration_date < term_start_date
           OR term_start_date < DATE '1990-01-01'
           OR term_expiration_date > DATE '2035-01-01'
        """
    ).fetchone()[0]
    assert bad_dates == 0


def test_fact_grain_zero_fanout_and_unique_pk(con):
    silver_n = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{SILVER_FOOD_INSPECTIONS.as_posix()}')"
    ).fetchone()[0]
    fact_n, fact_distinct = con.execute(
        f"""
        SELECT COUNT(*), COUNT(DISTINCT inspection_id)
        FROM read_parquet('{GOLD_FACT_FOOD_INSPECTIONS.as_posix()}')
        """
    ).fetchone()
    assert fact_n == silver_n, "SCD2 join must produce zero fan-out"
    assert fact_n == fact_distinct, "fact_food_inspections must have unique inspection_id grain"


def test_scd2_dim_business_license_invariants(con):
    bl_path = GOLD_DIM_BUSINESS_LICENSE.as_posix()

    # 1. Sentinel row (-1) exists for unmatched/exempt inspections
    sentinel = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{bl_path}') WHERE license_sk = -1"
    ).fetchone()[0]
    assert sentinel == 1

    # 2. Unique surrogate key
    total_rows, distinct_sk = con.execute(
        f"SELECT COUNT(*), COUNT(DISTINCT license_sk) FROM read_parquet('{bl_path}')"
    ).fetchone()
    assert total_rows == distinct_sk

    # 3. Every valid interval satisfies scd_valid_from <= scd_valid_to
    invalid_intervals = con.execute(
        f"""
        SELECT COUNT(*)
        FROM read_parquet('{bl_path}')
        WHERE scd_valid_from > scd_valid_to
        """
    ).fetchone()[0]
    assert invalid_intervals == 0

    # 4. Zero overlapping intervals per license_number
    overlaps = con.execute(
        f"""
        WITH ordered AS (
            SELECT
                license_number,
                scd_valid_from,
                scd_valid_to,
                LEAD(scd_valid_from) OVER (
                    PARTITION BY license_number ORDER BY version_number
                ) AS next_from
            FROM read_parquet('{bl_path}')
            WHERE license_sk > 0
        )
        SELECT COUNT(*)
        FROM ordered
        WHERE next_from IS NOT NULL AND scd_valid_to >= next_from
        """
    ).fetchone()[0]
    assert overlaps == 0

    # 5. Exactly one is_current = TRUE row per distinct license_number
    bad_current = con.execute(
        f"""
        SELECT COUNT(*)
        FROM (
            SELECT license_number, SUM(CASE WHEN is_current THEN 1 ELSE 0 END) AS curr_cnt
            FROM read_parquet('{bl_path}')
            WHERE license_sk > 0
            GROUP BY license_number
            HAVING curr_cnt != 1
        )
        """
    ).fetchone()[0]
    assert bad_current == 0


def test_star_schema_referential_integrity(con):
    f = GOLD_FACT_FOOD_INSPECTIONS.as_posix()
    checks = [
        ("date_key", GOLD_DIM_DATE.as_posix()),
        ("license_sk", GOLD_DIM_BUSINESS_LICENSE.as_posix()),
        ("geography_sk", GOLD_DIM_GEOGRAPHY.as_posix()),
        ("facility_sk", GOLD_DIM_FACILITY.as_posix()),
    ]
    for key_col, dim_path in checks:
        orphans = con.execute(
            f"""
            SELECT COUNT(*)
            FROM read_parquet('{f}') fact
            LEFT JOIN read_parquet('{dim_path}') dim
                ON fact.{key_col} = dim.{key_col}
            WHERE fact.{key_col} IS NULL OR dim.{key_col} IS NULL
            """
        ).fetchone()[0]
        assert orphans == 0, f"Found {orphans} orphan/null keys for {key_col}"


def test_gold_kpi_marts_reconcile_and_use_sum_over_sum(con):
    f = GOLD_FACT_FOOD_INSPECTIONS.as_posix()
    fact_tot, fact_comp, fact_fails = con.execute(
        f"""
        SELECT COUNT(*), SUM(is_completed_inspection), SUM(is_fail)
        FROM read_parquet('{f}')
        """
    ).fetchone()

    for mart_path in (GOLD_KPI_MONTHLY, GOLD_KPI_FACILITY_RISK, GOLD_KPI_LICENSE_STATUS):
        m_tot, m_comp, m_fails = con.execute(
            f"""
            SELECT SUM(total_inspections), SUM(completed_inspections), SUM(fail_count)
            FROM read_parquet('{mart_path.as_posix()}')
            """
        ).fetchone()
        assert (m_tot, m_comp, m_fails) == (fact_tot, fact_comp, fact_fails)

        # Verify stored fail_rate_pct matches exact SUM/SUM formula on every row
        bad_ratio = con.execute(
            f"""
            SELECT COUNT(*)
            FROM read_parquet('{mart_path.as_posix()}')
            WHERE completed_inspections > 0
              AND ABS(fail_rate_pct - ROUND(100.0 * fail_count / completed_inspections, 2)) > 0.01
            """
        ).fetchone()[0]
        assert bad_ratio == 0

    # Verify all 77 Chicago community areas are present
    ca_count = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{GOLD_KPI_COMMUNITY_AREA.as_posix()}')"
    ).fetchone()[0]
    assert ca_count == 77

    # Repeat offenders mart populated
    ro_count = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{GOLD_KPI_REPEAT_OFFENDERS.as_posix()}')"
    ).fetchone()[0]
    assert ro_count > 40000


def test_quality_report_generated():
    assert DATA_QUALITY_REPORT_MD.exists()
    content = DATA_QUALITY_REPORT_MD.read_text()
    assert "**PASS**" in content
    assert "food_inspections" in content
    assert "business_licenses" in content


def test_looker_studio_gold_exports_reconcile(con):
    for p in (
        LOOKER_MAIN_CUBE_CSV,
        LOOKER_COMMUNITY_MAP_CSV,
        LOOKER_REPEAT_OFFENDERS_CSV,
        LOOKER_PROCESS_CSV,
    ):
        assert p.exists(), f"Missing Looker Studio CSV export: {p}"

    # Main Looker BI cube and Process CSV must both reconcile 100% with fact_food_inspections
    fact_sums = con.execute(
        f"""
        SELECT COUNT(*), SUM(is_completed_inspection), SUM(is_fail), SUM(violation_count)
        FROM read_parquet('{GOLD_FACT_FOOD_INSPECTIONS.as_posix()}')
        """
    ).fetchone()
    for csv_path in (LOOKER_MAIN_CUBE_CSV, LOOKER_PROCESS_CSV):
        sums = con.execute(
            f"""
            SELECT SUM(total_inspections), SUM(completed_inspections), SUM(fail_count), SUM(total_violations)
            FROM read_csv_auto('{csv_path.as_posix()}')
            """
        ).fetchone()
        assert sums == fact_sums

    # Community map CSV must have all 77 areas with valid Chicago lat,lon strings (41.x or 42.x)
    ca_rows, valid_geo = con.execute(
        f"""
        SELECT COUNT(*), SUM(CASE WHEN geo_lat_lon LIKE '41.%,-87.%' OR geo_lat_lon LIKE '42.%,-87.%' THEN 1 ELSE 0 END)
        FROM read_csv_auto('{LOOKER_COMMUNITY_MAP_CSV.as_posix()}')
        """
    ).fetchone()
    assert ca_rows == 77
    assert valid_geo == 77

    # Top repeat offenders watchlist has 1,000 rows
    ro_rows = con.execute(
        f"SELECT COUNT(*) FROM read_csv_auto('{LOOKER_REPEAT_OFFENDERS_CSV.as_posix()}')"
    ).fetchone()[0]
    assert ro_rows == 1000


def test_s3_uri_builder_and_security_hygiene():
    from src.pipeline.config import DOCS_DIR, PROJECT_ROOT
    from src.pipeline.s3_sync import build_s3_uri

    assert (
        build_s3_uri("my-bucket", "gold/fact_food_inspections.parquet")
        == "s3://my-bucket/gold/fact_food_inspections.parquet"
    )
    assert (
        build_s3_uri("s3://my-bucket/", "/gold/fact.parquet", prefix="/chicago/")
        == "s3://my-bucket/chicago/gold/fact.parquet"
    )
    with pytest.raises(ValueError):
        build_s3_uri("   ", "gold/fact.parquet")

    # Verify AWS credentials are blocked from Git and documentation artifacts exist
    gitignore = (PROJECT_ROOT / ".gitignore").read_text()
    assert ".env" in gitignore
    assert (PROJECT_ROOT / ".env.example").exists()
    assert (DOCS_DIR / "adr" / "0004-aws-s3-lakehouse-storage.md").exists()
    assert (PROJECT_ROOT / "dashboard" / "README.md").exists()
