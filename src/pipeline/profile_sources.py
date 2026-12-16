"""Automated source profiling & join-key coverage assessment (Day 4, C6.1 & C6.3).

Profiles the raw Chicago Food Inspections and Business Licenses CSVs using DuckDB
and saves a structured JSON summary plus a Markdown table ready for the proposal.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import duckdb

from src.pipeline.config import (
    DOCS_DIR,
    RAW_BUSINESS_LICENSES,
    RAW_FOOD_INSPECTIONS,
    SOURCE_PROFILE_JSON,
)


def assess_source(con: duckdb.DuckDBPyConnection, path: Path, view_name: str) -> dict:
    """Profile file size, row/column count, date ranges, worst null %, and candidate keys."""
    con.execute(
        f"CREATE OR REPLACE VIEW {view_name} AS "
        f"SELECT * FROM read_csv_auto('{path.as_posix()}', ignore_errors=false)"
    )
    cols = con.execute(f"DESCRIBE {view_name}").fetchall()
    row_count = con.execute(f"SELECT COUNT(*) FROM {view_name}").fetchone()[0]

    agg_exprs = []
    for col_name, *_ in cols:
        safe = col_name.replace('"', '""')
        agg_exprs.append(f'COUNT(DISTINCT "{safe}") AS "d_{safe}"')
        agg_exprs.append(
            f'SUM(CASE WHEN "{safe}" IS NULL THEN 1 ELSE 0 END) AS "n_{safe}"'
        )
    stats = con.execute(f"SELECT {', '.join(agg_exprs)} FROM {view_name}").fetchone()

    distinct = {cols[i][0]: stats[2 * i] for i in range(len(cols))}
    nulls = {cols[i][0]: stats[2 * i + 1] for i in range(len(cols))}

    date_ranges = {}
    for col_name, col_type, *_ in cols:
        if "DATE" in col_name.upper() or "DATE" in col_type.upper() or "TIMESTAMP" in col_type.upper():
            safe = col_name.replace('"', '""')
            if col_type.upper() in ("DATE", "TIMESTAMP"):
                mn, mx = con.execute(
                    f'SELECT MIN("{safe}"), MAX("{safe}") FROM {view_name}'
                ).fetchone()
            else:
                mn, mx = con.execute(
                    f'SELECT MIN(TRY_STRPTIME(CAST("{safe}" AS VARCHAR), \'%m/%d/%Y\')), '
                    f'MAX(TRY_STRPTIME(CAST("{safe}" AS VARCHAR), \'%m/%d/%Y\')) '
                    f'FROM {view_name}'
                ).fetchone()
            if mn is not None and mx is not None:
                date_ranges[col_name] = f"{str(mn)[:10]} -> {str(mx)[:10]}"

    worst_col = max(nulls, key=nulls.get)
    worst_pct = round(100.0 * nulls[worst_col] / row_count, 2) if row_count else 0.0
    candidate_keys = [c for c, d in distinct.items() if d == row_count]

    return {
        "source": path.name,
        "size_mb": round(os.path.getsize(path) / 1e6, 2),
        "rows": int(row_count),
        "columns": len(cols),
        "date_ranges": date_ranges,
        "worst_null_col": worst_col,
        "worst_null_pct": worst_pct,
        "candidate_keys": candidate_keys if candidate_keys else ["composite key needed"],
        "null_counts": {k: int(v) for k, v in nulls.items() if v > 0},
    }


def assess_join_coverage(con: duckdb.DuckDBPyConnection) -> dict:
    """Measure row-level and distinct-key join coverage from Inspections to Business Licenses."""
    res = con.execute(
        """
        WITH fi AS (
            SELECT
                TRY_CAST("License #" AS BIGINT) AS lic_num
            FROM raw_fi
        ),
        bl_keys AS (
            SELECT DISTINCT TRY_CAST("LICENSE NUMBER" AS BIGINT) AS lic_num
            FROM raw_bl
            WHERE TRY_CAST("LICENSE NUMBER" AS BIGINT) IS NOT NULL
        ),
        joined AS (
            SELECT
                fi.lic_num,
                CASE WHEN bl_keys.lic_num IS NOT NULL THEN 1 ELSE 0 END AS is_matched
            FROM fi
            LEFT JOIN bl_keys ON fi.lic_num = bl_keys.lic_num
        )
        SELECT
            COUNT(*) AS total_rows,
            SUM(is_matched) AS matched_rows,
            SUM(CASE WHEN lic_num IS NOT NULL AND lic_num > 0 THEN 1 ELSE 0 END) AS nonzero_rows,
            SUM(CASE WHEN lic_num IS NOT NULL AND lic_num > 0 AND is_matched = 1 THEN 1 ELSE 0 END) AS matched_nonzero_rows,
            COUNT(DISTINCT CASE WHEN lic_num IS NOT NULL AND lic_num > 0 THEN lic_num END) AS distinct_nonzero_keys,
            COUNT(DISTINCT CASE WHEN lic_num IS NOT NULL AND lic_num > 0 AND is_matched = 1 THEN lic_num END) AS matched_nonzero_keys,
            SUM(CASE WHEN lic_num IS NULL THEN 1 ELSE 0 END) AS null_license_rows,
            SUM(CASE WHEN lic_num = 0 THEN 1 ELSE 0 END) AS zero_license_rows
        FROM joined
        """
    ).fetchone()

    top_unmatched = con.execute(
        """
        WITH bl_keys AS (
            SELECT DISTINCT TRY_CAST("LICENSE NUMBER" AS BIGINT) AS lic_num
            FROM raw_bl
            WHERE TRY_CAST("LICENSE NUMBER" AS BIGINT) IS NOT NULL
        )
        SELECT
            COALESCE(CAST(TRY_CAST(fi."License #" AS BIGINT) AS VARCHAR), 'NULL') AS lic_key,
            COALESCE(fi."Facility Type", 'NULL') AS facility_type,
            COUNT(*) AS cnt
        FROM raw_fi fi
        LEFT JOIN bl_keys b ON TRY_CAST(fi."License #" AS BIGINT) = b.lic_num
        WHERE b.lic_num IS NULL
        GROUP BY 1, 2
        ORDER BY cnt DESC
        LIMIT 8
        """
    ).fetchall()

    (
        total_rows,
        matched_rows,
        nonzero_rows,
        matched_nonzero_rows,
        distinct_nonzero_keys,
        matched_nonzero_keys,
        null_license_rows,
        zero_license_rows,
    ) = res

    return {
        "total_inspection_rows": int(total_rows),
        "matched_all_rows": int(matched_rows),
        "all_row_coverage_pct": round(100.0 * matched_rows / total_rows, 2),
        "nonzero_license_rows": int(nonzero_rows),
        "matched_nonzero_rows": int(matched_nonzero_rows),
        "nonzero_row_coverage_pct": round(100.0 * matched_nonzero_rows / nonzero_rows, 2),
        "distinct_nonzero_keys": int(distinct_nonzero_keys),
        "matched_nonzero_keys": int(matched_nonzero_keys),
        "distinct_key_coverage_pct": round(
            100.0 * matched_nonzero_keys / distinct_nonzero_keys, 2
        ),
        "null_license_rows": int(null_license_rows),
        "zero_license_rows": int(zero_license_rows),
        "top_unmatched_examples": [
            {"license_key": r[0], "facility_type": r[1], "row_count": int(r[2])}
            for r in top_unmatched
        ],
    }


def run_profile() -> dict:
    """Execute full source profiling and save JSON summary."""
    con = duckdb.connect()
    fi_profile = assess_source(con, RAW_FOOD_INSPECTIONS, "raw_fi")
    bl_profile = assess_source(con, RAW_BUSINESS_LICENSES, "raw_bl")
    join_cov = assess_join_coverage(con)

    # Also measure naive fan-out multiplier to motivate SCD Type 2
    fanout = con.execute(
        """
        WITH bl_counts AS (
            SELECT TRY_CAST("LICENSE NUMBER" AS BIGINT) AS lic_num, COUNT(*) AS versions
            FROM raw_bl
            WHERE TRY_CAST("LICENSE NUMBER" AS BIGINT) IS NOT NULL
            GROUP BY 1
        )
        SELECT
            COUNT(*) AS distinct_bl_licenses,
            SUM(versions) AS total_bl_rows,
            ROUND(AVG(versions), 2) AS avg_versions_per_license,
            MAX(versions) AS max_versions_per_license,
            SUM(CASE WHEN versions > 1 THEN 1 ELSE 0 END) AS licenses_with_multiple_terms
        FROM bl_counts
        """
    ).fetchone()

    naive_join_rows = con.execute(
        """
        SELECT COUNT(*)
        FROM raw_fi fi
        INNER JOIN raw_bl bl
            ON TRY_CAST(fi."License #" AS BIGINT) = TRY_CAST(bl."LICENSE NUMBER" AS BIGINT)
        """
    ).fetchone()[0]

    con.close()

    result = {
        "sources": [fi_profile, bl_profile],
        "join_coverage": join_cov,
        "fanout_risk": {
            "distinct_business_licenses": int(fanout[0]),
            "total_business_license_rows": int(fanout[1]),
            "avg_terms_per_license": float(fanout[2]),
            "max_terms_per_license": int(fanout[3]),
            "licenses_with_multiple_terms": int(fanout[4]),
            "naive_inner_join_rows": int(naive_join_rows),
            "fanout_multiplier": round(
                naive_join_rows / join_cov["matched_all_rows"], 2
            ),
        },
    }

    DOCS_DIR.mkdir(parents=True, exist_ok=True)
    SOURCE_PROFILE_JSON.write_text(json.dumps(result, indent=2))
    return result


if __name__ == "__main__":
    summary = run_profile()
    print(json.dumps(summary, indent=2))
