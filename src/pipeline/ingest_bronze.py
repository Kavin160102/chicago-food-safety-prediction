"""Bronze layer ingestion: raw CSVs -> immutable ZSTD Parquet + manifest.

Reads raw source CSVs with all_varchar=true (schema-on-read) so zero silent type
coercion happens in Bronze, preserving source records verbatim while gaining
columnar compression (Day 2 Part 4 & Day 4 Part 2).
"""

from __future__ import annotations

import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb

from src.pipeline.config import (
    BRONZE_BUSINESS_LICENSES,
    BRONZE_DIR,
    BRONZE_FOOD_INSPECTIONS,
    BRONZE_MANIFEST,
    RAW_BUSINESS_LICENSES,
    RAW_FOOD_INSPECTIONS,
)


def _ingest_one(
    con: duckdb.DuckDBPyConnection, src_csv: Path, dst_parquet: Path, dataset_name: str
) -> dict:
    t0 = time.perf_counter()
    con.execute(
        f"""
        COPY (
            SELECT
                *,
                '{src_csv.name}' AS _source_file,
                CURRENT_TIMESTAMP AS _ingested_at_utc
            FROM read_csv_auto(
                '{src_csv.as_posix()}',
                all_varchar=true,
                ignore_errors=false
            )
        )
        TO '{dst_parquet.as_posix()}'
        (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )
    elapsed = round(time.perf_counter() - t0, 2)

    row_count = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{dst_parquet.as_posix()}')"
    ).fetchone()[0]
    col_count = len(
        con.execute(
            f"DESCRIBE SELECT * FROM read_parquet('{dst_parquet.as_posix()}')"
        ).fetchall()
    )
    csv_mb = round(os.path.getsize(src_csv) / 1e6, 2)
    pq_mb = round(os.path.getsize(dst_parquet) / 1e6, 2)

    return {
        "dataset": dataset_name,
        "source_csv": src_csv.name,
        "bronze_parquet": dst_parquet.name,
        "row_count": int(row_count),
        "column_count_with_meta": int(col_count),
        "raw_csv_mb": csv_mb,
        "bronze_parquet_mb": pq_mb,
        "compression_ratio": round(csv_mb / pq_mb, 2) if pq_mb > 0 else None,
        "elapsed_seconds": elapsed,
    }


def run_bronze_ingestion() -> dict:
    """Ingest both raw CSV files into the immutable Bronze layer."""
    BRONZE_DIR.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()

    datasets = [
        _ingest_one(con, RAW_FOOD_INSPECTIONS, BRONZE_FOOD_INSPECTIONS, "food_inspections"),
        _ingest_one(con, RAW_BUSINESS_LICENSES, BRONZE_BUSINESS_LICENSES, "business_licenses"),
    ]
    con.close()

    manifest = {
        "ingested_at_utc": datetime.now(timezone.utc).isoformat(),
        "datasets": datasets,
    }
    BRONZE_MANIFEST.write_text(json.dumps(manifest, indent=2))
    return manifest


if __name__ == "__main__":
    result = run_bronze_ingestion()
    print(json.dumps(result, indent=2))
