"""Single end-to-end entry point for the Chicago Food Safety & Licensing pipeline.

Usage:
    python -m src.pipeline.run              # Bronze -> Silver/Quarantine -> Gold
    python -m src.pipeline.run --profile    # Also re-run raw source profiling JSON
"""

from __future__ import annotations

import argparse
import time

from src.pipeline.bronze_to_silver import run_bronze_to_silver
from src.pipeline.export_looker_csvs import run_looker_export
from src.pipeline.ingest_bronze import run_bronze_ingestion
from src.pipeline.profile_sources import run_profile
from src.pipeline.silver_to_gold import run_silver_to_gold


def run_all(include_profile: bool = False) -> dict:
    """Execute the full Medallion pipeline from a clean environment."""
    t_start = time.perf_counter()
    results: dict = {}

    if include_profile:
        print("[0/4] Profiling raw CSV sources and join-key coverage...")
        results["profile"] = run_profile()

    print("[1/4] Ingesting raw CSVs into Bronze Parquet (immutable, ZSTD)...")
    bronze = run_bronze_ingestion()
    results["bronze"] = bronze
    for ds in bronze["datasets"]:
        print(
            f"      - {ds['dataset']}: {ds['row_count']:,} rows | "
            f"{ds['raw_csv_mb']} MB CSV -> {ds['bronze_parquet_mb']} MB Parquet "
            f"({ds['compression_ratio']}x compression, {ds['elapsed_seconds']}s)"
        )

    print("[2/4] Validating Bronze -> Silver & Quarantine + generating Quality Report...")
    silver = run_bronze_to_silver()
    results["silver"] = silver
    for ds in silver["datasets"]:
        print(
            f"      - {ds['dataset']}: {ds['silver_rows']:,} passed, "
            f"{ds['quarantined_rows']:,} quarantined ({ds['pass_rate_pct']:.2f}% pass, "
            f"reconciled={ds['reconciliation_exact']}, {ds['elapsed_seconds']}s)"
        )

    print("[3/4] Building Gold Star Schema (SCD Type 2) & BI-ready KPI Marts...")
    gold = run_silver_to_gold()
    results["gold"] = gold
    print(
        f"      - fact_food_inspections: {gold['tables']['fact_food_inspections']:,} rows "
        f"| dim_business_license (SCD2): {gold['tables']['dim_business_license']:,} versions "
        f"| 5 Gold KPI marts ({gold['elapsed_seconds']}s)"
    )

    print("[4/4] Exporting Looker Studio (Google Data Studio) Gold CSVs...")
    looker = run_looker_export()
    results["looker_export"] = looker
    for f in looker["files"]:
        print(f"      - {f['file']}: {f['rows']:,} rows ({f['size_mb']} MB)")

    total_elapsed = round(time.perf_counter() - t_start, 2)
    results["total_elapsed_seconds"] = total_elapsed
    print(f"\nPipeline completed successfully in {total_elapsed:.2f}s.")
    return results


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run the Chicago Food Safety & Licensing Medallion pipeline."
    )
    parser.add_argument(
        "--profile",
        action="store_true",
        help="Also refresh docs/source_profile.json from raw CSVs before Bronze ingestion.",
    )
    args = parser.parse_args()
    run_all(include_profile=args.profile)


if __name__ == "__main__":
    main()
