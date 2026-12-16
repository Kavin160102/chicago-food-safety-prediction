"""Single end-to-end entry point for the Chicago Food Safety & Licensing pipeline.

Usage:
    python -m src.pipeline.run                               # Local Bronze -> Silver/Quarantine -> Gold + Looker CSVs
    python -m src.pipeline.run --profile                     # Also refresh raw source profiling JSON
    python -m src.pipeline.run --s3-bucket <bucket-name>     # Also sync all Medallion layers to AWS S3 via DuckDB httpfs
"""

from __future__ import annotations

import argparse
import os
import time

from src.pipeline.bronze_to_silver import run_bronze_to_silver
from src.pipeline.export_looker_csvs import run_looker_export
from src.pipeline.ingest_bronze import run_bronze_ingestion
from src.pipeline.profile_sources import run_profile
from src.pipeline.s3_sync import sync_medallion_to_s3, verify_s3_gold_layer
from src.pipeline.silver_to_gold import run_silver_to_gold


def run_all(
    include_profile: bool = False,
    s3_bucket: str | None = None,
    s3_prefix: str = "",
    s3_region: str | None = None,
    verify_s3: bool = False,
) -> dict:
    """Execute the full Medallion pipeline from a clean environment."""
    t_start = time.perf_counter()
    results: dict = {}
    total_steps = 5 if s3_bucket else 4

    if include_profile:
        print(f"[0/{total_steps}] Profiling raw CSV sources and join-key coverage...")
        results["profile"] = run_profile()

    print(f"[1/{total_steps}] Ingesting raw CSVs into Bronze Parquet (immutable, ZSTD)...")
    bronze = run_bronze_ingestion()
    results["bronze"] = bronze
    for ds in bronze["datasets"]:
        print(
            f"      - {ds['dataset']}: {ds['row_count']:,} rows | "
            f"{ds['raw_csv_mb']} MB CSV -> {ds['bronze_parquet_mb']} MB Parquet "
            f"({ds['compression_ratio']}x compression, {ds['elapsed_seconds']}s)"
        )

    print(f"[2/{total_steps}] Validating Bronze -> Silver & Quarantine + generating Quality Report...")
    silver = run_bronze_to_silver()
    results["silver"] = silver
    for ds in silver["datasets"]:
        print(
            f"      - {ds['dataset']}: {ds['silver_rows']:,} passed, "
            f"{ds['quarantined_rows']:,} quarantined ({ds['pass_rate_pct']:.2f}% pass, "
            f"reconciled={ds['reconciliation_exact']}, {ds['elapsed_seconds']}s)"
        )

    print(f"[3/{total_steps}] Building Gold Star Schema (SCD Type 2) & BI-ready KPI Marts...")
    gold = run_silver_to_gold()
    results["gold"] = gold
    print(
        f"      - fact_food_inspections: {gold['tables']['fact_food_inspections']:,} rows "
        f"| dim_business_license (SCD2): {gold['tables']['dim_business_license']:,} versions "
        f"| 5 Gold KPI marts ({gold['elapsed_seconds']}s)"
    )

    print(f"[4/{total_steps}] Exporting Looker Studio (Google Data Studio) Gold CSVs...")
    looker = run_looker_export()
    results["looker_export"] = looker
    for f in looker["files"]:
        print(f"      - {f['file']}: {f['rows']:,} rows ({f['size_mb']} MB)")

    if s3_bucket:
        print(f"[5/{total_steps}] Syncing Medallion Parquet & Looker CSVs to s3://{s3_bucket}...")
        s3_res = sync_medallion_to_s3(s3_bucket, prefix=s3_prefix, region=s3_region)
        results["s3_sync"] = s3_res
        print(
            f"      - Uploaded {s3_res['uploaded_count']} files to s3://{s3_bucket} "
            f"({s3_res['elapsed_seconds']}s)"
        )
        if verify_s3:
            check = verify_s3_gold_layer(s3_bucket, prefix=s3_prefix, region=s3_region)
            results["s3_verify"] = check
            print(
                f"      - Verified S3 Gold Fact: {check['total_inspections']:,} rows | "
                f"{check['fail_rate_pct']:.2f}% fail rate"
            )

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
    parser.add_argument(
        "--s3-bucket",
        default=None,
        help="Optional AWS S3 bucket name to mirror Medallion Parquet & Looker CSVs via DuckDB httpfs.",
    )
    parser.add_argument(
        "--s3-prefix",
        default=os.getenv("S3_PREFIX", ""),
        help="Optional key prefix inside the S3 bucket (e.g. 'chicago-food-safety').",
    )
    parser.add_argument(
        "--s3-region",
        default=os.getenv("AWS_DEFAULT_REGION"),
        help="Optional AWS region override (defaults to AWS_DEFAULT_REGION / AWS CLI profile).",
    )
    parser.add_argument(
        "--verify-s3",
        action="store_true",
        help="Run a direct DuckDB SQL verification query on S3 Gold Parquet after syncing.",
    )
    args = parser.parse_args()
    run_all(
        include_profile=args.profile,
        s3_bucket=args.s3_bucket,
        s3_prefix=args.s3_prefix,
        s3_region=args.s3_region,
        verify_s3=args.verify_s3,
    )


if __name__ == "__main__":
    main()
