"""AWS S3 Lakehouse integration powered by DuckDB's built-in `httpfs` extension.

Supports:
  1. Mirroring local Medallion layers (Bronze, Silver, Quarantine, Gold Parquet +
     Looker Studio CSVs) directly to `s3://<bucket>/<prefix>{bronze,silver,quarantine,gold}/`.
  2. Verifying remote S3 Gold Parquet readability via direct DuckDB SQL over S3.
  3. Reading raw CSVs directly from `s3://<bucket>/<prefix>raw/` when desired.

Security:
  Uses standard AWS credential chain (`~/.aws/credentials`, IAM role, or environment
  variables `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_DEFAULT_REGION`).
  Credentials are NEVER hardcoded or stored in the repository.
"""

from __future__ import annotations

import argparse
import os
import time
from pathlib import Path

import duckdb

from src.pipeline.config import (
    BRONZE_DIR,
    GOLD_DIR,
    LOOKER_EXPORT_DIR,
    QUARANTINE_DIR,
    SILVER_DIR,
)


def build_s3_uri(bucket: str, key: str, prefix: str = "") -> str:
    """Build a normalized `s3://bucket/prefix/key` URI without duplicate slashes."""
    clean_bucket = bucket.strip().removeprefix("s3://").strip("/")
    clean_prefix = prefix.strip("/")
    clean_key = key.lstrip("/")
    if not clean_bucket:
        raise ValueError("S3 bucket name must be non-empty.")
    if clean_prefix:
        return f"s3://{clean_bucket}/{clean_prefix}/{clean_key}"
    return f"s3://{clean_bucket}/{clean_key}"


def configure_s3_connection(
    con: duckdb.DuckDBPyConnection, region: str | None = None
) -> None:
    """Install/load DuckDB httpfs and register S3 credentials from env or AWS CLI profile."""
    con.execute("INSTALL httpfs;")
    con.execute("LOAD httpfs;")

    eff_region = region or os.getenv("AWS_DEFAULT_REGION") or os.getenv("AWS_REGION")
    access_key = os.getenv("AWS_ACCESS_KEY_ID")
    secret_key = os.getenv("AWS_SECRET_ACCESS_KEY")
    session_token = os.getenv("AWS_SESSION_TOKEN")

    if access_key and secret_key:
        opts = [
            "TYPE S3",
            f"KEY_ID '{access_key}'",
            f"SECRET '{secret_key}'",
        ]
        if eff_region:
            opts.append(f"REGION '{eff_region}'")
        if session_token:
            opts.append(f"SESSION_TOKEN '{session_token}'")
        con.execute(f"CREATE OR REPLACE SECRET s3_env ({', '.join(opts)});")
    else:
        # Falls back to standard AWS SDK credential chain (~/.aws/credentials, IAM role, SSO)
        opts = ["TYPE S3", "PROVIDER CREDENTIAL_CHAIN"]
        if eff_region:
            opts.append(f"REGION '{eff_region}'")
        con.execute(f"CREATE OR REPLACE SECRET s3_chain ({', '.join(opts)});")


def _iter_medallion_artifacts() -> list[tuple[Path, str]]:
    """Return `(local_path, relative_s3_key)` pairs for all Medallion Parquet & Looker CSVs."""
    artifacts: list[tuple[Path, str]] = []
    layer_dirs = [
        ("bronze", BRONZE_DIR, "*.parquet"),
        ("silver", SILVER_DIR, "*.parquet"),
        ("quarantine", QUARANTINE_DIR, "*.parquet"),
        ("gold", GOLD_DIR, "*.parquet"),
        ("gold/looker_studio", LOOKER_EXPORT_DIR, "*.csv"),
    ]
    for s3_layer, local_dir, pattern in layer_dirs:
        if not local_dir.exists():
            continue
        for file_path in sorted(local_dir.glob(pattern)):
            artifacts.append((file_path, f"{s3_layer}/{file_path.name}"))
    return artifacts


def sync_medallion_to_s3(
    bucket: str, prefix: str = "", region: str | None = None
) -> dict:
    """Mirror all local Medallion Parquet and Looker Studio CSV outputs to AWS S3."""
    t0 = time.perf_counter()
    con = duckdb.connect()
    configure_s3_connection(con, region=region)

    uploaded = []
    for local_path, rel_key in _iter_medallion_artifacts():
        s3_uri = build_s3_uri(bucket, rel_key, prefix=prefix)
        if local_path.suffix == ".parquet":
            con.execute(
                f"""
                COPY (SELECT * FROM read_parquet('{local_path.as_posix()}'))
                TO '{s3_uri}' (FORMAT PARQUET, COMPRESSION ZSTD)
                """
            )
        else:
            con.execute(
                f"""
                COPY (SELECT * FROM read_csv_auto('{local_path.as_posix()}'))
                TO '{s3_uri}' (HEADER, DELIMITER ',')
                """
            )
        uploaded.append({"local": local_path.name, "s3_uri": s3_uri})

    con.close()
    return {
        "bucket": bucket,
        "prefix": prefix,
        "uploaded_count": len(uploaded),
        "files": uploaded,
        "elapsed_seconds": round(time.perf_counter() - t0, 2),
    }


def verify_s3_gold_layer(
    bucket: str, prefix: str = "", region: str | None = None
) -> dict:
    """Run a direct serverless SQL check on Gold Parquet stored in AWS S3."""
    con = duckdb.connect()
    configure_s3_connection(con, region=region)

    fact_uri = build_s3_uri(bucket, "gold/fact_food_inspections.parquet", prefix=prefix)
    row = con.execute(
        f"""
        SELECT
            COUNT(*) AS total_inspections,
            SUM(is_completed_inspection) AS completed_inspections,
            SUM(is_fail) AS fail_count,
            ROUND(100.0 * SUM(is_fail) / NULLIF(SUM(is_completed_inspection), 0), 2) AS fail_rate_pct
        FROM read_parquet('{fact_uri}')
        """
    ).fetchone()
    con.close()

    return {
        "fact_s3_uri": fact_uri,
        "total_inspections": int(row[0]),
        "completed_inspections": int(row[1]),
        "fail_count": int(row[2]),
        "fail_rate_pct": float(row[3]),
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Sync Medallion Parquet & Looker CSV layers to AWS S3 via DuckDB httpfs."
    )
    parser.add_argument(
        "--bucket",
        default=os.getenv("S3_BUCKET", ""),
        help="Target AWS S3 bucket name (or set S3_BUCKET env var).",
    )
    parser.add_argument(
        "--prefix",
        default=os.getenv("S3_PREFIX", ""),
        help="Optional S3 key prefix (e.g. 'chicago-food-safety').",
    )
    parser.add_argument(
        "--region",
        default=os.getenv("AWS_DEFAULT_REGION"),
        help="AWS region (e.g. eu-central-1, us-east-1).",
    )
    parser.add_argument(
        "--verify-only",
        action="store_true",
        help="Skip upload and run a direct DuckDB SQL verification query on S3 Gold Parquet.",
    )
    args = parser.parse_args()

    if not args.bucket:
        raise SystemExit("Error: provide --bucket <name> or set S3_BUCKET in your environment.")

    if not args.verify_only:
        res = sync_medallion_to_s3(args.bucket, prefix=args.prefix, region=args.region)
        print(f"Synced {res['uploaded_count']} Medallion files to s3://{args.bucket} in {res['elapsed_seconds']}s.")

    check = verify_s3_gold_layer(args.bucket, prefix=args.prefix, region=args.region)
    print(
        f"Verified S3 Gold Fact ({check['fact_s3_uri']}): "
        f"{check['total_inspections']:,} inspections | "
        f"{check['completed_inspections']:,} completed | "
        f"{check['fail_rate_pct']:.2f}% fail rate."
    )


if __name__ == "__main__":
    main()
