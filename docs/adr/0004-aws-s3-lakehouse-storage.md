# ADR 0004: Adopt AWS S3 Object Storage with DuckDB `httpfs` for Cloud Lakehouse Storage

## Status
Accepted (2026-12-16)

## Context
To demonstrate modern cloud data engineering practices (Days 5–6: *Cloud Storage & Lakehouse Architecture*), the raw and Medallion datasets are stored in **Amazon S3**. We needed a lightweight, reproducible, low-cost way to connect our DuckDB Medallion pipeline (`Bronze → Silver/Quarantine → Gold`) to AWS S3 without incurring always-on cloud data warehouse costs or introducing vendor lock-in.

## Options Considered
1. **Managed Cloud Data Warehouse (Amazon Redshift / Snowflake):** Industry-standard at enterprise scale, but adds cluster provisioning overhead, idle billing risk for a solo student portfolio, and proprietary storage format lock-in.
2. **AWS Glue / EMR Spark Cluster:** Useful for multi-terabyte workloads, but unnecessary overhead for 881 MB raw CSV / 139 MB Bronze Parquet (violates Day 3 COST principle & Day 4 §6.4).
3. **AWS S3 Object Storage + DuckDB `httpfs` over Open ZSTD Parquet (Chosen):** Decouples durable cloud object storage (S3) from stateless analytical compute (DuckDB) using open Parquet files organized by Medallion prefix (`s3://<bucket>/{bronze,silver,quarantine,gold}/`).

## Decision
Use **AWS S3** as the durable cloud object store integrated via `src/pipeline/s3_sync.py` and optional CLI flags on `src/pipeline/run.py` (`--s3-bucket`, `--s3-prefix`, `--s3-region`, `--verify-s3`):
* Authenticate exclusively via the standard AWS SDK credential chain (`~/.aws/credentials`, IAM role, or environment variables) — never hardcoded credentials.
* Keep S3 buckets private (`Block all public access = ON`) and exclude `.env` and credential files via `.gitignore` (committing only `.env.example`).
* Preserve local-first offline reproducibility: running `python -m src.pipeline.run` without `--s3-bucket` remains 100% functional locally with zero cloud dependency.

## Consequences
* **Positive:**
  * Demonstrates clean **separation of storage and compute** (Lakehouse pattern) at virtually \$0 cost.
  * Open ZSTD Parquet files in `s3://<bucket>/gold/` remain immediately queryable by **DuckDB `httpfs`**, **Amazon Athena**, **Apache Spark**, or **Databricks** without rewriting data.
  * Direct S3 SQL verification (`verify_s3_gold_layer`) confirms remote Gold integrity (`319,695` rows, `22.42%` fail rate) straight from cloud object storage.
* **Negative / Trade-offs:**
  * Looker Studio's free connector does not read private S3 Parquet natively, so our pipeline exports 4 lightweight Gold CSV marts (`gold/looker_studio/*.csv`, ~5.3 MB total) for BI consumption.
