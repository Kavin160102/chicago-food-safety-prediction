# ADR 0001: Choose DuckDB + ZSTD Parquet Over PySpark / Raw CSV

## Status
Accepted (2026-12-16)

## Context
The combined raw dataset consists of two Chicago Open Data CSV exports (`Food_Inspections_20261216.csv` at 358.09 MB / 319,877 rows and `Business_Licenses_20261216.csv` at 523.31 MB / 1,214,299 rows) — **881.40 MB total** (~1.53M rows). The pipeline must run end-to-end reproducibly from a clean local environment for a solo portfolio presentation while demonstrating modern Lakehouse / Medallion engineering practices.

## Options Considered
1. **Raw CSV + Pandas in memory:** Familiar, but slow repeated parsing of 881 MB of text, high RAM footprint, no native SQL window/SCD2 ergonomics, and no columnar storage benefits.
2. **Apache PySpark (local mode or Colab):** Demonstrates distributed engine syntax, but introduces JVM startup latency, Java dependency friction, shuffle overhead, and higher operational complexity for `< 1 GB` of data.
3. **DuckDB + ZSTD-Compressed Parquet (Chosen):** Vectorized in-process analytical SQL engine reading and writing open columnar Parquet files directly on disk.

## Decision
Use **DuckDB** as the transformation engine and **ZSTD-compressed Parquet** as the storage format across Bronze, Silver, Quarantine, and Gold layers.

## Consequences
* **Positive (Aligned with Day 2, Day 3 COST Principle, & Day 4 §6.4):**
  * Day 4 §6.4 explicitly recommends **DuckDB + Parquet** for datasets `< 5 GB`.
  * Storage dropped from **881.40 MB CSV → 139.26 MB Bronze Parquet** (**6.33× compression**, ~84% reduction: 7.17× on Food Inspections, 5.86× on Business Licenses).
  * The entire Bronze → Silver/Quarantine → Gold pipeline (including a 1.2M-row SCD Type 2 temporal join) executes end-to-end in **~5 seconds** on a single laptop.
  * Because all SQL logic is standard ANSI SQL over open Parquet files, migrating the same transformations to Spark SQL or Databricks Delta Lake is straightforward if data grows beyond single-node capacity (`> 100 GB`).
* **Negative / Trade-offs:**
  * Does not exercise multi-node distributed shuffles directly; scale-out migration path is documented rather than deployed on a cluster.
