# Chicago Food Safety & Business Licensing — Big Data & BI Solo Portfolio

> **Course:** Big Data & Business Intelligence (`BST-CS4BD-08`)  
> **Author:** Kavin Ganapathy  
> **Stack:** AWS S3 · DuckDB (`httpfs`) · Apache Parquet (ZSTD) · Python · Pytest · Kimball Star Schema (SCD Type 2) · Looker Studio  
> **Live 5-Page Dashboard:** [Open Interactive Looker Studio Dashboard](https://datastudio.google.com/s/iPbe5Ue969s)

---

## Business Question

> **To help the Chicago Department of Public Health (CDPH) prioritize high-risk food safety inspections and allocate inspector capacity, we measure inspection failure rates, critical violation rates, and repeat-offender patterns by community area, facility category, risk tier, and license lifecycle status over 2010–2026, using Chicago Food Inspections and Chicago Business Licenses open data.**

---

## Architecture Overview (Medallion Lakehouse)

```text
Raw CSVs (881.4 MB, 1.53M rows)
   ├── Food_Inspections_20261216.csv      (358.1 MB |   319,877 rows)
   └── Business_Licenses_20261216.csv     (523.3 MB | 1,214,299 rows)
          │
          ▼  src/pipeline/ingest_bronze.py (schema-on-read, all_varchar=true)
   [ BRONZE ]  Immutable ZSTD Parquet     (139.3 MB | 6.33x compression)
          │
          ▼  src/pipeline/bronze_to_silver.py (typing, regime-aware parsing, named DQ rules)
   [ SILVER ]  Validated & deduplicated   (319,695 inspections | 1,208,466 licenses)
   [ QUARANTINE ] Rejected + reasons      (    182 inspections |     5,833 licenses)
   [ REPORT ]  docs/data_quality_report.md (100% row reconciliation)
          │
          ▼  src/pipeline/silver_to_gold.py (Kimball Star Schema + SCD Type 2 temporal join)
   [ GOLD ]    5 Star Schema Tables + 5 BI-Ready KPI Marts (SUM/SUM semantic layer)
          │
          ├──▶ src/pipeline/s3_sync.py (DuckDB httpfs) ──▶ [ AWS S3 LAKEHOUSE ] s3://<bucket>/{bronze,silver,quarantine,gold}/
          └──▶ src/pipeline/export_looker_csvs.py      ──▶ [ LOOKER STUDIO BI ] 5-Page Dark-Theme Executive Dashboard
```

---

## Quick Start (One-Command End-to-End Run)

Runs cleanly from scratch using relative paths in **~5 seconds**:

```bash
# 1. Create virtual environment & install dependencies
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt

# 2. Run the full Medallion pipeline (Bronze -> Silver/Quarantine -> Gold + Quality Report)
.venv/bin/python -m src.pipeline.run

# (Optional) Re-run raw source profiling JSON first
.venv/bin/python -m src.pipeline.run --profile

# (Optional) Mirror all Medallion Parquet & Looker CSVs to AWS S3 via DuckDB httpfs
# Requires AWS CLI credentials (~/.aws/credentials) or AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY env vars
.venv/bin/python -m src.pipeline.run --s3-bucket <your-bucket-name> --s3-region <aws-region> --verify-s3

# (Optional) Standalone S3 sync or remote S3 Gold SQL verification
.venv/bin/python -m src.pipeline.s3_sync --bucket <your-bucket-name> --verify-only

# 3. Verify all data quality, SCD2, referential integrity, KPI & S3 hygiene assertions
.venv/bin/pytest -v tests/
```

---

## Repository Structure

```text
.
├── Food_Inspections_20261216.csv          # Raw source A (untouched, gitignored)
├── Business_Licenses_20261216.csv         # Raw source B (untouched, gitignored)
├── data/
│   ├── bronze/                            # Immutable raw Parquet + ingestion_manifest.json
│   ├── silver/                            # Validated/typed Parquet + quality_metrics.json
│   ├── quarantine/                        # Rejected rows with failed_rules arrays
│   └── gold/                              # Kimball Star Schema + 5 BI-ready KPI marts
├── src/pipeline/
│   ├── config.py                          # Relative path resolution
│   ├── profile_sources.py                 # Source profiler, join coverage & fan-out audit
│   ├── ingest_bronze.py                   # CSV -> ZSTD Parquet Bronze ingestion
│   ├── bronze_to_silver.py                # Validation, quarantine, regime-aware parser & DQ report
│   ├── silver_to_gold.py                  # SCD Type 2 Star Schema & Gold KPI marts
│   ├── export_looker_csvs.py              # Gold -> Looker Studio BI CSV exporter
│   ├── s3_sync.py                         # AWS S3 Medallion sync & direct S3 SQL verifier (DuckDB httpfs)
│   └── run.py                             # Single end-to-end entry point (local + optional S3)
├── dashboard/
│   └── README.md                          # Live 5-page Looker Studio link, KPI formulas & PDF backup notes
├── tests/
│   └── test_pipeline.py                   # 11 automated pytest verification checks
├── notebooks/
│   └── portfolio_walkthrough.ipynb        # Executed end-to-end presentation walkthrough
├── docs/
│   ├── 01_project_proposal.md             # Proposal: question, profiling, KPI tree, risk register
│   ├── 02_governance_and_datasheet.md     # Gebru et al. Datasheet, GDPR & bias analysis
│   ├── 03_ai_use_log.md                   # AI usage & independent verification log
│   ├── 04_looker_studio_dashboard_guide.md# Step-by-step Looker Studio build guide
│   ├── data_quality_report.md             # Auto-generated Bronze->Silver reconciliation report
│   ├── source_profile.json                # Automated profiling output
│   └── adr/
│       ├── 0001-engine-and-file-format.md
│       ├── 0002-scd2-temporal-license-join.md
│       ├── 0003-quarantine-vs-nullable-keys.md
│       └── 0004-aws-s3-lakehouse-storage.md
├── .env.example                           # Placeholder AWS S3 env vars (real .env gitignored)
├── pyproject.toml
└── requirements.txt
```

---

## Gold Layer Schema & Grain Summary

| Table | Type | Grain | Rows | Purpose |
| :--- | :--- | :--- | ---: | :--- |
| `fact_food_inspections` | Fact | 1 row per `inspection_id` (zero fan-out) | 319,695 | Core additive measures (`is_fail`, `is_pass`, `violation_count`, `critical_violation_count`) |
| `dim_business_license` | Dimension (SCD2) | 1 row per `license_number` × renewal version (+ sentinel `-1`) | 1,208,248 | Point-in-time license status, application type, and effective dates `[scd_valid_from, scd_valid_to]` |
| `dim_date` | Dimension | 1 row per calendar day (`2010-01-01` → `2026-12-31`) | 6,209 | Calendar hierarchy (`year`, `quarter`, `month`, `season`, `is_weekend`) |
| `dim_geography` | Dimension | 1 row per unique Chicago community area / neighborhood / ward / zip | 1,296 | Spatial drill-down across all 77 official Community Areas |
| `dim_facility` | Dimension | 1 row per standardized facility category / type / risk tier | 593 | Cleaned facility taxonomy (`Restaurant`, `Grocery Store`, `School`, etc.) |
| `gold_kpi_monthly` | KPI Mart | 1 row per `year_month` × `violation_code_regime` | 204 | Citywide monthly trend (`SUM/SUM` rates + regime tracking) |
| `gold_kpi_community_area` | KPI Mart | 1 row per Chicago Community Area (all 77 areas) | 77 | Spatial risk ranking + percentage-point delta vs. citywide benchmark |
| `gold_kpi_facility_risk` | KPI Mart | 1 row per `facility_category` × `risk_tier` | 33 | Risk-stratified failure and violation severity |
| `gold_kpi_license_status` | KPI Mart | 1 row per license status × application type × tenure band | 58 | Lifecycle risk analysis unlocked by SCD Type 2 join |
| `gold_kpi_repeat_offenders` | KPI Mart | 1 row per licensed food establishment (`license_number`) | 49,398 | Repeat-offender concentration & inspection targeting list |

---

## Key Verified Findings (2010–2026)

1. **Repeat-Offender Concentration:** Establishments with **2+ failed inspections** ("repeat offenders": 13,232 of 49,398 = **26.79%**) receive **63.88%** of all completed inspections but account for **79.19%** of failures (48,556 of 61,317). Per inspection, they fail at **27.77%** vs. **12.91%** for all other establishments (**~2.2×**). *Caveat:* "repeat offender" is defined by the outcome itself and requires at least 2 inspections, so part of the concentration is mechanical; the per-inspection rate is the fairer comparison.
2. **SCD Type 2 Lifecycle Insights (Impossible Without Business Licenses):**
   * **Revoked licenses (`REV`)** exhibit a **38.79%** failure rate (4.98 avg violations) vs. **21.98%** for active **Issued (`AAI`)** licenses (+16.81 pp).
   * **Pre-opening inspections (`< 0 days` before first term start)** fail at **29.60%** across 41,739 completed inspections—nearly 9 percentage points higher than established/mature businesses (**20.86%–21.17%**).
   * A naive join without SCD Type 2 would have inflated matched rows **6.82×** (from 303k to 2.07M rows).
3. **Community Area Disparities:** Across all 77 official Chicago Community Areas (filtering to `>= 1,000` completed inspections), **West Garfield Park (30.22%, +7.99 pp)**, **Greater Grand Crossing (29.97%, +7.74 pp)**, and **Auburn Gresham (29.17%, +6.94 pp)** fail at about **2.2×** the rate of **O'Hare (13.48%)** and about **1.7–1.8×** the rate of **The Loop (16.82%)**. *Caveat:* rates reflect inspection targeting (risk-based, complaint-driven, re-inspections), not only underlying hygiene — see `docs/02_governance_and_datasheet.md` (Selection / Feedback-Loop Bias).
4. **Regulatory Regime Shift (July 2018):** Switching from Chicago's 45-code ordinance to the 63-code FDA Food Code drove `Pass w/ Conditions` from **10.93% → 24.97%** and priority/critical violation incidence from **14.91% → 51.15%**, while headline `Fail` rate stayed stable (**22.16% → 22.74%**).
5. **Engineering Performance & Quality:** DuckDB + ZSTD Parquet compressed raw storage **6.33×** (881.4 MB → 139.3 MB), runs the entire 1.53M-row Medallion pipeline in **~5.3 seconds**, quarantines **6,015** invalid records with explicit rule reasons, and passes **11/11** automated `pytest` checks.

---

## Portfolio Documentation Links

* [01_project_proposal.md](docs/01_project_proposal.md) — Business question, Heilmeier test, source profiling, KPI tree & cards, Premortem risk register
* [data_quality_report.md](docs/data_quality_report.md) — Automated row reconciliation & quarantine breakdown by rule
* [02_governance_and_datasheet.md](docs/02_governance_and_datasheet.md) — Dataset Datasheet, GDPR controls, & Bias/Fairness audit
* [03_ai_use_log.md](docs/03_ai_use_log.md) — AI assistance & verification transparency log
* [04_looker_studio_dashboard_guide.md](docs/04_looker_studio_dashboard_guide.md) — Step-by-step Google Data Studio (Looker Studio) dashboard build guide using `data/gold/looker_studio/*.csv`
* [dashboard/README.md](dashboard/README.md) — Live 5-page Looker Studio dashboard link, `SUM/SUM` formulas, and Day 5–6 decision summary
* [ADR-0001](docs/adr/0001-engine-and-file-format.md) · [ADR-0002](docs/adr/0002-scd2-temporal-license-join.md) · [ADR-0003](docs/adr/0003-quarantine-vs-nullable-keys.md) · [ADR-0004](docs/adr/0004-aws-s3-lakehouse-storage.md) — Architecture Decision Records
* [portfolio_walkthrough.ipynb](notebooks/portfolio_walkthrough.ipynb) — Reproducible executed solo presentation notebook
