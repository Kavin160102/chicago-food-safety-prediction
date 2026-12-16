# Chicago Food Safety and Business Licensing

An end-to-end Big Data and Business Intelligence platform for analysing Chicago food safety inspection outcomes, regulatory code-regime shifts, point-in-time business licensing lifecycles, and neighborhood compliance disparities across 2010–2026.

## 1. Project Overview

Chicago Food Safety and Business Licensing integrates **319,877** City of Chicago food inspection records with **1,214,299** municipal business license records (**1,534,176** raw records total, **881.40 MB**).

The platform implements a hybrid local-cloud analytical architecture, combining reproducible Medallion data engineering (`Bronze → Silver / Quarantine → Gold`), Kimball dimensional modelling with **Slowly Changing Dimension Type 2 (SCD2)** temporal joins, **AWS S3** cloud object storage, automated data-contract testing (`pytest`), and a **5-page interactive dark-theme Google Looker Studio dashboard**.

## 2. Business Objectives

- Measure citywide inspection compliance rates (`Fail Rate`, `Pass w/ Conditions Rate`, `Critical / Priority Violation Rate`, and `Avg Violations per Inspection`) across 2010–2026 using exact additive `SUM / SUM` definitions.
- Eliminate the **6.82× many-to-many join fan-out** caused by biennial business license renewals via point-in-time **SCD Type 2** effective-date matching.
- Quantify risk differences across license lifecycle states (`Issued`, `Cancelled`, `Revoked`, `Unmatched / Exempt`) and tenure bands (`Pre-Opening` vs. `New` vs. `Mature`).
- Isolate the impact of Chicago's **July 1, 2018** transition from its 45-code ordinance to the 63-code FDA Food Code.
- Benchmark all **77 official Chicago Community Areas** against the citywide failure rate and surface high-frequency repeat offenders for proactive inspection planning.
- Enforce auditable data quality with explicit quarantine tracking, 100% Bronze-to-Silver row reconciliation, and automated warehouse assertions.

**Business Question:**

> *"To help the Chicago Department of Public Health (CDPH) Food Protection Division prioritize high-risk food safety inspections and allocate inspector capacity, we measure inspection failure rates, conditional pass rates, critical violation rates, and repeat-offender patterns by community area, facility category, risk tier, and license lifecycle status over 2010–2026, using Chicago Food Inspections and Chicago Business Licenses open data."*

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Python 3.9+ | Data engineering, pipeline orchestration, and automated testing |
| DuckDB (`httpfs`) | Primary vectorized analytical SQL engine, SCD2 modelling, and S3 integration |
| Apache Parquet (ZSTD) | Columnar analytical storage across Bronze, Silver, Quarantine, and Gold layers |
| AWS S3 | Cloud Medallion object storage (private bucket, credential-chain auth) |
| Google Looker Studio | 5-page dark-theme interactive business intelligence dashboard |
| pytest | Automated reconciliation, SCD2 invariant, referential integrity, and KPI testing |
| Jupyter Notebook & Matplotlib | Reproducible executive walkthrough (`portfolio_walkthrough.ipynb`) |
| Git and GitHub | Version control, Architecture Decision Records (ADRs), and portfolio delivery |

## 4. System Architecture

The platform implements a hybrid local-cloud, batch-oriented Medallion architecture:

- **Bronze:** Immutable raw CSV ingestion into ZSTD-compressed Parquet with `all_varchar=true` (schema-on-read so zero silent coercion occurs), stamped with audit metadata (`_source_file`, `_ingested_at_utc`) and logged in `ingestion_manifest.json`.
- **Silver & Quarantine:** Strict type casting, `%m/%d/%Y` date parsing, regime-aware violation parsing (45-code pre-July 2018 vs. 63-code post-July 2018), deduplication, and explicit named data-quality rules routing invalid rows to `data/quarantine/` with `failed_rules_text`.
- **Gold:** Kimball Star Schema (`fact_food_inspections` + 4 conformed dimensions including SCD Type 2 `dim_business_license`) and 5 additive BI-ready KPI marts exported in Parquet plus 4 lightweight CSVs for Looker Studio.

**AWS S3** stores the durable cloud data layers (`bronze/`, `silver/`, `quarantine/`, `gold/`) via the AWS Console or the optional DuckDB `httpfs` sync (`src/pipeline/s3_sync.py`), while **Google Looker Studio** connects strictly to the Gold BI CSV exports.

```mermaid
flowchart LR
    subgraph Sources["1. Raw Sources (881.4 MB CSV)"]
        S1["Food_Inspections_20261216.csv<br/>(319,877 rows · 358.09 MB)"]
        S2["Business_Licenses_20261216.csv<br/>(1,214,299 rows · 523.31 MB)"]
    end

    subgraph Bronze["2. Bronze (Immutable ZSTD Parquet)"]
        B1["food_inspections_raw.parquet<br/>(49.92 MB · 7.17x compression)"]
        B2["business_licenses_raw.parquet<br/>(89.34 MB · 5.86x compression)"]
    end

    subgraph SilverQ["3. Silver & Quarantine (Named DQ Rules)"]
        SV1["food_inspections_silver.parquet<br/>319,695 rows (99.94%)"]
        SV2["business_licenses_silver.parquet<br/>1,208,466 rows (99.52%)"]
        Q1["Quarantine Parquet<br/>6,015 rows (182 FI + 5,833 BL)<br/>failed_rules[]"]
    end

    subgraph Gold["4. Gold Warehouse & Cloud"]
        G1["Star Schema (0% Fan-Out):<br/>fact_food_inspections (319,695)<br/>+ dim_business_license (SCD2)<br/>+ dim_date, dim_geography, dim_facility"]
        G2["5 Additive Gold KPI Marts<br/>+ 4 Looker Studio CSVs (5.3 MB)"]
        S3["AWS S3 Data Lake<br/>s3://&lt;bucket&gt;/{bronze,silver,quarantine,gold}/"]
    end

    subgraph BI["5. BI & Verification"]
        LS["Google Looker Studio<br/>(5-Page Dark Dashboard)"]
        PT["pytest Suite (11/11 PASS)"]
        NB["Executed Walkthrough Notebook"]
    end

    S1 --> B1
    S2 --> B2
    B1 --> SV1
    B1 --> Q1
    B2 --> SV2
    B2 --> Q1
    SV1 --> G1
    SV2 --> G1
    G1 --> G2
    G2 --> LS
    G2 --> S3
    G2 --> PT
    G2 --> NB
```

See [docs/01_project_proposal.md](docs/01_project_proposal.md), [docs/adr/0001-engine-and-file-format.md](docs/adr/0001-engine-and-file-format.md), and [docs/adr/0004-aws-s3-lakehouse-storage.md](docs/adr/0004-aws-s3-lakehouse-storage.md) for the complete architecture design and rationale.

## 5. Data Sources

| Source | Dataset | Format | Volume |
|---|---|---|---|
| City of Chicago Data Portal (CDPH) | Food Inspections (`Food_Inspections_20261216.csv`) | CSV | 319,877 rows (358.09 MB) |
| City of Chicago Data Portal (BACP) | Business Licenses (`Business_Licenses_20261216.csv`) | CSV | 1,214,299 rows (523.31 MB) |

- **Time Coverage:** Inspections from `2010-01-04` to `2026-12-15`; Business Licenses issued from `2002-01-02` to `2026-12-15` (renewal terms starting up to `2028-07-16`).
- **Join Key Coverage (`License #` → `LICENSE NUMBER`):** **303,275 / 319,877** all inspection rows (**94.81%**); **303,275 / 319,013** non-zero license rows (**95.07%**); **46,612 / 49,489** distinct non-zero keys (**94.19%**).

## 6. Dataset Summary

| Metric | Value |
|---|---:|
| Raw Bronze food inspection records | 319,877 |
| Raw Bronze business license records | 1,214,299 |
| Validated Silver / Gold inspection records (`fact_food_inspections`) | 319,695 (99.94%) |
| Validated Silver business license records | 1,208,466 (99.52%) |
| Total quarantined records (`182` inspections + `5,833` licenses) | 6,015 |
| SCD Type 2 license versions (`dim_business_license`, incl. sentinel `-1`) | 1,208,248 |
| Completed inspections (`Pass`, `Pass w/ Conditions`, `Fail`) | 274,470 |
| Citywide completed inspection Fail Rate (`SUM / SUM`) | 22.42% |
| Citywide Pass w/ Conditions Rate (`SUM / SUM`) | 17.23% |
| Citywide Critical / Priority Violation Rate (`SUM / SUM`) | 31.19% |
| Mean violations per completed inspection | 3.77 |
| Official Chicago Community Areas covered | 77 / 77 |

*Note: Raw profiling revealed **210,264** licenses with multiple renewal terms (up to 26 terms/license). A naive inner join inflates 303,275 matched inspections to **2,069,616 rows (6.82× fan-out)**; our SCD Type 2 join eliminates this completely (**0.00% fan-out**).*

## 7. Dimensional Data Model

The Gold analytical warehouse implements a Kimball Star Schema (`data/gold/`).

**Dimension tables:**
- `dim_date` (6,209 rows — 1 row = 1 calendar day from `2010-01-01` to `2026-12-31`, with quarters, seasons, and weekend flags)
- `dim_business_license` (1,208,248 rows — **SCD Type 2** effective-dated by `[scd_valid_from, scd_valid_to]` with `is_current` and sentinel row `license_sk = -1` for license-exempt entities)
- `dim_geography` (1,296 rows — unique `(community_area, community_area_name, neighborhood, ward, zip_code, city, state)` combinations spanning all 77 Chicago Community Areas)
- `dim_facility` (593 rows — standardized `facility_category`, cleaned `facility_type_clean`, and `risk_tier`)

**Fact & KPI Mart tables:**
- `fact_food_inspections` (319,695 rows — 1 row = 1 validated `inspection_id`, strictly 1:1 with Silver, zero NULL foreign keys)
- `gold_kpi_monthly` (204 rows), `gold_kpi_community_area` (77 rows), `gold_kpi_facility_risk` (33 rows), `gold_kpi_license_status` (58 rows), `gold_kpi_repeat_offenders` (49,398 rows)

```mermaid
erDiagram
    dim_date ||--o{ fact_food_inspections : date_key
    dim_business_license ||--o{ fact_food_inspections : license_sk
    dim_geography ||--o{ fact_food_inspections : geography_sk
    dim_facility ||--o{ fact_food_inspections : facility_sk
```

See [docs/adr/0002-scd2-temporal-license-join.md](docs/adr/0002-scd2-temporal-license-join.md) and [docs/adr/0003-quarantine-vs-nullable-keys.md](docs/adr/0003-quarantine-vs-nullable-keys.md) for the SCD2 matching logic and sentinel-key rationale.

## 8. Looker Studio Dashboard

The interactive dark-theme **Google Looker Studio** report contains **five pages** connected strictly to the pre-aggregated Gold BI CSV exports (`data/gold/looker_studio/`), computing all ratio KPIs dynamically via additive `SUM / SUM` calculated fields (`Fail Rate`, `Pass Cond Rate`, `Critical Violation Rate`, `Avg Violations`):

**Live Dashboard & Offline Export:**
- **Interactive Dashboard:** [Chicago Food Safety & Licensing — 5-Page Looker Studio Dashboard](https://datastudio.google.com/s/iPbe5Ue969s)
- **Offline 5-Page PDF Export:** [dashboard/Chicago_Food_Safety_Dashboard.pdf](dashboard/Chicago_Food_Safety_Dashboard.pdf)
- **Build Guide & Formulas:** [docs/04_looker_studio_dashboard_guide.md](docs/04_looker_studio_dashboard_guide.md) · [dashboard/README.md](dashboard/README.md)

### Page 1 — Executive Overview
4 headline KPI scorecards (`274,470` Completed Inspections, `22.42%` Fail Rate, `31.19%` Critical Violation Rate, `3.77` Avg Violations), horizontal failure bar chart by `facility_category`, summary table with Grand Total row, interactive `risk_tier` and `license_status_label` dropdown filters, and a Risk Tier clustered column chart.

![Page 1 — Executive Overview](dashboard/screenshots/01_executive.png)

### Page 2 — Inspection Process
Inspection volume by operational stage (`Canvass`, `License`, `Re-Inspection`, `Complaint`), grouped bar comparison across `PRE_2018_45CODE` vs. `POST_2018_63CODE` regimes (highlighting the July 2018 jump in `Pass w/ Conditions`), interactive filters, and an outcome-mix donut chart (`66.6%` Passed, `19.2%` Failed, `14.1%` Not Completed).

![Page 2 — Inspection Process](dashboard/screenshots/02_process.png)

### Page 3 — Risk & Licensing Deep Dive (SCD Type 2)
4 count scorecards (`61,540` Fails, `47,301` Pass w/ Conditions, `1,034,241` Total Violations, `183,775` Critical Violations), point-in-time Fail Rate by `license_status_label` (**Revoked 38.79%** vs. **Issued 21.98%**), smoothed 2010–2026 failure area trend, interactive filters, and Fail Rate by `license_tenure_band` (**Pre-Opening `<0d` peaking at 29.60%**).

![Page 3 — Risk & Licensing Deep Dive](dashboard/screenshots/03_risk_deep_dive.png)

### Page 4 — Segment & Community Areas
`facility_category × risk_tier` failure pivot matrix (`61,540` Grand Total), Top-10 Community Areas clustered column chart, and a searchable **Repeat Offenders Watchlist** entity table of top establishments.

![Page 4 — Segment & Community Areas](dashboard/screenshots/04_segment_community.png)

### Page 5 — Geographic Hotspots & Pipeline Trust
4 Data Quality & Pipeline Trust cards (`1.53M Bronze Rows`, `99.94% Silver Pass Rate`, `6,015 Quarantined Rows`, `0% SCD2 Join Fan-Out`), dark-mode Google Maps Bubble Map covering all **77 Chicago Community Areas** via `geo_lat_lon`, and a ranked Community Area vs. Citywide Benchmark table.

![Page 5 — Chicago Map & Pipeline Trust](dashboard/screenshots/05_map_quality.png)

## 9. Storage Efficiency, Performance & Key Findings

### Pipeline & Storage Benchmarks

| Stage / Metric | Raw CSV Baseline | DuckDB + ZSTD Parquet Pipeline | Improvement |
|---|---:|---:|---:|
| Food Inspections storage | `358.09 MB` | `49.92 MB` | **`7.17×` compression** |
| Business Licenses storage | `523.31 MB` | `89.34 MB` | **`5.86×` compression** |
| Combined Bronze storage | `881.40 MB` | `139.26 MB` | **`6.33×` (84.2% reduction)** |
| Full end-to-end pipeline runtime (1.53M rows) | — | **`~5.30s`** | Single laptop, zero cluster cost |
| Fact join cardinality (`fact_food_inspections`) | `2,069,616` (naive join) | **`319,695`** (SCD Type 2) | **`6.82×` fan-out → `0.00%`** |

### Key Analytical Findings (2010–2026)

1. **Repeat-Offender Concentration:** Establishments with **2+ failed inspections** (13,232 of 49,398 = **26.79%**) receive **63.88%** of completed inspections and account for **79.19%** of licensed failures (48,556 of 61,317). Per inspection, they fail at **27.77%** vs. **12.91%** for all others (**~2.2×**).
2. **SCD Type 2 Lifecycle Risk:** **Revoked (`REV`)** licenses exhibit a **38.79%** fail rate (4.98 avg violations) vs. **21.98%** for active **Issued (`AAI`)** licenses (+16.81 pp). **Pre-opening inspections (`< 0 days` before first term start)** fail at **29.60%** across 41,739 completed inspections vs. **20.86%–21.17%** for established/mature establishments.
3. **Community Area Disparities:** Filtering to areas with `>= 1,000` completed inspections, **West Garfield Park (30.22%, +7.99 pp)**, **Greater Grand Crossing (29.97%, +7.74 pp)**, and **Auburn Gresham (29.17%, +6.94 pp)** fail at **~2.2×** the rate of **O'Hare (13.48%)** and **~1.7–1.8×** **The Loop (16.82%)**.
4. **Regulatory Regime Shift (July 2018):** Transitioning from Chicago's 45-code ordinance to the 63-code FDA Food Code drove `Pass w/ Conditions` from **10.93% → 24.97%** and priority/critical violation incidence from **14.91% → 51.15%**, while headline `Fail` rate stayed stable (**22.16% → 22.74%**).

## 10. Data Quality and Validation

The pipeline enforces explicit named validation rules in `src/pipeline/bronze_to_silver.py` and **11 automated assertions** in `tests/test_pipeline.py`:

- Exact row conservation (`Bronze == Silver + Quarantine + Duplicates`) for both datasets (`319,877 == 319,695 + 182` and `1,214,299 == 1,208,466 + 5,833`).
- Explicit Quarantine tagging (`failed_rules[]` and `failed_rules_text`): catches `2,967` inverted license terms (`expiration < start`), `2,719` null start dates, `170` null expiration dates, `6` corrupted expiration years (`0206-08-17` to `9999-01-01`), `181` invalid risk tiers (`NULL` / `"All"`), and `1` missing inspection type.
- Strict SCD Type 2 invariants: unique surrogate keys, zero overlapping `[scd_valid_from, scd_valid_to]` intervals, exactly one `is_current = TRUE` per license, and sentinel row `license_sk = -1` for license-exempt schools/shelters.
- Referential integrity (zero NULL or orphan foreign keys across all 4 dimensions) and exact `SUM / SUM` KPI reconciliation across all Gold marts and Looker Studio CSVs.
- Security hygiene check verifying `.env` is excluded in `.gitignore` and `.env.example` exists.

All **11 / 11 `pytest` warehouse tests** pass in `< 0.30s`. See [docs/data_quality_report.md](docs/data_quality_report.md).

## 11. Project Structure

```text
Big Data project/
├── data/                                    # Generated Medallion layers (excluded from Git)
│   ├── bronze/                              # Immutable raw ZSTD Parquet + ingestion_manifest.json
│   ├── silver/                              # Validated & typed Parquet + quality_metrics.json
│   ├── quarantine/                          # Rejected records tagged with failed_rules[]
│   └── gold/                                # Star Schema Parquet, 5 KPI marts & looker_studio/*.csv
├── dashboard/
│   ├── Chicago_Food_Safety_Dashboard.pdf    # Offline 5-page PDF export from Looker Studio
│   ├── README.md                            # Live dashboard link, SUM/SUM formulas & decision summary
│   └── screenshots/                         # 5 PNG dashboard screenshots embedded in README
├── docs/
│   ├── adr/                                 # ADR-0001 (Engine), ADR-0002 (SCD2), ADR-0003 (Quarantine), ADR-0004 (AWS S3)
│   ├── 01_project_proposal.md               # Business question, Heilmeier 7, KPI tree & Premortem
│   ├── 02_governance_and_datasheet.md       # Gebru et al. Datasheet, GDPR controls & bias audit
│   ├── 03_ai_use_log.md                     # AI usage & independent verification log
│   ├── 04_looker_studio_dashboard_guide.md  # Looker Studio layout & calculated-field specification
│   ├── data_quality_report.md               # Auto-generated Bronze -> Silver reconciliation report
│   └── source_profile.json                  # Automated profiling, join coverage & fan-out audit
├── notebooks/
│   └── portfolio_walkthrough.ipynb          # Executed end-to-end solo presentation notebook
├── src/pipeline/
│   ├── config.py                            # Centralized relative path configuration
│   ├── profile_sources.py                   # Automated source profiler & fan-out audit
│   ├── ingest_bronze.py                     # Raw CSV -> immutable ZSTD Parquet ingestion
│   ├── bronze_to_silver.py                  # Validation, quarantine, regime parser & DQ report
│   ├── silver_to_gold.py                    # Kimball Star Schema (SCD Type 2) & 5 KPI marts
│   ├── export_looker_csvs.py                # Gold -> Looker Studio BI CSV exporter
│   ├── s3_sync.py                           # AWS S3 Medallion sync & direct S3 SQL verifier (httpfs)
│   └── run.py                               # Single-command pipeline orchestrator
├── tests/
│   └── test_pipeline.py                     # 11 automated reconciliation, SCD2 & KPI tests
├── .env.example                             # Placeholder AWS S3 env vars (real .env gitignored)
├── .gitignore
├── pyproject.toml
├── requirements.txt
└── README.md
```

## 12. Reproducing the Core Pipeline

### Prerequisites

- Python 3.9+ and Git
- Raw City of Chicago CSV exports placed in the project root (`Food_Inspections_20261216.csv` and `Business_Licenses_20261216.csv`)
- AWS CLI / IAM credentials *(optional, only required for S3 sync)*

### Clone the Repository & Install Dependencies

```bash
git clone https://github.com/Kavin160102/chicago-food-safety-prediction.git
cd chicago-food-safety-prediction
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

### Execute the Core Medallion Pipeline

```bash
.venv/bin/python -m src.pipeline.run
```

*(Optionally include `--profile` to refresh `docs/source_profile.json` from the raw CSVs.)*

### Execute Automated Warehouse & Data-Quality Tests

```bash
.venv/bin/python -m pytest -v tests/
```

### Sync Medallion Layers to AWS S3 *(Optional)*

```bash
.venv/bin/python -m src.pipeline.run --s3-bucket <your-bucket-name> --s3-region <your-aws-region> --verify-s3
```

## 13. Security and Governance

- Raw source CSVs (`881 MB`) and generated `data/` Parquet/CSV artefacts are excluded from Git via `.gitignore`.
- AWS credentials are never committed; `.env`, `.env.*`, and `*.pem` are gitignored while `.env.example` documents required environment variables and `s3_sync.py` uses the standard AWS credential chain.
- Following GDPR data-minimization principles, raw free-text violation narratives are parsed into counts and dropped before Gold, non-food `Home Occupation` records are excluded by join scope, and community/monthly/facility KPI marts contain zero personal identifiers.
- All data anomalies, quarantine reasons, and AI-assisted verification steps are documented transparently.

See [docs/02_governance_and_datasheet.md](docs/02_governance_and_datasheet.md) and [docs/03_ai_use_log.md](docs/03_ai_use_log.md).

## 14. Known Limitations

- **Inspection Selection / Feedback-Loop Bias:** CDPH inspects `Risk 1 (High)` facilities, complaint targets, and prior failures far more frequently than low-risk venues. Community-area fail rates therefore reflect both enforcement scrutiny and older building infrastructure—not solely operator hygiene.
- **Mechanical Repeat-Offender Definition:** Defining "repeat offender" as `>= 2` failed inspections mechanically requires at least 2 inspections; raw failure share (**79.19%**) should always be interpreted alongside the fairer per-inspection rate (**27.77%** vs. **12.91%**).
- **Regulatory Regime Break (July 2018):** Cross-year comparisons of `Pass w/ Conditions` and critical violations must account for Chicago's July 1, 2018 shift from 45 local codes to 63 FDA Food Codes (`violation_code_regime`).
- **License-Exempt Entities (~5.2% Unmatched):** Public schools, shelters, churches, and special events (`License # = 0`) lack municipal business licenses; they are retained via sentinel `license_sk = -1` and excluded only from strictly licensed-business analyses.
- **Local BI Upload:** Google Looker Studio reads uploaded Gold BI CSVs rather than executing live Amazon Athena queries directly against private S3 Parquet.

## 15. Documentation

- [Project Proposal, KPI Tree & Risk Register](docs/01_project_proposal.md)
- [Automated Data Quality & Quarantine Report](docs/data_quality_report.md)
- [Governance Pack, Datasheet & Bias Audit](docs/02_governance_and_datasheet.md)
- [AI-Use & Verification Log](docs/03_ai_use_log.md)
- [Looker Studio 5-Page Dashboard Build Guide](docs/04_looker_studio_dashboard_guide.md)
- [Dashboard Summary & Offline 5-Page PDF](dashboard/README.md)
- [ADR-0001: Engine & File Format Selection](docs/adr/0001-engine-and-file-format.md)
- [ADR-0002: SCD Type 2 Temporal License Join](docs/adr/0002-scd2-temporal-license-join.md)
- [ADR-0003: Hard Quarantine vs. Domain-Valid Exempt Keys](docs/adr/0003-quarantine-vs-nullable-keys.md)
- [ADR-0004: AWS S3 Lakehouse Storage](docs/adr/0004-aws-s3-lakehouse-storage.md)
- [Executed Solo Portfolio Walkthrough Notebook](notebooks/portfolio_walkthrough.ipynb)

## 16. Author

Kavin Ganapathy

Module: Big Data and Business Intelligence (`BST-CS4BD-08`)

GitHub: [Kavin160102/chicago-food-safety-prediction](https://github.com/Kavin160102/chicago-food-safety-prediction)
