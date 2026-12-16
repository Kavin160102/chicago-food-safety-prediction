# Solo Portfolio Project Proposal: Chicago Food Safety & Business Licensing Analytics

> **Course:** Big Data & Business Intelligence (`BST-CS4BD-08`)  
> **Format:** Individual (Solo) Portfolio & Presentation  
> **Data Snapshot:** December 16, 2026 (`Food_Inspections_20261216.csv` & `Business_Licenses_20261216.csv`)

---

## 1. Business Question

> **To help the Chicago Department of Public Health (CDPH) Food Protection Division prioritize high-risk food safety inspections and allocate inspector capacity, we will measure inspection failure rates, critical violation rates, and repeat-offender patterns by community area, facility category, risk tier, and license lifecycle status over 2010–2026, using Chicago Food Inspections and Chicago Business Licenses open data.**

### The Heilmeier Test (Day 4, §6.2)

1. **What are we trying to do?** Build a reproducible Medallion lakehouse pipeline and Kimball Star Schema that links every Chicago food inspection to the business's exact license state at the time of inspection, producing trustworthy KPI marts.
2. **How is it done today, and what are the limits?** Food inspection logs and business license registries live in separate city tables; inspections lack neighborhood/community-area context and license status, while a naive join on `License #` creates a **6.82× row explosion** (2.07M rows instead of 303k) due to biennial license renewals.
3. **What is new in this approach?** An automated DuckDB + Parquet Bronze → Silver/Quarantine → Gold pipeline with explicit data-quality rules, a quarantine table with failure reasons, and a **Slowly Changing Dimension Type 2 (SCD2)** temporal license join that guarantees zero fan-out.
4. **Who cares? What difference does it make?** CDPH inspection planners and neighborhood health managers can target repeat offenders, newly issued licenses, and high-failure community areas rather than relying on static risk tiers alone.
5. **What are the risks?** Unmatched exempt facilities (e.g., schools with `License # = 0`), corrupted license term dates (e.g., year `0206` or `9999`), regulatory code shift in July 2018 (45-code to 63-code FDA system), and inspection selection bias.
6. **What does it cost in time and compute?** Local single-node DuckDB + Parquet processes all 1.53M rows (~881 MB raw CSV) end-to-end in under 20 seconds at zero cloud cost.
7. **How is success verified?** End-to-end single-command execution (`python -m src.pipeline.run`), 100% row reconciliation (`Bronze = Silver + Quarantine + Duplicates`), zero SCD2 join fan-out, and an automated `pytest` verification suite.

---

## 2. Data Source Assessment (Profiled Before Commit)

Profiled via `src/pipeline/profile_sources.py` (outputs saved to `docs/source_profile.json`):

| Field | Source A: Food Inspections | Source B: Business Licenses |
| :--- | :--- | :--- |
| **Provider & Licence** | City of Chicago Data Portal (Public Domain / Open Data) | City of Chicago Data Portal (Public Domain / Open Data) |
| **File & Format** | `Food_Inspections_20261216.csv` (CSV, UTF-8) | `Business_Licenses_20261216.csv` (CSV, UTF-8) |
| **Size & Volume** | **358.09 MB** · **319,877 rows** · 17 columns | **523.31 MB** · **1,214,299 rows** · 37 columns |
| **Update Frequency** | Weekly / Daily incremental updates | Daily incremental updates |
| **Date Range** | `Inspection Date`: `2010-01-04` → `2026-12-15` | `DATE ISSUED`: `2002-01-02` → `2026-12-15`; `TERM START`: `1995-02-16` → `2028-07-16` |
| **Candidate Primary Key** | `Inspection ID` (319,877 / 319,877 unique) | `LICENSE ID` (1,214,299 / 1,214,299 unique; `LICENSE NUMBER` repeats across renewals) |
| **Worst Null Column** | `Violations` (28.28% — expected on clean passes) | `LICENSE STATUS CHANGE DATE` (93.35% — only populated on status changes) |
| **Measured Quality Issues** | 19 null & 845 zero `License #`s; 5,366 null `Facility Type`; 89 null & 92 `"All"` `Risk`; 1,069 missing lat/lon; 1 null `Inspection Type` | 1 null `LICENSE NUMBER`; 2,719 null `TERM START DATE`; 170 null `TERM EXPIRATION DATE`; corrupted expiration dates (`0206-08-17` to `9999-01-01`); ~99.7k null `COMMUNITY AREA` (out-of-city/unmapped) |

### Join-Key Coverage & Fan-Out Audit

* **Join Keys:** `Food Inspections."License #"` → `Business Licenses."LICENSE NUMBER"` (temporal effective-date match on `Inspection Date` against license term interval).
* **Row Coverage:** **94.81%** of all inspections match (**303,275 / 319,877**); **95.07%** of inspections with a valid non-zero license number match (**303,275 / 319,013**).
* **Distinct Key Coverage:** **94.19%** of distinct non-zero inspection licenses match (**46,612 / 49,489**).
* **Unmatched Analysis:** Top unmatched records are `License # = 0` (845 rows across Special Events, Shelters, Schools, Churches, and Navy Pier Kiosks) plus license-exempt public schools. These are valid food inspections and are retained in Silver/Gold with a `has_license_match = FALSE` flag and an "Unmatched / Exempt" surrogate dimension row (`license_sk = -1`), rather than silently dropped.
* **Fan-Out Risk Proof:** Business Licenses contains **351,360** distinct license numbers across **1,214,298** non-null rows (mean **3.46** terms/license, max **26** terms; **210,264** licenses have multiple terms). A naive inner join produces **2,069,616** rows (**6.82× inflation**). Therefore, `dim_business_license` is modelled as an **SCD Type 2** temporal dimension.

---

## 3. Planned Architecture

```mermaid
flowchart LR
    subgraph Sources["Raw Sources (881 MB CSV)"]
        S1["Food_Inspections_20261216.csv<br/>319,877 rows"]
        S2["Business_Licenses_20261216.csv<br/>1,214,299 rows"]
    end

    subgraph Bronze["Bronze Layer (Immutable Parquet)"]
        B1["food_inspections_raw.parquet"]
        B2["business_licenses_raw.parquet"]
        BM["ingestion_manifest.json"]
    end

    subgraph Silver["Silver & Quarantine (DuckDB Validation)"]
        SV1["food_inspections_silver.parquet"]
        SV2["business_licenses_silver.parquet"]
        Q1["food_inspections_quarantine.parquet"]
        Q2["business_licenses_quarantine.parquet"]
        DQR["data_quality_report.md"]
    end

    subgraph Gold["Gold Layer (Star Schema + KPI Marts)"]
        F1["fact_food_inspections"]
        D1["dim_date"]
        D2["dim_geography"]
        D3["dim_facility"]
        D4["dim_business_license (SCD2)"]
        K1["gold_kpi_monthly"]
        K2["gold_kpi_community_area"]
        K3["gold_kpi_facility_risk"]
        K4["gold_kpi_repeat_offenders"]
        K5["gold_kpi_license_status"]
    end

    S1 --> B1
    S2 --> B2
    B1 --> SV1
    B1 --> Q1
    B2 --> SV2
    B2 --> Q2
    SV1 --> DQR
    SV2 --> DQR
    SV1 --> F1
    SV2 --> D4
    SV1 --> D1
    SV1 --> D2
    SV1 --> D3
    D4 --> F1
    F1 --> K1
    F1 --> K2
    F1 --> K3
    F1 --> K4
    F1 --> K5
```

* **Engine & Format Justification (see [ADR-0001](adr/0001-engine-and-file-format.md)):** Total source volume is **0.88 GB** (`< 5 GB`). Per Day 4 §6.4 (*"Choose tools by data size, not by fashion"*) and Day 3's **COST** principle, **DuckDB + Parquet** delivers columnar compression, SQL window/asof semantics, and sub-20s full end-to-end runs without Spark cluster overhead.

---

## 4. KPI Tree, Definition Cards & Analytics Ladder (Day 1, Task 5.6)

### Two-Level KPI Tree

```mermaid
flowchart TD
    G["North Star: Reduce Public Health Food Safety Risk in Chicago"]
    G --> L1["Inspection Compliance<br/>(Fail Rate & Pass w/ Conditions Rate)"]
    G --> L2["Violation Severity<br/>(Critical/Priority Violation Rate & Avg Violations)"]
    G --> L3["Enforcement Persistence<br/>(Repeat Offender Rate & License Status Risk)"]

    L1 --> M1["Community Area Fail Rate<br/>vs Citywide Benchmark"]
    L1 --> M2["Facility Category × Risk Tier<br/>Fail Rate"]
    L2 --> M3["Pre-2018 vs Post-2018<br/>Code-Regime Severity"]
    L3 --> M4["New Issue vs Renewal vs<br/>Cancelled/Revoked License Risk"]
```

### Four Core KPI Definition Cards

| KPI | Exact Semantic Formula (`SUM / SUM`) | Grain / Scope | Target / Benchmark | Action Trigger |
| :--- | :--- | :--- | :--- | :--- |
| **1. Completed Inspection Fail Rate (%)** | `100.0 * SUM(is_fail) / NULLIF(SUM(is_completed_inspection), 0)` | Completed inspections (`Pass`, `Pass w/ Conditions`, `Fail`) | Citywide annual average (~22–25%) | Community areas or facility segments > +5 pp above citywide benchmark receive proactive re-inspection allocation |
| **2. Conditional Pass Rate (%)** | `100.0 * SUM(is_pass_conditions) / NULLIF(SUM(is_completed_inspection), 0)` | Completed inspections | Track trend vs. prior year | Rising conditional passes signal borderline compliance needing follow-up verification |
| **3. Critical / Priority Violation Rate (%)** | `100.0 * SUM(CASE WHEN critical_violation_count > 0 THEN 1 ELSE 0 END) / NULLIF(SUM(is_completed_inspection), 0)` | Completed inspections (regime-aware: codes 1–14 pre-2018-07-01; codes 1–37 post-2018-07-01) | Minimize high-severity exposure | Establishments with repeated critical violations escalate to expedited enforcement |
| **4. Repeat-Offender Rate (%)** | `100.0 * COUNT(licenses with >= 2 fails) / NULLIF(COUNT(inspected licenses), 0)` | Active licensed establishments (`license_number > 0`) | Reduce YoY repeat failures | Flag top repeat offenders for mandatory sanitation manager recertification & license review |

*(All ratio KPIs are stored in Gold marts with both additive numerators and denominators so downstream BI tools always compute `SUM(num) / SUM(den)`, never `AVG(rate)`.)*

### Analytics Ladder

| Level | Question Answered in This Portfolio |
| :--- | :--- |
| **Descriptive** | What are Chicago's monthly and annual inspection volumes, pass/fail rates, and violation counts from 2010–2026? |
| **Diagnostic** | Which community areas, facility categories, risk tiers, and license statuses (`ISSUE` vs. `RENEW`, `AAI` vs. `REV`/`AAC`) drive disproportionate failures and repeat offenses? |
| **Predictive / Prescriptive *(Out of Scope / Future Phase)*** | ML-based failure risk scoring and real-time route optimization (intentionally deferred per MoSCoW scope to focus on data quality, SCD2 modelling, and trustworthy Gold marts). |

---

## 5. Data Quality & Solo Project Risk Register (Premortem)

| Risk | Likelihood | Impact | Early Warning Signal | Mitigation |
| :--- | :--- | :--- | :--- | :--- |
| **Many-to-many join fan-out** on `License #` | High | High | Joined row count > 319,877 | Model `dim_business_license` as SCD Type 2 with non-overlapping effective intervals + `pytest` assertion verifying exact 1:1 fact grain |
| **Corrupted license dates** (`0206`, `9999`, inverted start > end) | High | Medium | Date min/max audit outside `[1990, 2035]` | Quarantine rows with invalid/impossible dates in Business Licenses Silver step; log exact count per rule |
| **July 2018 violation code overhaul** (45-code → 63-code FDA system) | High | High | Sharp jump in violation counts / code > 45 after July 2018 | Apply regime-aware classification (`inspection_date < 2018-07-01` vs. `>= 2018-07-01`) and explicitly document regime break in analysis |
| **Unmatched exempt facilities** (`License # = 0` or NULL) | Medium | Medium | Join coverage < 95% | Retain valid food inspections in Silver/Gold using `license_sk = -1` ("Unmatched/Exempt") rather than inner-joining away schools/shelters |
| **Messy free-text `Facility Type`** (casing, typos, 500+ variants) | High | Medium | Hundreds of near-duplicate facility strings | Standardize uppercase/trim and map into clean analytical `facility_category` buckets in `dim_facility` |
| **Solo presenter time overrun / scope creep** | Medium | High | Spending time on optional UI/ML before Gold tests pass | Strict MoSCoW scoping: prioritize end-to-end pipeline, tests, ADRs, governance pack, and clean walkthrough notebook |

---

## 6. Solo Scope (MoSCoW) & Execution Plan

* **Must Have:** Automated profiling & join audit; Bronze → Silver/Quarantine → Gold pipeline runnable via one command; SCD Type 2 `dim_business_license`; 5 Gold KPI marts; automated Data Quality Report; `pytest` suite; 3 ADRs; Governance/Datasheet pack; AI-use log; reproducible executed portfolio notebook.
* **Should Have:** Regime-aware violation parser (pre/post July 2018); citywide benchmark comparisons in Gold community KPIs; publication-quality charts embedded in the walkthrough notebook.
* **Could Have *(Deferred)*:** PySpark scale-out benchmark notebook; Power BI / Looker Studio connection on top of the Gold Parquet marts.
* **Won't Have *(Excluded by Scope)*:** Interactive web dashboard app (Streamlit/HTML); Day 7 ML predictive classifier; real-time streaming ingestion.
