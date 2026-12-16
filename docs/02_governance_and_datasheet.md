# Governance Pack, Dataset Datasheet & Ethics Analysis (Day 1, §7)

> **Project:** Chicago Food Safety & Business Licensing Analytics (Solo Portfolio)  
> **Frameworks Applied:** Gebru et al. (2021) *Datasheets for Datasets*, GDPR Data Minimization Principles, and Algorithmic/Analytical Bias Audit.

---

## 1. Datasheet for Datasets (Condensed — Gebru et al., 2021)

### Motivation
* **Why were the datasets created?** Published by the **City of Chicago** through the Chicago Data Portal to provide statutory public transparency on food protection inspections (CDPH) and municipal business licensing (Department of Business Affairs and Consumer Protection, BACP).
* **Who funded and maintains them?** City of Chicago municipal government agencies (public open data mandate).

### Composition
* **Instances:**
  * `Food_Inspections_20261216.csv`: **319,877** inspection event records (`2010-01-04` to `2026-12-15`).
  * `Business_Licenses_20261216.csv`: **1,214,299** license term/application records (`2002-01-02` to `2026-12-15`, representing 351,360 distinct licenses).
* **Confidential / Personal Data:** Datasets describe **commercial establishments and public facilities**, not private consumers. However, sole proprietorships occasionally use an individual owner's personal name as `LEGAL NAME` or a residential address for `Home Occupation` licenses.
* **Known Gaps & Regime Changes:**
  * **July 1, 2018 Code Overhaul:** CDPH transitioned from a 45-code local ordinance rubric to the 63-code FDA Food Code. Our Silver layer explicitly tags `violation_code_regime` (`PRE_2018_45CODE` vs. `POST_2018_63CODE`) so critical-violation rates are never naively mixed across regimes.
  * **License-Exempt Entities:** ~5.2% of inspections (schools, shelters, churches, special events) lack a matching municipal business license.

### Collection Process & Preprocessing
* **Collection:** Administrative operational logs entered by CDPH sanitarians on-site and BACP licensing clerks during issuance/renewal.
* **Our Transformations:** Raw CSVs are preserved untouched in `data/bronze/` (schema-on-read ZSTD Parquet). All cleaning, quarantine rules, and SCD Type 2 effective-dating are automated and logged in `docs/data_quality_report.md`.

### Uses & Prohibited Uses
* **Intended Uses:** Municipal inspection capacity planning, descriptive/diagnostic public health reporting, and Big Data / BI portfolio demonstration.
* **Out-of-Scope / Inappropriate Uses:** Automated license revocation without human inspection, consumer credit scoring of small-business owners, or causal claims blaming neighborhoods without controlling for socioeconomic infrastructure and inspection frequency.

---

## 2. Privacy, GDPR & Data Minimization Assessment

Although Chicago Open Data is public US municipal data, applying European **GDPR data-protection-by-design** principles (Day 1, §7.2) ensures responsible engineering:

| Column / Risk | Assessment | Engineering Control Applied |
| :--- | :--- | :--- |
| `LEGAL NAME` / `ADDRESS` (Sole proprietors & `Home Occupation` licenses) | Potentially identifiable natural-person data under GDPR Art. 4(1) if linked to a solo owner | **Data Minimization:** `Home Occupation` licenses are excluded from food-inspection joins automatically; Gold community/monthly/facility KPI marts are **fully aggregated** with zero individual names or street addresses. |
| `Violations` free-text narratives | Occasionally mentions staff roles or complaint context | Parsed into numeric counts (`violation_count`, `critical_violation_count`) in Silver; raw narrative text is **dropped** before Gold star schema tables. |
| Raw source files & Git exposure | Large operational snapshots should not be redistributed uncontrolled | `.gitignore` and `data/.gitignore` block all raw CSVs and derived Parquet layers from version control. |

---

## 3. Bias & Fairness Audit (Day 1, §7.5)

Analyzing our Gold KPI marts surfaces **three critical analytical biases** that a responsible BI analyst must communicate to stakeholders before recommending policy action:

1. **Inspection Selection / Feedback-Loop Bias (Measurement Bias):**
   * CDPH inspects `Risk 1 (High)` facilities far more frequently (74.5% of all inspections) and triggers complaint-driven inspections (`Complaint`, `Suspected Food Poisoning`) and mandatory `Re-Inspection` cycles after failures.
   * **Consequence:** Higher raw failure counts in a community area partly reflect *higher scrutiny and re-inspection cascades*, not solely worse baseline hygiene.
   * **Mitigation:** Report **rates** (`SUM(fail) / SUM(completed)`) rather than raw counts, and separate repeat-offender analysis from first-time inspections.
2. **Geographic & Socioeconomic Disparities (Historical / Representation Bias):**
   * Gold results show large gaps across Chicago's 77 Community Areas: **West Garfield Park (30.22%)**, **Greater Grand Crossing (29.97%)**, and **Auburn Gresham (29.17%)** exhibit more than double the failure rate of **O'Hare (13.48%)** and **The Loop (16.82%)**.
   * **Responsible Interpretation:** Older building stock (plumbing/pest-proofing), smaller independent operators without corporate compliance teams, and resource constraints heavily influence violations. Using these KPIs purely punitively risks disproportionately harming small minority-owned neighborhood businesses; the recommended CDPH response combines targeted inspections with **proactive pre-opening technical assistance** (supported by our finding that **Pre-Opening inspections fail at 29.60%**).
3. **Survivorship & Regulatory Regime Shift Bias:**
   * Post-July 2018 inspections show a sharp rise in `Pass w/ Conditions` (**10.93% → 24.97%**) and priority/critical violation incidence (**14.91% → 51.15%**) due to the FDA Food Code reclassification—not a sudden collapse in restaurant hygiene. Our Gold schema preserves `violation_code_regime` to prevent misleading multi-year trend comparisons.

---

## 4. Data Governance & Ownership Contract (Solo Portfolio)

| Governance Dimension | Policy |
| :--- | :--- |
| **Owner / Steward** | Solo Project Author (end-to-end stewardship across Bronze, Silver, Gold, and documentation) |
| **Data Freshness** | Snapshot timestamped `2026-12-16` in `data/bronze/ingestion_manifest.json` (data valid through `2026-12-15`) |
| **Quality SLA** | 100% row reconciliation (`Bronze == Silver + Quarantine + Duplicates`), zero SCD2 fan-out, and 10/10 automated `pytest` assertions passing before any KPI release |
| **Lineage & Auditability** | Every Bronze record retains `_source_file` and `_ingested_at_utc`; every rejected row is preserved in `data/quarantine/` with `failed_rules_text` |
