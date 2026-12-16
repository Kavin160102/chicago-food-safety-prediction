# Google Data Studio (Looker Studio) Dashboard Build Guide

> **Course Alignment:** Days 5–6 (*BI Foundations, Semantic Layer & 8-Point Dashboard Review Checklist*)  
> **Note:** Google Data Studio was rebranded to **Looker Studio** ([lookerstudio.google.com](https://lookerstudio.google.com/)). It is free with any Google account and natively accepts CSV file uploads up to 100 MB per file.

---

## Step 1 — Upload the Gold CSV Files (3 required + 1 optional; No Raw Data!)

Your pipeline automatically generates 4 clean, Gold-layer CSV files (the first 3 are used in this guide; file 04 is optional) in `data/gold/looker_studio/`:

| File | Rows | Role in Looker Studio |
| :--- | ---: | :--- |
| `01_gold_bi_looker_cube.csv` | 120,256 (18.0 MB) | **Primary Data Source (Page 1 & Page 2 charts/filters).** Unified monthly Gold cube with all dimensions + additive numerators/denominators so every scorecard, chart, and dropdown filter cross-filters seamlessly with zero blending. |
| `02_gold_kpi_community_area_map.csv` | 77 | **Chicago Community Area Map (Page 2).** All 77 official Chicago Community Areas with centroid `geo_lat_lon` (`lat,lon`) and citywide benchmark delta (`fail_rate_vs_citywide_pp`). |
| `03_gold_kpi_top_repeat_offenders.csv` | 1,000 | **Repeat Offenders Watchlist Table (Page 2).** Top 1,000 repeat-failing establishments with license status, neighborhood, and `geo_lat_lon`. |
| `04_gold_kpi_process_outcomes.csv` | 4,718 | **Optional.** Inspection stage × outcome × risk tier × license status counts by year; not used by the charts below. |

### How to Connect Them in Looker Studio
1. Open [https://lookerstudio.google.com/](https://lookerstudio.google.com/) and sign in with your Google account.
2. Click **Create → Report** (blank report).
3. In the **Add data to report** panel, search for and select **File Upload**.
4. Drag and drop `data/gold/looker_studio/01_gold_bi_looker_cube.csv` → wait ~5 seconds for status **Uploaded** → click **Add**.
5. Repeat **Add data → File Upload** for:
   * `02_gold_kpi_community_area_map.csv`
   * `03_gold_kpi_top_repeat_offenders.csv`
6. **Set Geo Field Type for Maps (takes 10 seconds):**
   * Go to **Resource → Manage added data sources → Edit** on `02_gold_kpi_community_area_map.csv`.
   * Change `geo_lat_lon` Type from *Text* to **Geo → Latitude, Longitude**.
   * (Optional) Do the same for `geo_lat_lon` in `03_gold_kpi_top_repeat_offenders.csv`.
   * On `01_gold_bi_looker_cube.csv`, verify `inspection_month_date` has Type **Date** (`YYYY-MM-DD`).

---

## Step 2 — Create Semantic-Layer Calculated Fields (`SUM / SUM`)

> **Course Rule (Day 5–6):** *Never take an average of pre-computed ratios (`AVG(fail_rate)`).* Always compute ratio KPIs dynamically in Looker Studio's semantic layer using **`SUM / SUM`** so filters and drill-downs stay mathematically exact!

Open **Resource → Manage added data sources → Edit** on `01_gold_bi_looker_cube.csv` → click **+ Add a field** for each of these **4 KPIs**:

| Field Name | Exact Looker Studio Formula | Display Type |
| :--- | :--- | :--- |
| **Fail Rate (%)** | `SUM(fail_count) / SUM(completed_inspections)` | **Percent** (1 decimal, e.g. `22.4%`) |
| **Pass w/ Conditions Rate (%)** | `SUM(pass_conditions_count) / SUM(completed_inspections)` | **Percent** (1 decimal, e.g. `17.2%`) |
| **Critical Violation Rate (%)** | `SUM(completed_with_critical_count) / SUM(completed_inspections)` | **Percent** (1 decimal, e.g. `31.2%`) |
| **Avg Violations / Completed** | `SUM(total_violations) / SUM(completed_inspections)` | **Number** (2 decimals, e.g. `3.77`) |

*(Verify: With no filters applied, Fail Rate = **22.4%**, Pass w/ Conditions = **17.2%**, Critical Violation Rate = **31.2%**, Avg Violations = **3.77**, Completed Inspections = **274,470**.)*

---

## Step 3 — Page 1 Layout: Executive Overview & Compliance Trends

**Header Banner (Trust & Context — Day 5–6 Checklist):**
* **Title:** `Chicago Food Safety & Licensing — Inspection Prioritization Overview`
* **Subtitle / Freshness Tag:** `Source: City of Chicago Open Data (Gold Star Schema + SCD2) · Data through 15 Dec 2026 · 319,695 Validated Inspections (99.94% Silver Pass)`

**Top Control Bar (Interactive Filters — all bound to `01_gold_bi_looker_cube.csv`):**
1. **Date Range Control** (`inspection_month_date`) — default: Jan 1, 2010 to Dec 31, 2026
2. **Drop-down list:** `community_area_name`
3. **Drop-down list:** `facility_category`
4. **Drop-down list:** `risk_tier`
5. **Drop-down list:** `license_status_label`

**Row 1 — 4 KPI Scorecards (across the top, compact numbers enabled):**
1. `completed_inspections` (Label: *Completed Inspections*)
2. `Fail Rate (%)` (Label: *Inspection Fail Rate* — enable **Comparison date range: Previous year** when viewing a single year!)
3. `Critical Violation Rate (%)` (Label: *Critical / Priority Violation Rate*)
4. `Avg Violations / Completed` (Label: *Avg Violations per Inspection*)

**Row 2 — Main Trend Chart (Left, ~65% width) + Facility Risk Bar Chart (Right, ~35% width):**
* **Chart 1A — Time Series / Line Chart** (*Message Title:* `"Fail rate stayed flat (~22.4%), while the July 2018 FDA code overhaul doubled conditional passes"`)
  * Data source: `01_gold_bi_looker_cube.csv`
  * Dimension: `inspection_month_date` (set granularity to **Year** or **Year Quarter** for clean trend lines, and turn ON **Drill down** → Year → Quarter → Month!)
  * Metrics: `Fail Rate (%)`, `Pass w/ Conditions Rate (%)`, `Critical Violation Rate (%)`
  * Style: Start Y-axis at `0%`, direct legend at top, add a vertical reference note/text callout at `2018` (`July 2018: 45-code → 63-code FDA overhaul`).
* **Chart 1B — Horizontal Bar Chart** (*Message Title:* `"Bars/Liquor (36.4%) and Grocery Stores (26.1%) fail well above Restaurants (21.7%)"`)
  * Dimension: `facility_category` (enable **Drill down** → `risk_tier`)
  * Metric: `Fail Rate (%)` (sorted descending)
  * Filter on chart: exclude `Unknown` (optional, or keep with tooltip note) and/or add `completed_inspections` as tooltip/bar label.

---

## Step 4 — Page 2 Layout: Geography, SCD Type 2 Lifecycle & Repeat Offenders

**Row 1 — Chicago Community Area Map (Left, 50%) + Top/Bottom Community Areas Bar Chart (Right, 50%):**
* **Chart 2A — Google Maps → Filled / Bubble Map** (*Message Title:* `"South & West Side community areas fail at >2× the rate of O'Hare"`)
  * Data source: `02_gold_kpi_community_area_map.csv`
  * Location: `geo_lat_lon`
  * Tooltip: `community_area_name`
  * Size: `completed_inspections`
  * Color metric: `fail_rate_pct` (Diverging or Red-Amber-Teal scale, centered on `22.4%` citywide benchmark!)
* **Chart 2B — Horizontal Bar Chart (with Reference Line)**
  * Data source: `02_gold_kpi_community_area_map.csv`
  * Dimension: `community_area_name`
  * Metric: `fail_rate_pct` (sort Descending, show top 12 bars)
  * Add **Chart Filter:** `completed_inspections >= 1000` (so tiny areas don't distort rankings!)
  * Add **Style → Reference Line:** Constant value `22.23` labeled `"Citywide Benchmark (22.2%)"`

**Row 2 — SCD Type 2 License Lifecycle (Left, 50%) + Repeat Offenders Watchlist (Right, 50%):**
* **Chart 2C — Two Horizontal Bar Charts (stacked or side-by-side)** (*Message Title:* `"SCD2 join reveals Revoked (38.8%) & Pre-Opening (29.6%) inspections carry peak risk"`)
  * Data source: `01_gold_bi_looker_cube.csv`
  * **Left mini-bar:** Dimension = `license_status_label` (filter out `Revocation Appealed` since n=9), Metric = `Fail Rate (%)`
  * **Right mini-bar:** Dimension = `license_tenure_band`, Metric = `Fail Rate (%)`
* **Chart 2D — Interactive Table with Heatmap** (*Message Title:* `"Top Repeat Offenders — 26.8% of licensed businesses generate 79.2% of all failures"`)
  * Data source: `03_gold_kpi_top_repeat_offenders.csv`
  * Columns: `latest_dba_name`, `community_area_name`, `facility_category`, `latest_license_status`, `completed_inspections`, `fail_count` (Heatmap), `fail_rate_pct` (Bar), `last_inspection_date`
  * Enable **Pagination** (15 rows/page) + **Chart Header Search Box** so presenters can search any Chicago restaurant live during Q&A!

---

## Step 5 — Course Rubric Self-Check (Day 5–6 8-Point Checklist)

Before your solo presentation, verify every item from the Day 5–6 Dashboard Review Checklist:

| # | Criterion | How This Design Passes |
| :---: | :--- | :--- |
| 1 | **Purpose** | Header explicitly names stakeholder (CDPH) and decision (inspection prioritization & pre-opening outreach). |
| 2 | **KPIs** | 4 KPIs with `SUM/SUM` formulas, citywide benchmark reference line, and written definitions in `docs/01_project_proposal.md`. |
| 3 | **Chart choice** | Line chart for time trend, horizontal bars for ranked categories, Google Bubble Map for spatial density + rate, heatmap table for individual repeat-offender lookup (zero pie charts!). |
| 4 | **Perception** | Top KPI cards + bold message titles pass the 5-second test; consistent color encoding (red = high fail risk, teal = below benchmark). |
| 5 | **Honesty** | Zero-based axes, July 2018 regulatory regime callout, `completed_inspections >= 1000` sample-size filter on community rankings, and `SUM/SUM` denominators. |
| 6 | **Clarity** | 2 focused pages (4–5 visuals per page max), direct data labels, clean units (`%`). |
| 7 | **Trust** | Data freshness (`15 Dec 2026`), source attribution, and Silver reconciliation rate (`99.94%`, `6,015` quarantined) visible in header/footer. |
| 8 | **Performance** | Reads exclusively from pre-aggregated Gold CSVs (~113k cube + 77-row map + 1k watchlist) → renders in < 2 seconds. |

---

## Deliverable Paragraph (Ready for Your Presentation Slide / Portfolio Hand-In)

> **Decision Support Summary:** This Looker Studio dashboard supports **Chicago Department of Public Health (CDPH) inspection planners** in prioritizing finite sanitarian capacity across Chicago's 77 community areas and ~49,400 licensed food establishments. Reading exclusively from our reconciled Gold Star Schema (SCD Type 2) marts with dynamic `SUM/SUM` KPI definitions, it surfaces three immediate action triggers: **(1)** targeting repeat offenders (the 26.8% of licensed businesses driving 79.2% of failures), **(2)** expanding pre-opening compliance checklists where failure rates hit 29.6%, and **(3)** pairing targeted enforcement with technical assistance in community areas exceeding the citywide fail-rate benchmark by more than +5 percentage points.
