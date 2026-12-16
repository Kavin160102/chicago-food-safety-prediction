"""Centralized relative path configuration for the Chicago Food Safety & Licensing pipeline."""

from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]

DATA_DIR = PROJECT_ROOT / "data"
BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
QUARANTINE_DIR = DATA_DIR / "quarantine"
GOLD_DIR = DATA_DIR / "gold"
DOCS_DIR = PROJECT_ROOT / "docs"


def resolve_raw_csv(pattern: str, default_name: str) -> Path:
    """Locate a raw source CSV in the project root, preferring exact filename then glob."""
    exact = PROJECT_ROOT / default_name
    if exact.exists():
        return exact
    matches = sorted(PROJECT_ROOT.glob(pattern))
    if matches:
        return matches[-1]
    raise FileNotFoundError(
        f"Could not locate raw source CSV matching '{pattern}' in {PROJECT_ROOT}"
    )


RAW_FOOD_INSPECTIONS = resolve_raw_csv(
    "Food_Inspections*.csv", "Food_Inspections_20261216.csv"
)
RAW_BUSINESS_LICENSES = resolve_raw_csv(
    "Business_Licenses*.csv", "Business_Licenses_20261216.csv"
)

# Bronze outputs (untouched raw data stored in columnar Parquet + ingestion manifest)
BRONZE_FOOD_INSPECTIONS = BRONZE_DIR / "food_inspections_raw.parquet"
BRONZE_BUSINESS_LICENSES = BRONZE_DIR / "business_licenses_raw.parquet"
BRONZE_MANIFEST = BRONZE_DIR / "ingestion_manifest.json"

# Silver outputs (typed, standardized, deduplicated, validated)
SILVER_FOOD_INSPECTIONS = SILVER_DIR / "food_inspections_silver.parquet"
SILVER_BUSINESS_LICENSES = SILVER_DIR / "business_licenses_silver.parquet"

# Quarantine outputs (rejected rows with explicit failure reasons)
QUARANTINE_FOOD_INSPECTIONS = QUARANTINE_DIR / "food_inspections_quarantine.parquet"
QUARANTINE_BUSINESS_LICENSES = QUARANTINE_DIR / "business_licenses_quarantine.parquet"
QUALITY_METRICS_JSON = SILVER_DIR / "quality_metrics.json"

# Gold Star Schema tables
GOLD_DIM_DATE = GOLD_DIR / "dim_date.parquet"
GOLD_DIM_GEOGRAPHY = GOLD_DIR / "dim_geography.parquet"
GOLD_DIM_FACILITY = GOLD_DIR / "dim_facility.parquet"
GOLD_DIM_BUSINESS_LICENSE = GOLD_DIR / "dim_business_license.parquet"
GOLD_FACT_FOOD_INSPECTIONS = GOLD_DIR / "fact_food_inspections.parquet"

# Gold BI-ready KPI Marts
GOLD_KPI_MONTHLY = GOLD_DIR / "gold_kpi_monthly.parquet"
GOLD_KPI_COMMUNITY_AREA = GOLD_DIR / "gold_kpi_community_area.parquet"
GOLD_KPI_FACILITY_RISK = GOLD_DIR / "gold_kpi_facility_risk.parquet"
GOLD_KPI_REPEAT_OFFENDERS = GOLD_DIR / "gold_kpi_repeat_offenders.parquet"
GOLD_KPI_LICENSE_STATUS = GOLD_DIR / "gold_kpi_license_status.parquet"

# Looker Studio (Google Data Studio) Gold CSV exports
LOOKER_EXPORT_DIR = GOLD_DIR / "looker_studio"
LOOKER_MAIN_CUBE_CSV = LOOKER_EXPORT_DIR / "01_gold_bi_looker_cube.csv"
LOOKER_COMMUNITY_MAP_CSV = LOOKER_EXPORT_DIR / "02_gold_kpi_community_area_map.csv"
LOOKER_REPEAT_OFFENDERS_CSV = LOOKER_EXPORT_DIR / "03_gold_kpi_top_repeat_offenders.csv"
LOOKER_PROCESS_CSV = LOOKER_EXPORT_DIR / "04_gold_kpi_process_outcomes.csv"

# Reports
DATA_QUALITY_REPORT_MD = DOCS_DIR / "data_quality_report.md"
SOURCE_PROFILE_JSON = DOCS_DIR / "source_profile.json"
