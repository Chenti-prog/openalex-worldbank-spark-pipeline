"""
Public Records Spark ETL Pipeline
Sources:
  - OpenAlex: research papers & authors
  - World Bank: country development indicators
  - UN Data (via World Bank API): population data

Pipeline stages:
  1. Ingest raw data from APIs
  2. Transform & normalize
  3. Join into unified analytical dataset
  4. Data quality checks + quarantine
  5. Write clean Parquet output + quality report CSV
"""

import requests
import json
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *

# ──────────────────────────────────────────────
# 0. Init Spark
# ──────────────────────────────────────────────
spark = SparkSession.builder \
    .appName("PublicRecordsETL") \
    .config("spark.sql.shuffle.partitions", "8") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

OUTPUT_DIR = "output"
os.makedirs(OUTPUT_DIR, exist_ok=True)


# ──────────────────────────────────────────────
# 1. INGESTION — fetch raw data from APIs
# ──────────────────────────────────────────────

def fetch_openalex_works(topic: str = "machine learning", per_page: int = 100) -> list:
    """Fetch research papers from OpenAlex (no API key needed)."""
    url = "https://api.openalex.org/works"
    params = {
        "search": topic,
        "per-page": per_page,
        "select": "id,title,publication_year,cited_by_count,authorships,concepts,open_access,primary_location",
        "mailto": "etl-pipeline@example.com"  # polite pool — faster responses
    }
    resp = requests.get(url, params=params, timeout=30)
    resp.raise_for_status()
    return resp.json().get("results", [])


def fetch_world_bank_indicator(indicator: str, per_page: int = 100) -> list:
    """Fetch a World Bank indicator for all countries (most recent year)."""
    url = f"https://api.worldbank.org/v2/country/all/indicator/{indicator}"
    params = {
        "format": "json",
        "mrv": 1,          # most recent value
        "per_page": per_page
    }
    resp = requests.get(url, params=params, timeout=30)
    resp.raise_for_status()
    data = resp.json()
    return data[1] if len(data) > 1 and data[1] else []


def fetch_country_metadata() -> list:
    """Fetch country metadata (region, income level) from World Bank."""
    url = "https://api.worldbank.org/v2/country"
    params = {"format": "json", "per_page": 300}
    resp = requests.get(url, params=params, timeout=30)
    resp.raise_for_status()
    data = resp.json()
    return data[1] if len(data) > 1 and data[1] else []


print("📡 Fetching OpenAlex research papers...")
raw_papers = fetch_openalex_works("machine learning", per_page=100)
print(f"   → {len(raw_papers)} papers fetched")

print("📡 Fetching World Bank: GDP per capita...")
raw_gdp = fetch_world_bank_indicator("NY.GDP.PCAP.CD", per_page=250)
print(f"   → {len(raw_gdp)} records fetched")

print("📡 Fetching World Bank: R&D expenditure (% of GDP)...")
raw_rd = fetch_world_bank_indicator("GB.XPD.RSDV.GD.ZS", per_page=250)
print(f"   → {len(raw_rd)} records fetched")

print("📡 Fetching World Bank: country metadata...")
raw_countries = fetch_country_metadata()
print(f"   → {len(raw_countries)} countries fetched")


# ──────────────────────────────────────────────
# 2. TRANSFORM — normalize into Spark DataFrames
# ──────────────────────────────────────────────

# --- Papers ---
def flatten_papers(papers: list) -> list:
    rows = []
    for p in papers:
        # Primary author country
        author_countries = []
        for a in p.get("authorships", []):
            for inst in a.get("institutions", []):
                cc = inst.get("country_code")
                if cc:
                    author_countries.append(cc)

        # Top concept
        concepts = p.get("concepts", [])
        top_concept = concepts[0]["display_name"] if concepts else None

        # Journal / source
        loc = p.get("primary_location") or {}
        source = loc.get("source") or {}
        journal = source.get("display_name")

        rows.append({
            "paper_id": p.get("id", "").split("/")[-1],
            "title": p.get("title"),
            "year": p.get("publication_year"),
            "citations": p.get("cited_by_count", 0),
            "is_open_access": (p.get("open_access") or {}).get("is_oa", False),
            "top_concept": top_concept,
            "journal": journal,
            "primary_country_code": author_countries[0] if author_countries else None,
            "author_country_count": len(set(author_countries)),
        })
    return rows


papers_df = spark.createDataFrame(flatten_papers(raw_papers)) \
    .withColumn("year", F.col("year").cast(IntegerType())) \
    .withColumn("citations", F.col("citations").cast(IntegerType()))

print(f"\n📄 Papers schema:")
papers_df.printSchema()


# --- World Bank indicators ---
def flatten_wb(records: list, value_col: str) -> list:
    rows = []
    for r in records:
        country = r.get("country", {})
        rows.append({
            "country_code": r.get("countryiso3code"),
            "country_name": country.get("value"),
            "year": r.get("date"),
            value_col: r.get("value"),
        })
    return [r for r in rows if r["country_code"]]  # drop nulls


gdp_df = spark.createDataFrame(flatten_wb(raw_gdp, "gdp_per_capita")) \
    .withColumn("gdp_per_capita", F.col("gdp_per_capita").cast(DoubleType()))

rd_df = spark.createDataFrame(flatten_wb(raw_rd, "rd_pct_gdp")) \
    .withColumn("rd_pct_gdp", F.col("rd_pct_gdp").cast(DoubleType()))


# --- Country metadata ---
def flatten_countries(countries: list) -> list:
    rows = []
    for c in countries:
        rows.append({
            "country_code": c.get("iso2Code"),
            "iso3_code": c.get("id"),
            "region": (c.get("region") or {}).get("value"),
            "income_level": (c.get("incomeLevel") or {}).get("value"),
            "lending_type": (c.get("lendingType") or {}).get("value"),
        })
    return [r for r in rows if r["country_code"] and r["region"] != "Aggregates"]


countries_df = spark.createDataFrame(flatten_countries(raw_countries))


# ──────────────────────────────────────────────
# 3. JOIN — build unified analytical dataset
# ──────────────────────────────────────────────

# Join World Bank indicators
wb_df = gdp_df.alias("g").join(
    rd_df.select("country_code", "rd_pct_gdp").alias("r"),
    on="country_code", how="outer"
).join(
    countries_df.alias("c"),
    gdp_df.country_code == countries_df.country_code,
    how="left"
).select(
    F.col("g.country_code"),
    F.col("g.country_name"),
    F.col("g.gdp_per_capita"),
    F.col("r.rd_pct_gdp"),
    F.col("c.region"),
    F.col("c.income_level"),
)

# Enrich papers with country economic data
# Papers use ISO-2 codes; World Bank uses ISO-2 — good match
enriched_df = papers_df.alias("p").join(
    wb_df.alias("w"),
    F.col("p.primary_country_code") == F.col("w.country_code"),
    how="left"
).select(
    F.col("p.*"),
    F.col("w.country_name"),
    F.col("w.gdp_per_capita"),
    F.col("w.rd_pct_gdp"),
    F.col("w.region"),
    F.col("w.income_level"),
)

print(f"\n🔗 Enriched dataset: {enriched_df.count()} rows")


# ──────────────────────────────────────────────
# 4. DATA QUALITY CHECKS
# ──────────────────────────────────────────────

dq_rules = {
    "has_title":         F.col("title").isNotNull() & (F.length(F.col("title")) > 5),
    "valid_year":        F.col("year").between(1900, 2026),
    "non_negative_cites": F.col("citations") >= 0,
    "has_country":       F.col("primary_country_code").isNotNull(),
    "has_gdp_data":      F.col("gdp_per_capita").isNotNull(),
}

# Tag each row with pass/fail per rule
checked_df = enriched_df
for rule_name, rule_expr in dq_rules.items():
    checked_df = checked_df.withColumn(f"dq_{rule_name}", rule_expr)

dq_flag_cols = [f"dq_{r}" for r in dq_rules]

# A row is "clean" only if ALL rules pass
checked_df = checked_df.withColumn(
    "dq_passed",
    F.reduce(lambda a, b: a & b, [F.col(c) for c in dq_flag_cols])
)

clean_df = checked_df.filter(F.col("dq_passed")).drop(*dq_flag_cols, "dq_passed")
quarantine_df = checked_df.filter(~F.col("dq_passed"))

print(f"\n✅ Clean rows:      {clean_df.count()}")
print(f"🚫 Quarantined rows: {quarantine_df.count()}")


# ──────────────────────────────────────────────
# 5. OUTPUTS
# ──────────────────────────────────────────────

# 5a. Clean data → Parquet, partitioned by region
clean_df.write.mode("overwrite") \
    .partitionBy("region") \
    .parquet(f"{OUTPUT_DIR}/clean_papers")

print(f"\n💾 Clean data written to {OUTPUT_DIR}/clean_papers/")

# 5b. Quarantine → separate Parquet
quarantine_df.write.mode("overwrite") \
    .parquet(f"{OUTPUT_DIR}/quarantine")

print(f"💾 Quarantine data written to {OUTPUT_DIR}/quarantine/")

# 5c. Quality report — pass/fail counts per rule
report_rows = []
total = enriched_df.count()
for rule_name in dq_rules:
    col = f"dq_{rule_name}"
    passed = checked_df.filter(F.col(col)).count()
    report_rows.append({
        "rule": rule_name,
        "total": total,
        "passed": passed,
        "failed": total - passed,
        "pass_rate_pct": round(passed / total * 100, 2) if total else 0.0,
    })

report_df = spark.createDataFrame(report_rows)
report_df.show(truncate=False)
report_df.coalesce(1).write.mode("overwrite").option("header", True) \
    .csv(f"{OUTPUT_DIR}/quality_report")

print(f"📊 Quality report written to {OUTPUT_DIR}/quality_report/")

# 5d. Analytical summary — citations by region & income level
summary_df = clean_df.groupBy("region", "income_level").agg(
    F.count("*").alias("paper_count"),
    F.round(F.avg("citations"), 1).alias("avg_citations"),
    F.round(F.avg("gdp_per_capita"), 0).alias("avg_gdp_per_capita"),
    F.round(F.avg("rd_pct_gdp"), 2).alias("avg_rd_pct_gdp"),
    F.sum(F.col("is_open_access").cast(IntegerType())).alias("open_access_count"),
).orderBy(F.desc("avg_citations"))

print("\n📈 Analytical Summary — Papers by Region & Income Level:")
summary_df.show(truncate=False)

summary_df.coalesce(1).write.mode("overwrite").option("header", True) \
    .csv(f"{OUTPUT_DIR}/summary_by_region")

print(f"📊 Summary written to {OUTPUT_DIR}/summary_by_region/")
print("\n✅ Pipeline complete!")

spark.stop()
