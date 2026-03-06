# 🔬 Public Records Spark ETL Pipeline

End-to-end PySpark ETL pipeline ingesting OpenAlex research papers and World Bank indicators, with data quality enforcement and partitioned Parquet outputs

---

## Data Sources

| Source | Data | API Docs |
|---|---|---|
| [OpenAlex](https://openalex.org) | Research papers, authors, citations | https://docs.openalex.org |
| [World Bank](https://data.worldbank.org) | GDP per capita, R&D spend % | https://datahelpdesk.worldbank.org |
| World Bank (country metadata) | Region, income level, lending type | same API |

All APIs are **free and require no API key**.

---

## Pipeline Stages

```
[OpenAlex API]     [World Bank GDP]   [World Bank R&D]
      │                   │                  │
      ▼                   └──────┬───────────┘
  flatten_papers()         flatten_wb()
      │                          │
      ▼                          ▼
  papers_df              wb_df (joined w/ country metadata)
      │                          │
      └──────────┬───────────────┘
                 ▼
           enriched_df  (papers + economic context)
                 │
                 ▼
         DQ checks (5 rules)
                 │
        ┌────────┴────────┐
        ▼                 ▼
    clean_df        quarantine_df
        │
   ┌────┴─────────────────────────┐
   ▼            ▼                 ▼
Parquet      quality_report    summary_by_region
(partitioned  (CSV)             (CSV)
 by region)
```

---

## Setup

### Requirements
- Python 3.8+
- Java 8 or 11 (required by Spark)
- PySpark

```bash
pip install pyspark requests
```

### Run
```bash
python pipeline.py
```

---

## Output Structure

```
output/
├── clean_papers/              # Parquet, partitioned by region
│   ├── region=Europe/
│   ├── region=North America/
│   └── ...
├── quarantine/                # Rows that failed DQ checks
├── quality_report/            # CSV: pass/fail counts per rule
└── summary_by_region/         # CSV: aggregated stats by region & income
```

---

## Data Quality Rules

| Rule | Description |
|---|---|
| `has_title` | Title is not null and > 5 chars |
| `valid_year` | Publication year between 1900–2025 |
| `non_negative_cites` | Citation count ≥ 0 |
| `has_country` | Paper has at least one author country |
| `has_gdp_data` | Country has GDP data in World Bank |

---

## Stretch Goals

- [ ] Add a **Slowly Changing Dimension (SCD Type 2)** merge for country indicators over time
- [ ] Swap Parquet output for **Delta Lake** (`pip install delta-spark`)
- [ ] Pull multiple OpenAlex topics and compare citation patterns across fields
- [ ] Add **author-level** granularity (one row per author per paper)
- [ ] Schedule with **Apache Airflow** and store results in a local DuckDB
