# ETL Core

Core ETL framework built on PySpark for NovaPipeline Technologies' data platform.

## Overview

ETL Core provides reusable transformation components for building robust data pipelines on Databricks. It handles the complexity of slowly changing dimensions, deduplication, schema evolution, and Delta Lake table management.

## Architecture

```
┌──────────────────────────────────────────────────────────┐
│                   Orchestration Layer                      │
│           (orchestration-platform / Airflow)               │
├──────────────────────────────────────────────────────────┤
│                       ETL Core                            │
│  ┌──────────────┐  ┌──────────┐  ┌────────────────────┐ │
│  │ Transformers │  │   SCD    │  │   Delta Management │ │
│  ├──────────────┤  ├──────────┤  ├────────────────────┤ │
│  │ Cleansing    │  │ Type 1   │  │ OPTIMIZE           │ │
│  │ Enrichment   │  │ Type 2   │  │ VACUUM             │ │
│  │ Aggregation  │  │ Type 3   │  │ Z-ORDER            │ │
│  │ Pivoting     │  │          │  │ Compaction          │ │
│  └──────────────┘  └──────────┘  └────────────────────┘ │
│  ┌──────────────┐  ┌──────────────────────────────────┐  │
│  │    Dedup     │  │       Schema Evolution            │  │
│  ├──────────────┤  ├──────────────────────────────────┤  │
│  │ Exact match  │  │ Column addition                  │  │
│  │ Fuzzy match  │  │ Type widening                    │  │
│  │ Windowed     │  │ Nested struct evolution           │  │
│  └──────────────┘  └──────────────────────────────────┘  │
├──────────────────────────────────────────────────────────┤
│              ingestion-framework (shared utils)            │
├──────────────────────────────────────────────────────────┤
│                Delta Lake / Unity Catalog                  │
└──────────────────────────────────────────────────────────┘
```

## Technologies

- **Runtime**: Databricks Runtime 14.3 LTS
- **Language**: Python 3.10+ / PySpark / Spark SQL
- **Storage**: Delta Lake on ADLS Gen2
- **Catalog**: Unity Catalog
- **Dependencies**: ingestion-framework (shared utilities)

## Project Structure

```
etl-core/
├── src/
│   └── etl_core/
│       ├── __init__.py
│       ├── transformers/
│       │   ├── base.py
│       │   ├── cleansing.py
│       │   ├── enrichment.py
│       │   └── aggregation.py
│       ├── scd/
│       │   ├── scd_type1.py
│       │   ├── scd_type2.py
│       │   └── models.py
│       ├── dedup/
│       │   ├── exact_dedup.py
│       │   └── windowed_dedup.py
│       ├── delta/
│       │   ├── optimizer.py
│       │   ├── vacuum.py
│       │   └── table_manager.py
│       └── config/
│           └── pipeline_config.py
├── tests/
├── docs/
├── pyproject.toml
└── README.md
```

## Quick Start

```python
from etl_core.scd import SCDType2Merger
from etl_core.transformers import CleansingTransformer
from etl_core.dedup import ExactDeduplicator

# Build transformation pipeline
pipeline = (
    CleansingTransformer(null_handling="drop", trim_strings=True)
    .then(ExactDeduplicator(key_columns=["order_id", "customer_id"]))
    .then(SCDType2Merger(
        key_columns=["customer_id"],
        tracked_columns=["email", "address", "phone"],
        target_table="catalog.silver.dim_customer"
    ))
)

pipeline.execute(source_df)
```

## Dependencies

- **ingestion-framework** — Shared utilities (logging, config, Spark session, UDFs)
- **Used by**: streaming-pipeline, orchestration-platform, analytics-warehouse

## Related

- **Jira Epic**: [NPT - ETL & Transformations](https://novapipeline.atlassian.net/browse/NPT)
- **Confluence**: [ETL Framework Design](https://novapipeline.atlassian.net/wiki/spaces/DE/pages/etl-framework)
- **ADR-002**: PySpark over Scala for team velocity

## License

Proprietary - NovaPipeline Technologies
