# ETL Core - Architecture

## Overview

ETL Core is the transformation engine for NovaPipeline's data platform. It sits between the ingestion layer and the analytics/serving layer, transforming raw data into curated, dimension-modeled datasets.

## Layer Positioning

```
Bronze (Raw)  →  ETL Core (Transform)  →  Silver/Gold (Curated)
ingestion-framework        etl-core            analytics-warehouse
```

## Key Design Decisions

- **Composable transformers**: Each operation is a self-contained unit that can be chained
- **Delta Lake native**: All merge/write operations leverage Delta Lake ACID transactions
- **SCD2 for dimensions**: Customer, product, and entity tables use Type 2 for full history
- **Idempotent operations**: All pipelines are safe to re-run without data duplication

## SCD Type 2 Implementation

The SCD2 merger uses Delta Lake MERGE with a two-phase approach:
1. Hash-based change detection (MD5 of tracked columns)
2. MERGE to close old records + insert new versions in single transaction

This avoids the NPT-204 issue of duplicate records during concurrent writes.

## Dependencies

- **ingestion-framework**: Shared utilities (logging, metrics, config, Spark session)
- **Delta Lake**: MERGE, OPTIMIZE, VACUUM, Z-ORDER operations
- **Unity Catalog**: Table governance and access control

## Jira References

- NPT-101: SCD Type 2 merge logic
- NPT-103: Reusable deduplication transformer
- NPT-107: Optimize shuffle partitions for large joins
- NPT-110: Migrate Hive tables to Delta Lake
- NPT-111: Z-ordering and OPTIMIZE
- NPT-204: Duplicate records in SCD2 during concurrent writes
- NPT-501: Refactor hardcoded partition counts
