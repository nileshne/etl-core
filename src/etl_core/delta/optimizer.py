"""Delta Lake OPTIMIZE and Z-ORDER operations.

Reference: NPT-111 (Add Z-ordering and OPTIMIZE for Delta tables)
"""

from typing import Optional

from pyspark.sql import SparkSession

from ingestion_framework.utils.logging import get_logger

logger = get_logger(__name__)


class DeltaOptimizer:
    """
    Manages Delta Lake table optimization operations.

    Operations:
    - OPTIMIZE (file compaction)
    - Z-ORDER (co-locate related data)
    - VACUUM (remove old file versions)
    - Auto-compaction configuration
    """

    def __init__(self, spark: Optional[SparkSession] = None) -> None:
        self.spark = spark or SparkSession.getActiveSession()

    def optimize(
        self,
        table_name: str,
        z_order_columns: Optional[list[str]] = None,
        where_clause: Optional[str] = None,
    ) -> dict[str, any]:
        """
        Run OPTIMIZE on a Delta table with optional Z-ORDER.

        Args:
            table_name: Fully qualified table name (catalog.schema.table)
            z_order_columns: Columns to Z-ORDER by for query performance
            where_clause: Optional partition filter to optimize subset

        Returns:
            Dict with optimization metrics
        """
        sql_parts = [f"OPTIMIZE {table_name}"]

        if where_clause:
            sql_parts.append(f"WHERE {where_clause}")

        if z_order_columns:
            z_cols = ", ".join(z_order_columns)
            sql_parts.append(f"ZORDER BY ({z_cols})")

        sql = " ".join(sql_parts)
        logger.info("optimize_started", table=table_name, sql=sql)

        result = self.spark.sql(sql)
        metrics = result.first().asDict() if result.first() else {}

        logger.info(
            "optimize_completed",
            table=table_name,
            z_order=z_order_columns,
            metrics=metrics,
        )
        return metrics

    def vacuum(
        self,
        table_name: str,
        retention_hours: int = 168,
        dry_run: bool = False,
    ) -> int:
        """
        Remove old file versions from Delta table.

        Args:
            table_name: Fully qualified table name
            retention_hours: Hours to retain (default 7 days)
            dry_run: If True, only report files that would be deleted

        Returns:
            Number of files deleted (or would be deleted in dry run)
        """
        if dry_run:
            sql = f"VACUUM {table_name} RETAIN {retention_hours} HOURS DRY RUN"
        else:
            sql = f"VACUUM {table_name} RETAIN {retention_hours} HOURS"

        logger.info(
            "vacuum_started",
            table=table_name,
            retention_hours=retention_hours,
            dry_run=dry_run,
        )

        result = self.spark.sql(sql)
        file_count = result.count()

        logger.info(
            "vacuum_completed",
            table=table_name,
            files_affected=file_count,
            dry_run=dry_run,
        )
        return file_count

    def get_table_details(self, table_name: str) -> dict:
        """Get Delta table metadata and statistics."""
        detail_df = self.spark.sql(f"DESCRIBE DETAIL {table_name}")
        row = detail_df.first()

        if row:
            return {
                "format": row["format"],
                "location": row["location"],
                "num_files": row["numFiles"],
                "size_bytes": row["sizeInBytes"],
                "partitioning": row["partitionColumns"],
                "properties": row["properties"],
            }
        return {}

    def get_history(self, table_name: str, limit: int = 20) -> list[dict]:
        """Get Delta table operation history."""
        history_df = self.spark.sql(f"DESCRIBE HISTORY {table_name} LIMIT {limit}")
        return [row.asDict() for row in history_df.collect()]
