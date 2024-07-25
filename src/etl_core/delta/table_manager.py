"""Delta Lake table lifecycle management.

Handles table creation, schema management, properties, and maintenance scheduling.

Reference: NPT-110 (Migrate legacy Hive tables to Delta Lake format)
Reference: NPT-111 (Z-ordering and OPTIMIZE)
"""

from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType

from ingestion_framework.utils.logging import get_logger

logger = get_logger(__name__)


class DeltaTableManager:
    """
    Manages Delta Lake table lifecycle operations.

    Responsibilities:
    - Table creation with proper configuration
    - Schema management and evolution
    - Table properties and configuration
    - Migration from other formats (Hive/Parquet → Delta)
    """

    def __init__(self, spark: Optional[SparkSession] = None) -> None:
        self.spark = spark or SparkSession.getActiveSession()

    def create_table(
        self,
        table_name: str,
        schema: StructType,
        partition_columns: Optional[list[str]] = None,
        location: Optional[str] = None,
        properties: Optional[dict[str, str]] = None,
        comment: Optional[str] = None,
    ) -> None:
        """Create a new Delta table with specified configuration."""
        builder = (
            self.spark.catalog.createTable
            if hasattr(self.spark.catalog, "createTable")
            else None
        )

        # Use SQL for full control
        cols_sql = ", ".join(
            f"{f.name} {f.dataType.simpleString()}" for f in schema.fields
        )

        sql = f"CREATE TABLE IF NOT EXISTS {table_name} ({cols_sql}) USING DELTA"

        if partition_columns:
            sql += f" PARTITIONED BY ({', '.join(partition_columns)})"

        if location:
            sql += f" LOCATION '{location}'"

        if comment:
            sql += f" COMMENT '{comment}'"

        self.spark.sql(sql)

        # Set table properties
        if properties:
            for key, value in properties.items():
                self.spark.sql(
                    f"ALTER TABLE {table_name} SET TBLPROPERTIES ('{key}' = '{value}')"
                )

        logger.info(
            "table_created",
            table=table_name,
            partitions=partition_columns,
            properties=properties,
        )

    def migrate_from_parquet(
        self,
        source_path: str,
        target_table: str,
        partition_columns: Optional[list[str]] = None,
    ) -> int:
        """
        Migrate a Parquet-based Hive table to Delta Lake format.

        Reads existing Parquet data and writes as Delta with proper
        configuration and optimization.

        Reference: NPT-110
        """
        logger.info(
            "migration_started",
            source=source_path,
            target=target_table,
        )

        # Read source Parquet
        source_df = self.spark.read.format("parquet").load(source_path)
        record_count = source_df.count()

        # Write as Delta
        writer = source_df.write.format("delta").mode("overwrite")

        if partition_columns:
            writer = writer.partitionBy(*partition_columns)

        writer.saveAsTable(target_table)

        # Set recommended properties
        self.spark.sql(f"""
            ALTER TABLE {target_table} SET TBLPROPERTIES (
                'delta.autoOptimize.optimizeWrite' = 'true',
                'delta.autoOptimize.autoCompact' = 'true',
                'delta.deletedFileRetentionDuration' = 'interval 7 days'
            )
        """)

        logger.info(
            "migration_completed",
            source=source_path,
            target=target_table,
            records=record_count,
        )
        return record_count

    def clone_table(
        self,
        source_table: str,
        target_table: str,
        shallow: bool = True,
    ) -> None:
        """Clone a Delta table (shallow or deep)."""
        clone_type = "SHALLOW" if shallow else "DEEP"
        sql = f"CREATE TABLE {target_table} {clone_type} CLONE {source_table}"

        self.spark.sql(sql)
        logger.info(
            "table_cloned",
            source=source_table,
            target=target_table,
            clone_type=clone_type,
        )

    def enable_change_data_feed(self, table_name: str) -> None:
        """Enable Change Data Feed for CDC downstream consumers."""
        self.spark.sql(
            f"ALTER TABLE {table_name} SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
        )
        logger.info("cdf_enabled", table=table_name)

    def get_table_size(self, table_name: str) -> dict[str, int]:
        """Get table size metrics."""
        detail = self.spark.sql(f"DESCRIBE DETAIL {table_name}").first()
        return {
            "size_bytes": detail["sizeInBytes"],
            "num_files": detail["numFiles"],
        }
