"""SCD Type 1 merge implementation for Delta Lake.

Simple upsert pattern that overwrites existing records with latest values.
No history tracking - current state only.
"""

from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ingestion_framework.utils.logging import get_logger

logger = get_logger(__name__)


class SCDType1Merger:
    """
    SCD Type 1 implementation using Delta Lake MERGE (upsert).

    Simply overwrites matching records with new values.
    No historical tracking.
    """

    def __init__(
        self,
        key_columns: list[str],
        target_table: str,
        update_columns: Optional[list[str]] = None,
        spark: Optional[SparkSession] = None,
    ) -> None:
        self.key_columns = key_columns
        self.target_table = target_table
        self.update_columns = update_columns  # None = update all
        self.spark = spark or SparkSession.getActiveSession()

    def merge(self, source_df: DataFrame) -> dict[str, int]:
        """Execute SCD Type 1 merge (upsert)."""
        logger.info(
            "scd1_merge_started",
            target=self.target_table,
            source_count=source_df.count(),
        )

        # Add last_modified timestamp
        source_df = source_df.withColumn("_last_modified", F.current_timestamp())

        # Check if target exists
        try:
            self.spark.table(self.target_table)
        except Exception:
            # First load
            source_df.write.format("delta").mode("overwrite").saveAsTable(self.target_table)
            count = source_df.count()
            return {"inserted": count, "updated": 0}

        from delta.tables import DeltaTable

        target_delta = DeltaTable.forName(self.spark, self.target_table)

        # Build merge condition
        merge_condition = " AND ".join(
            [f"target.{k} = source.{k}" for k in self.key_columns]
        )

        # Determine update set
        if self.update_columns:
            update_set = {col: f"source.{col}" for col in self.update_columns}
            update_set["_last_modified"] = "source._last_modified"
        else:
            # Update all columns from source
            update_set = {
                col: f"source.{col}"
                for col in source_df.columns
                if col not in self.key_columns
            }

        # Execute merge
        merge_builder = target_delta.alias("target").merge(
            source_df.alias("source"),
            merge_condition,
        )

        merge_builder.whenMatchedUpdate(set=update_set).whenNotMatchedInsertAll().execute()

        logger.info("scd1_merge_completed", target=self.target_table)
        return {"inserted": 0, "updated": 0}  # Delta doesn't return counts easily
