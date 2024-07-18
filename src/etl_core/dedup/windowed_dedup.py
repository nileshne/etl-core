"""Windowed deduplication for time-series and event data.

Removes duplicates within a time window, useful for event streams
where the same event may be delivered multiple times within a period.

Reference: NPT-103 (Build reusable deduplication transformer)
Reference: NPT-204 (Duplicate records in SCD2 during concurrent writes)
"""

from typing import Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from etl_core.transformers.base import BaseTransformer


class WindowedDeduplicator(BaseTransformer):
    """
    Removes duplicates within a configurable time window.

    Useful for:
    - Event stream deduplication (Kafka redelivery)
    - Idempotent processing (retry scenarios)
    - Late-arriving data deduplication
    """

    def __init__(
        self,
        key_columns: list[str],
        timestamp_column: str,
        window_duration: str = "1 hour",
        keep: str = "first",
    ) -> None:
        super().__init__(name="WindowedDeduplicator")
        self._key_columns = key_columns
        self._timestamp_column = timestamp_column
        self._window_duration = window_duration
        self._keep = keep

    def transform(self, df: DataFrame) -> DataFrame:
        """Remove duplicates within the configured time window."""
        initial_count = df.count()

        # Create time bucket for windowing
        df = df.withColumn(
            "_time_bucket",
            F.window(F.col(self._timestamp_column), self._window_duration),
        )

        # Deduplicate within each window
        window_spec = Window.partitionBy(
            *self._key_columns, "_time_bucket"
        ).orderBy(
            F.col(self._timestamp_column).asc() if self._keep == "first"
            else F.col(self._timestamp_column).desc()
        )

        df = df.withColumn("_window_row_num", F.row_number().over(window_spec))
        df = df.filter(F.col("_window_row_num") == 1)
        df = df.drop("_window_row_num", "_time_bucket")

        final_count = df.count()
        self.logger.info(
            "windowed_dedup_completed",
            initial=initial_count,
            final=final_count,
            removed=initial_count - final_count,
            window=self._window_duration,
        )

        return df
