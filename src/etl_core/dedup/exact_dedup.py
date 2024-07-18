"""Exact deduplication using configurable key columns.

Reference: NPT-103 (Build reusable deduplication transformer with configurable keys)
"""

from typing import Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from etl_core.transformers.base import BaseTransformer


class ExactDeduplicator(BaseTransformer):
    """
    Removes exact duplicate records based on specified key columns.

    When duplicates are found, keeps the record based on the configured
    strategy (first, last, or most recent based on ordering column).
    """

    def __init__(
        self,
        key_columns: list[str],
        order_column: Optional[str] = None,
        keep: str = "last",  # first, last
        track_duplicates: bool = True,
    ) -> None:
        super().__init__(name="ExactDeduplicator")
        self._key_columns = key_columns
        self._order_column = order_column
        self._keep = keep
        self._track_duplicates = track_duplicates

    def transform(self, df: DataFrame) -> DataFrame:
        """Remove exact duplicates from DataFrame."""
        initial_count = df.count()

        if self._order_column:
            df = self._dedup_with_ordering(df)
        else:
            df = df.dropDuplicates(self._key_columns)

        final_count = df.count()
        duplicates_removed = initial_count - final_count

        self.logger.info(
            "deduplication_completed",
            initial_count=initial_count,
            final_count=final_count,
            duplicates_removed=duplicates_removed,
            key_columns=self._key_columns,
        )

        if self._track_duplicates and duplicates_removed > 0:
            self.logger.warning(
                "duplicates_found",
                count=duplicates_removed,
                rate=round(duplicates_removed / max(initial_count, 1), 4),
            )

        return df

    def _dedup_with_ordering(self, df: DataFrame) -> DataFrame:
        """Deduplicate using window function with ordering."""
        from pyspark.sql.window import Window

        window = Window.partitionBy(*self._key_columns).orderBy(
            F.col(self._order_column).desc() if self._keep == "last"
            else F.col(self._order_column).asc()
        )

        df = df.withColumn("_row_num", F.row_number().over(window))
        df = df.filter(F.col("_row_num") == 1).drop("_row_num")

        return df
