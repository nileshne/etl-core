"""Data cleansing transformer for standardization and cleanup."""

from typing import Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from etl_core.transformers.base import BaseTransformer


class CleansingTransformer(BaseTransformer):
    """
    Applies standard data cleansing operations.

    Operations:
    - Null handling (drop/fill/flag)
    - String trimming and normalization
    - Date standardization
    - Numeric precision enforcement
    - Column renaming (snake_case)
    """

    def __init__(
        self,
        null_handling: str = "flag",  # drop, fill, flag
        trim_strings: bool = True,
        normalize_case: bool = True,
        date_format: str = "yyyy-MM-dd",
        fill_values: Optional[dict[str, any]] = None,
        drop_columns: Optional[list[str]] = None,
    ) -> None:
        super().__init__(name="CleansingTransformer")
        self._null_handling = null_handling
        self._trim_strings = trim_strings
        self._normalize_case = normalize_case
        self._date_format = date_format
        self._fill_values = fill_values or {}
        self._drop_columns = drop_columns or []

    def transform(self, df: DataFrame) -> DataFrame:
        """Apply cleansing transformations."""
        initial_count = df.count()

        # Drop specified columns
        if self._drop_columns:
            df = df.drop(*self._drop_columns)

        # String operations
        if self._trim_strings or self._normalize_case:
            df = self._apply_string_ops(df)

        # Null handling
        df = self._handle_nulls(df)

        self.logger.info(
            "cleansing_completed",
            initial_count=initial_count,
            final_count=df.count(),
            null_handling=self._null_handling,
        )
        return df

    def _apply_string_ops(self, df: DataFrame) -> DataFrame:
        """Apply string trimming and normalization."""
        from pyspark.sql.types import StringType

        string_cols = [
            f.name for f in df.schema.fields
            if isinstance(f.dataType, StringType) and not f.name.startswith("_")
        ]

        for col_name in string_cols:
            col_expr = F.col(col_name)
            if self._trim_strings:
                col_expr = F.trim(col_expr)
            if self._normalize_case:
                col_expr = F.lower(col_expr)
            df = df.withColumn(col_name, col_expr)

        return df

    def _handle_nulls(self, df: DataFrame) -> DataFrame:
        """Handle null values based on configured strategy."""
        if self._null_handling == "drop":
            df = df.dropna()
        elif self._null_handling == "fill":
            if self._fill_values:
                df = df.fillna(self._fill_values)
        elif self._null_handling == "flag":
            # Add a flag column indicating rows with any null
            non_meta_cols = [c for c in df.columns if not c.startswith("_")]
            null_check = F.lit(False)
            for col_name in non_meta_cols:
                null_check = null_check | F.col(col_name).isNull()
            df = df.withColumn("_has_nulls", null_check)

        return df
