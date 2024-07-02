"""Data enrichment transformer for adding derived columns and lookups."""

from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from etl_core.transformers.base import BaseTransformer


class EnrichmentTransformer(BaseTransformer):
    """
    Enriches data with derived columns, lookups, and computed fields.

    Operations:
    - Lookup enrichment (join with dimension tables)
    - Derived column computation
    - Timestamp-based enrichment (fiscal year, quarter)
    - Geo enrichment (region mapping)
    """

    def __init__(
        self,
        derived_columns: Optional[dict[str, str]] = None,
        lookup_tables: Optional[list[dict]] = None,
        add_fiscal_columns: bool = False,
        fiscal_year_start_month: int = 4,  # April
    ) -> None:
        super().__init__(name="EnrichmentTransformer")
        self._derived_columns = derived_columns or {}
        self._lookup_tables = lookup_tables or []
        self._add_fiscal_columns = add_fiscal_columns
        self._fiscal_year_start_month = fiscal_year_start_month

    def transform(self, df: DataFrame) -> DataFrame:
        """Apply enrichment transformations."""
        # Add derived columns (SQL expressions)
        for col_name, expression in self._derived_columns.items():
            df = df.withColumn(col_name, F.expr(expression))
            self.logger.info("derived_column_added", column=col_name)

        # Lookup enrichment
        for lookup in self._lookup_tables:
            df = self._apply_lookup(df, lookup)

        # Fiscal calendar enrichment
        if self._add_fiscal_columns:
            df = self._add_fiscal_calendar(df)

        self.logger.info("enrichment_completed", columns_added=len(self._derived_columns))
        return df

    def _apply_lookup(self, df: DataFrame, lookup_config: dict) -> DataFrame:
        """Join with a lookup/dimension table."""
        spark = SparkSession.getActiveSession()
        lookup_table = lookup_config["table"]
        join_key = lookup_config["key"]
        select_columns = lookup_config.get("columns", ["*"])

        lookup_df = spark.table(lookup_table)

        if select_columns != ["*"]:
            lookup_df = lookup_df.select(join_key, *select_columns)

        df = df.join(
            F.broadcast(lookup_df),
            on=join_key,
            how="left",
        )

        self.logger.info(
            "lookup_applied",
            table=lookup_table,
            key=join_key,
        )
        return df

    def _add_fiscal_calendar(self, df: DataFrame) -> DataFrame:
        """Add fiscal year and quarter columns based on a date column."""
        # Detect date column
        from pyspark.sql.types import DateType, TimestampType

        date_cols = [
            f.name for f in df.schema.fields
            if isinstance(f.dataType, (DateType, TimestampType))
            and not f.name.startswith("_")
        ]

        if not date_cols:
            self.logger.warning("no_date_columns_for_fiscal")
            return df

        date_col = date_cols[0]
        start_month = self._fiscal_year_start_month

        df = df.withColumn(
            "_fiscal_year",
            F.when(
                F.month(F.col(date_col)) >= start_month,
                F.year(F.col(date_col)),
            ).otherwise(F.year(F.col(date_col)) - 1),
        )

        df = df.withColumn(
            "_fiscal_quarter",
            F.ceil((F.month(F.col(date_col)) - start_month + 12) % 12 / 3.0).cast("int"),
        )

        return df
