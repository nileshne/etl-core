"""Aggregation transformer for building summary and metric tables."""

from typing import Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from etl_core.transformers.base import BaseTransformer


class AggregationTransformer(BaseTransformer):
    """
    Produces aggregated DataFrames for analytics and reporting.

    Supports:
    - Group-by aggregations with multiple metrics
    - Rolling window aggregations
    - Pivoted aggregations
    - Running totals
    """

    def __init__(
        self,
        group_by_columns: list[str],
        aggregations: dict[str, list[str]],
        window_specs: Optional[list[dict]] = None,
        having_filter: Optional[str] = None,
    ) -> None:
        """
        Args:
            group_by_columns: Columns to group by.
            aggregations: Dict of column -> list of agg functions.
                          e.g. {"amount": ["sum", "avg", "count"]}
            window_specs: Optional window-based aggregations.
            having_filter: Optional SQL expression to filter groups.
        """
        super().__init__(name="AggregationTransformer")
        self._group_by = group_by_columns
        self._aggregations = aggregations
        self._window_specs = window_specs or []
        self._having_filter = having_filter

    def transform(self, df: DataFrame) -> DataFrame:
        """Apply aggregation transformations."""
        # Build aggregation expressions
        agg_exprs = []
        for col_name, funcs in self._aggregations.items():
            for func_name in funcs:
                agg_func = self._get_agg_function(func_name)
                alias = f"{col_name}_{func_name}"
                agg_exprs.append(agg_func(F.col(col_name)).alias(alias))

        # Apply group-by aggregation
        result_df = df.groupBy(*self._group_by).agg(*agg_exprs)

        # Apply HAVING filter
        if self._having_filter:
            result_df = result_df.filter(F.expr(self._having_filter))

        # Apply window aggregations
        for window_spec in self._window_specs:
            result_df = self._apply_window(result_df, window_spec)

        self.logger.info(
            "aggregation_completed",
            group_by=self._group_by,
            metrics=len(agg_exprs),
            output_rows=result_df.count(),
        )
        return result_df

    def _get_agg_function(self, func_name: str):
        """Map function name string to PySpark function."""
        mapping = {
            "sum": F.sum,
            "avg": F.avg,
            "mean": F.mean,
            "count": F.count,
            "min": F.min,
            "max": F.max,
            "stddev": F.stddev,
            "variance": F.variance,
            "first": F.first,
            "last": F.last,
            "count_distinct": F.countDistinct,
        }
        if func_name not in mapping:
            raise ValueError(f"Unsupported aggregation function: {func_name}")
        return mapping[func_name]

    def _apply_window(self, df: DataFrame, spec: dict) -> DataFrame:
        """Apply a window function aggregation."""
        from pyspark.sql.window import Window

        partition_cols = spec.get("partition_by", self._group_by)
        order_col = spec["order_by"]
        func_name = spec["function"]
        value_col = spec["column"]
        alias = spec.get("alias", f"{value_col}_{func_name}_window")
        rows_between = spec.get("rows_between", (-7, 0))

        window = (
            Window.partitionBy(*partition_cols)
            .orderBy(order_col)
            .rowsBetween(rows_between[0], rows_between[1])
        )

        agg_func = self._get_agg_function(func_name)
        df = df.withColumn(alias, agg_func(F.col(value_col)).over(window))

        return df
