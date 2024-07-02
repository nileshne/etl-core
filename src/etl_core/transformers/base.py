"""Base transformer interface and pipeline composition."""

from abc import ABC, abstractmethod
from typing import Optional

from pyspark.sql import DataFrame

from ingestion_framework.utils.logging import get_logger
from ingestion_framework.utils.metrics import MetricsCollector


class BaseTransformer(ABC):
    """
    Abstract base class for all ETL transformers.

    Transformers are composable units that take a DataFrame in
    and return a transformed DataFrame out.
    """

    def __init__(self, name: Optional[str] = None) -> None:
        self.name = name or self.__class__.__name__
        self.logger = get_logger(self.name)

    @abstractmethod
    def transform(self, df: DataFrame) -> DataFrame:
        """Apply transformation to the input DataFrame."""
        ...

    def then(self, next_transformer: "BaseTransformer") -> "TransformerPipeline":
        """Chain this transformer with another."""
        return TransformerPipeline([self, next_transformer])

    def __repr__(self) -> str:
        return f"{self.__class__.__name__}(name={self.name!r})"


class TransformerPipeline:
    """
    Ordered pipeline of transformers executed sequentially.

    Supports chaining via .then() and execution with metrics.
    """

    def __init__(self, transformers: Optional[list[BaseTransformer]] = None) -> None:
        self._transformers = transformers or []
        self.logger = get_logger("TransformerPipeline")

    def add(self, transformer: BaseTransformer) -> "TransformerPipeline":
        """Add a transformer to the pipeline."""
        self._transformers.append(transformer)
        return self

    def then(self, transformer: BaseTransformer) -> "TransformerPipeline":
        """Chain another transformer (alias for add)."""
        return self.add(transformer)

    def execute(self, df: DataFrame) -> DataFrame:
        """Execute all transformers in order."""
        self.logger.info(
            "pipeline_started",
            steps=len(self._transformers),
            step_names=[t.name for t in self._transformers],
        )

        current_df = df
        for i, transformer in enumerate(self._transformers):
            self.logger.info(
                "step_executing",
                step=i + 1,
                transformer=transformer.name,
                input_count=current_df.count(),
            )
            current_df = transformer.transform(current_df)
            self.logger.info(
                "step_completed",
                step=i + 1,
                transformer=transformer.name,
                output_count=current_df.count(),
            )

        self.logger.info("pipeline_completed", final_count=current_df.count())
        return current_df

    def __len__(self) -> int:
        return len(self._transformers)
