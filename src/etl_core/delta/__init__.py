"""Delta Lake table management utilities."""

from etl_core.delta.optimizer import DeltaOptimizer
from etl_core.delta.table_manager import DeltaTableManager

__all__ = ["DeltaOptimizer", "DeltaTableManager"]
