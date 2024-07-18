"""Deduplication strategies for data pipelines."""

from etl_core.dedup.exact_dedup import ExactDeduplicator
from etl_core.dedup.windowed_dedup import WindowedDeduplicator

__all__ = ["ExactDeduplicator", "WindowedDeduplicator"]
