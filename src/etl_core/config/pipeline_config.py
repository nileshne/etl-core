"""Pipeline configuration for ETL jobs."""

from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class MergeStrategy(str, Enum):
    """Supported merge strategies for target tables."""
    UPSERT = "upsert"
    SCD1 = "scd1"
    SCD2 = "scd2"
    APPEND = "append"
    OVERWRITE = "overwrite"


class DeduplicationStrategy(str, Enum):
    """Deduplication approaches."""
    EXACT = "exact"
    WINDOWED = "windowed"
    FUZZY = "fuzzy"


@dataclass
class TransformConfig:
    """Configuration for a transformation step."""
    name: str
    transformer_type: str
    params: dict = field(default_factory=dict)
    enabled: bool = True


@dataclass
class PipelineConfig:
    """Full ETL pipeline configuration."""
    pipeline_name: str
    source_table: str
    target_table: str
    merge_strategy: MergeStrategy = MergeStrategy.UPSERT
    key_columns: list[str] = field(default_factory=list)
    partition_columns: list[str] = field(default_factory=list)
    z_order_columns: list[str] = field(default_factory=list)
    target_partition_count: int = 200  # NPT-501: No more hardcoded values
    transformations: list[TransformConfig] = field(default_factory=list)
    dedup_strategy: Optional[DeduplicationStrategy] = None
    dedup_key_columns: list[str] = field(default_factory=list)
    dedup_order_column: Optional[str] = None
    optimize_after_merge: bool = True
    vacuum_retention_hours: int = 336  # 7 days
    enable_schema_evolution: bool = False
    tags: dict[str, str] = field(default_factory=dict)
