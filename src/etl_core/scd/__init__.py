"""Slowly Changing Dimension (SCD) implementations."""

from etl_core.scd.scd_type1 import SCDType1Merger
from etl_core.scd.scd_type2 import SCDType2Merger

__all__ = ["SCDType1Merger", "SCDType2Merger"]
