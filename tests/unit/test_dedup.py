"""Unit tests for deduplication transformers."""

import pytest


class TestExactDeduplicator:
    """Tests for ExactDeduplicator."""

    def test_removes_exact_duplicates(self):
        """Verify exact duplicate rows are removed."""
        pass

    def test_keeps_last_by_default(self):
        """Verify last record is kept when ordered."""
        pass

    def test_respects_key_columns(self):
        """Verify only specified key columns used for matching."""
        pass

    def test_logs_duplicate_count(self):
        """Verify duplicate count is logged for observability."""
        pass


class TestWindowedDeduplicator:
    """Tests for WindowedDeduplicator."""

    def test_dedup_within_window(self):
        """Verify duplicates removed within time window."""
        pass

    def test_keeps_across_windows(self):
        """Verify same key in different windows both kept."""
        pass

    def test_respects_window_duration(self):
        """Verify window size configuration works correctly."""
        pass
