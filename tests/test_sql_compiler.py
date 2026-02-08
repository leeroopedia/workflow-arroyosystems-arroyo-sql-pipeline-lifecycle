"""Tests for the SQL compiler module."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.api.sql_compiler import SQLCompiler
from src.models.program import OperatorType


class TestSQLCompiler:
    """Test SQL compilation into logical programs."""

    def setup_method(self):
        self.compiler = SQLCompiler()

    def test_simple_select(self):
        """A simple SELECT FROM produces source, watermark, projection, and sink nodes."""
        result = self.compiler.compile("SELECT id FROM events")
        assert result.is_valid
        assert result.program is not None
        assert len(result.program.nodes) >= 3

        types = {n.operator_type for n in result.program.nodes}
        assert OperatorType.SOURCE in types
        assert OperatorType.SINK in types
        assert OperatorType.PROJECTION in types

    def test_select_with_filter(self):
        """A query with WHERE clause includes a filter operator."""
        result = self.compiler.compile(
            "SELECT id FROM events WHERE status = 'active'"
        )
        assert result.is_valid
        types = {n.operator_type for n in result.program.nodes}
        assert OperatorType.FILTER in types

    def test_select_with_group_by(self):
        """A query with GROUP BY includes an aggregate operator."""
        result = self.compiler.compile(
            "SELECT status, COUNT(*) FROM events GROUP BY status"
        )
        assert result.is_valid
        types = {n.operator_type for n in result.program.nodes}
        assert OperatorType.AGGREGATE in types

    def test_select_with_tumble_window(self):
        """A query with TUMBLE() includes a window operator."""
        result = self.compiler.compile(
            "SELECT window_start, COUNT(*) FROM TUMBLE(events, interval '1 minute') GROUP BY window_start"
        )
        assert result.is_valid
        types = {n.operator_type for n in result.program.nodes}
        assert OperatorType.WINDOW in types

    def test_select_with_join(self):
        """A query with JOIN includes a join operator."""
        result = self.compiler.compile(
            "SELECT a.id FROM events a JOIN users b ON a.user_id = b.id"
        )
        assert result.is_valid
        types = {n.operator_type for n in result.program.nodes}
        assert OperatorType.JOIN in types

    def test_insert_into(self):
        """An INSERT INTO query names the sink after the target table."""
        result = self.compiler.compile(
            "INSERT INTO output_table SELECT id FROM events"
        )
        assert result.is_valid
        sinks = result.program.get_sinks()
        assert len(sinks) == 1
        assert "output_table" in sinks[0].operator_name

    def test_parallelism_propagation(self):
        """Parallelism is applied to all operator nodes."""
        result = self.compiler.compile("SELECT id FROM events", parallelism=4)
        assert result.is_valid
        for node in result.program.nodes:
            assert node.parallelism == 4

    def test_empty_query_fails(self):
        """An empty query fails validation."""
        result = self.compiler.compile("")
        assert not result.is_valid
        assert len(result.errors) > 0

    def test_invalid_query_fails(self):
        """A query without SELECT or INSERT INTO fails."""
        result = self.compiler.compile("DROP TABLE events")
        assert not result.is_valid

    def test_validation_only(self):
        """Validation returns a summary without a full program."""
        result = self.compiler.validate("SELECT id FROM events")
        assert result.is_valid
        assert result.graph_summary is not None
        assert result.graph_summary["nodes"] > 0

    def test_edges_connect_nodes(self):
        """All edges reference valid node IDs."""
        result = self.compiler.compile(
            "SELECT status, COUNT(*) FROM events WHERE active = true GROUP BY status"
        )
        assert result.is_valid
        node_ids = {n.node_id for n in result.program.nodes}
        for edge in result.program.edges:
            assert edge.source_id in node_ids
            assert edge.target_id in node_ids
