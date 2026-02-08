"""
SQL Compiler — parses and compiles SQL queries into logical dataflow programs.

This module simulates Arroyo's SQL compilation pipeline, which uses DataFusion
with streaming extensions (crates/arroyo-planner/src/lib.rs). It parses SQL
queries referencing connection tables and produces a LogicalProgram—a directed
graph of operators connected by data-flow edges.
"""

from __future__ import annotations

import logging
import re
import uuid
from dataclasses import dataclass, field
from typing import Any, Optional

from src.models.program import (
    EdgeType,
    LogicalEdge,
    LogicalNode,
    LogicalProgram,
    OperatorType,
)

logger = logging.getLogger(__name__)

# Simple SQL pattern matching for demonstration purposes.
# In real Arroyo, this is handled by DataFusion's SQL parser with custom extensions.
_SELECT_RE = re.compile(r"\bSELECT\b", re.IGNORECASE)
_FROM_RE = re.compile(r"\bFROM\s+(\w+)", re.IGNORECASE)
_WHERE_RE = re.compile(r"\bWHERE\b", re.IGNORECASE)
_GROUP_BY_RE = re.compile(r"\bGROUP\s+BY\b", re.IGNORECASE)
_JOIN_RE = re.compile(r"\bJOIN\s+(\w+)", re.IGNORECASE)
_INSERT_INTO_RE = re.compile(r"\bINSERT\s+INTO\s+(\w+)", re.IGNORECASE)
_TUMBLE_RE = re.compile(r"\bTUMBLE\s*\(", re.IGNORECASE)
_HOP_RE = re.compile(r"\bHOP\s*\(", re.IGNORECASE)
_SESSION_RE = re.compile(r"\bSESSION\s*\(", re.IGNORECASE)


@dataclass
class ValidationResult:
    """Result of SQL query validation."""

    is_valid: bool
    errors: list[str] = field(default_factory=list)
    graph_summary: Optional[dict[str, Any]] = None


@dataclass
class CompilationResult:
    """Result of SQL query compilation."""

    is_valid: bool
    errors: list[str] = field(default_factory=list)
    program: Optional[LogicalProgram] = None


class SQLCompiler:
    """
    Compiles SQL queries into logical dataflow programs.

    The compiler parses SQL text, identifies sources, sinks, operators, and
    windowing constructs, then builds a directed graph of LogicalNodes
    connected by LogicalEdges.

    In real Arroyo, this is handled by:
    - ``parse_and_get_program`` (crates/arroyo-planner/src/lib.rs:L551-L562)
    - ``ArroyoSchemaProvider`` for table resolution
    - DataFusion for SQL parsing and logical plan generation
    """

    def __init__(self) -> None:
        self._node_counter = 0

    def _next_node_id(self) -> int:
        self._node_counter += 1
        return self._node_counter

    def validate(
        self,
        query: str,
        udfs: Optional[list[dict[str, Any]]] = None,
    ) -> ValidationResult:
        """
        Validate a SQL query without producing a full program.

        Args:
            query: SQL query text.
            udfs: Optional UDF definitions.

        Returns:
            ValidationResult indicating whether the query is valid.
        """
        errors = self._check_syntax(query)
        if errors:
            return ValidationResult(is_valid=False, errors=errors)

        # Attempt a trial compilation
        result = self.compile(query, udfs=udfs)
        if not result.is_valid:
            return ValidationResult(is_valid=False, errors=result.errors)

        return ValidationResult(
            is_valid=True,
            graph_summary={
                "nodes": len(result.program.nodes) if result.program else 0,
                "edges": len(result.program.edges) if result.program else 0,
            },
        )

    def compile(
        self,
        query: str,
        parallelism: int = 1,
        udfs: Optional[list[dict[str, Any]]] = None,
    ) -> CompilationResult:
        """
        Compile a SQL query into a LogicalProgram.

        Args:
            query: SQL query text.
            parallelism: Default parallelism for operators.
            udfs: Optional UDF definitions.

        Returns:
            CompilationResult with the compiled program or errors.
        """
        self._node_counter = 0
        errors = self._check_syntax(query)
        if errors:
            return CompilationResult(is_valid=False, errors=errors)

        try:
            program = self._build_program(query, parallelism)
            logger.info(
                "Compiled SQL into program with %d nodes and %d edges",
                len(program.nodes),
                len(program.edges),
            )
            return CompilationResult(is_valid=True, program=program)
        except Exception as e:
            logger.error("Compilation failed: %s", e)
            return CompilationResult(is_valid=False, errors=[str(e)])

    def _check_syntax(self, query: str) -> list[str]:
        """Run basic syntax checks on the SQL query."""
        errors: list[str] = []
        stripped = query.strip()

        if not stripped:
            errors.append("Query must not be empty")
            return errors

        if not _SELECT_RE.search(stripped) and not _INSERT_INTO_RE.search(stripped):
            errors.append(
                "Query must contain a SELECT or INSERT INTO statement"
            )

        return errors

    def _build_program(self, query: str, parallelism: int) -> LogicalProgram:
        """
        Build a logical dataflow program from a SQL query.

        Analyzes the query to identify sources, transformations, windowing,
        joins, and sinks, then constructs a directed operator graph.
        """
        nodes: list[LogicalNode] = []
        edges: list[LogicalEdge] = []

        # Extract source tables
        sources = _FROM_RE.findall(query)
        join_tables = _JOIN_RE.findall(query)
        all_sources = list(dict.fromkeys(sources + join_tables))  # deduplicate preserving order

        # Extract sink table
        sink_match = _INSERT_INTO_RE.search(query)
        sink_name = sink_match.group(1) if sink_match else "preview_sink"

        # Detect query features
        has_filter = bool(_WHERE_RE.search(query))
        has_aggregation = bool(_GROUP_BY_RE.search(query))
        has_join = bool(join_tables)
        has_tumble = bool(_TUMBLE_RE.search(query))
        has_hop = bool(_HOP_RE.search(query))
        has_session = bool(_SESSION_RE.search(query))
        has_window = has_tumble or has_hop or has_session

        # Build source nodes
        source_node_ids: list[int] = []
        for table_name in all_sources:
            node_id = self._next_node_id()
            nodes.append(
                LogicalNode(
                    node_id=node_id,
                    operator_id=f"source_{table_name}_{uuid.uuid4().hex[:6]}",
                    operator_name=f"Source: {table_name}",
                    operator_type=OperatorType.SOURCE,
                    parallelism=parallelism,
                    config={"table_name": table_name},
                )
            )
            source_node_ids.append(node_id)

        # Add watermark generators after each source
        watermark_ids: list[int] = []
        for src_id in source_node_ids:
            wm_id = self._next_node_id()
            nodes.append(
                LogicalNode(
                    node_id=wm_id,
                    operator_id=f"watermark_{uuid.uuid4().hex[:6]}",
                    operator_name="WatermarkGenerator",
                    operator_type=OperatorType.WATERMARK_GENERATOR,
                    parallelism=parallelism,
                )
            )
            edges.append(LogicalEdge(source_id=src_id, target_id=wm_id, edge_type=EdgeType.FORWARD))
            watermark_ids.append(wm_id)

        prev_ids = watermark_ids

        # Add join operator if query has a JOIN
        if has_join and len(prev_ids) >= 2:
            join_id = self._next_node_id()
            nodes.append(
                LogicalNode(
                    node_id=join_id,
                    operator_id=f"join_{uuid.uuid4().hex[:6]}",
                    operator_name="Join",
                    operator_type=OperatorType.JOIN,
                    parallelism=parallelism,
                )
            )
            for pid in prev_ids:
                edges.append(
                    LogicalEdge(source_id=pid, target_id=join_id, edge_type=EdgeType.SHUFFLE)
                )
            prev_ids = [join_id]

        # Add filter operator if WHERE clause is present
        if has_filter:
            filter_id = self._next_node_id()
            nodes.append(
                LogicalNode(
                    node_id=filter_id,
                    operator_id=f"filter_{uuid.uuid4().hex[:6]}",
                    operator_name="Filter",
                    operator_type=OperatorType.FILTER,
                    parallelism=parallelism,
                )
            )
            for pid in prev_ids:
                edges.append(
                    LogicalEdge(source_id=pid, target_id=filter_id, edge_type=EdgeType.FORWARD)
                )
            prev_ids = [filter_id]

        # Add projection operator
        proj_id = self._next_node_id()
        nodes.append(
            LogicalNode(
                node_id=proj_id,
                operator_id=f"projection_{uuid.uuid4().hex[:6]}",
                operator_name="Projection",
                operator_type=OperatorType.PROJECTION,
                parallelism=parallelism,
            )
        )
        for pid in prev_ids:
            edges.append(
                LogicalEdge(source_id=pid, target_id=proj_id, edge_type=EdgeType.FORWARD)
            )
        prev_ids = [proj_id]

        # Add window operator if windowing is present
        if has_window:
            window_type = "tumble" if has_tumble else ("hop" if has_hop else "session")
            win_id = self._next_node_id()
            nodes.append(
                LogicalNode(
                    node_id=win_id,
                    operator_id=f"window_{uuid.uuid4().hex[:6]}",
                    operator_name=f"Window({window_type})",
                    operator_type=OperatorType.WINDOW,
                    parallelism=parallelism,
                    config={"window_type": window_type},
                )
            )
            for pid in prev_ids:
                edges.append(
                    LogicalEdge(source_id=pid, target_id=win_id, edge_type=EdgeType.SHUFFLE)
                )
            prev_ids = [win_id]

        # Add aggregation operator if GROUP BY is present
        if has_aggregation:
            agg_id = self._next_node_id()
            nodes.append(
                LogicalNode(
                    node_id=agg_id,
                    operator_id=f"aggregate_{uuid.uuid4().hex[:6]}",
                    operator_name="Aggregate",
                    operator_type=OperatorType.AGGREGATE,
                    parallelism=parallelism,
                )
            )
            for pid in prev_ids:
                edges.append(
                    LogicalEdge(source_id=pid, target_id=agg_id, edge_type=EdgeType.SHUFFLE)
                )
            prev_ids = [agg_id]

        # Add sink node
        sink_id = self._next_node_id()
        nodes.append(
            LogicalNode(
                node_id=sink_id,
                operator_id=f"sink_{sink_name}_{uuid.uuid4().hex[:6]}",
                operator_name=f"Sink: {sink_name}",
                operator_type=OperatorType.SINK,
                parallelism=parallelism,
                config={"table_name": sink_name},
            )
        )
        for pid in prev_ids:
            edges.append(
                LogicalEdge(source_id=pid, target_id=sink_id, edge_type=EdgeType.FORWARD)
            )

        return LogicalProgram(
            nodes=nodes,
            edges=edges,
            program_id=f"prog_{uuid.uuid4().hex[:12]}",
        )
