"""Logical program model representing a compiled SQL dataflow graph."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Optional


class EdgeType(str, Enum):
    """Type of connection between operators in the dataflow graph."""

    FORWARD = "forward"
    SHUFFLE = "shuffle"
    BROADCAST = "broadcast"


class OperatorType(str, Enum):
    """Types of operators in the dataflow graph."""

    SOURCE = "source"
    SINK = "sink"
    FILTER = "filter"
    PROJECTION = "projection"
    AGGREGATE = "aggregate"
    JOIN = "join"
    WINDOW = "window"
    WATERMARK_GENERATOR = "watermark_generator"
    KEY_EXECUTOR = "key_executor"
    VALUE_EXECUTOR = "value_executor"


@dataclass
class LogicalNode:
    """
    A node in the logical dataflow graph, representing a single operator.

    Attributes:
        node_id: Unique integer ID within the graph.
        operator_id: String identifier for the operator instance.
        operator_name: Human-readable name of the operator.
        operator_type: The type of operator (source, sink, filter, etc.).
        parallelism: Number of parallel subtasks for this operator.
        config: Operator-specific configuration.
    """

    node_id: int
    operator_id: str
    operator_name: str
    operator_type: OperatorType
    parallelism: int = 1
    config: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict:
        return {
            "node_id": self.node_id,
            "operator_id": self.operator_id,
            "operator_name": self.operator_name,
            "operator_type": self.operator_type.value,
            "parallelism": self.parallelism,
        }


@dataclass
class LogicalEdge:
    """
    An edge in the logical dataflow graph, connecting two operators.

    Attributes:
        source_id: Node ID of the source operator.
        target_id: Node ID of the target operator.
        edge_type: How data flows between operators (forward, shuffle, broadcast).
        schema: Schema description of the data flowing on this edge.
    """

    source_id: int
    target_id: int
    edge_type: EdgeType = EdgeType.FORWARD
    schema: Optional[dict[str, Any]] = None

    def to_dict(self) -> dict:
        return {
            "source_id": self.source_id,
            "target_id": self.target_id,
            "edge_type": self.edge_type.value,
        }


@dataclass
class LogicalProgram:
    """
    A compiled SQL pipeline represented as a directed dataflow graph.

    The logical program is the output of SQL compilation. It contains a graph
    of operators (nodes) connected by data flow edges, along with metadata
    needed for execution.

    Attributes:
        nodes: List of operator nodes in the graph.
        edges: List of edges connecting operators.
        program_id: Unique identifier for this compiled program.
    """

    nodes: list[LogicalNode] = field(default_factory=list)
    edges: list[LogicalEdge] = field(default_factory=list)
    program_id: Optional[str] = None

    @property
    def max_parallelism(self) -> int:
        """Return the maximum parallelism across all operators."""
        if not self.nodes:
            return 0
        return max(node.parallelism for node in self.nodes)

    @property
    def total_subtasks(self) -> int:
        """Return the total number of subtasks across all operators."""
        return sum(node.parallelism for node in self.nodes)

    def get_sources(self) -> list[LogicalNode]:
        """Return all source operators."""
        return [n for n in self.nodes if n.operator_type == OperatorType.SOURCE]

    def get_sinks(self) -> list[LogicalNode]:
        """Return all sink operators."""
        return [n for n in self.nodes if n.operator_type == OperatorType.SINK]

    def to_dict(self) -> dict:
        return {
            "program_id": self.program_id,
            "nodes": [n.to_dict() for n in self.nodes],
            "edges": [e.to_dict() for e in self.edges],
            "max_parallelism": self.max_parallelism,
            "total_subtasks": self.total_subtasks,
        }
