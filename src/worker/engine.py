"""
Execution engine — builds and runs the physical operator graph.

Mirrors Arroyo's worker engine (crates/arroyo-worker/src/engine.rs), which
converts a ``LogicalProgram`` into a physical graph of ``SubtaskNode``
instances connected by data channels, and spawns execution tasks.

Key functions modeled:
- ``Program::from_logical``: Convert logical graph to physical operators
- ``Engine::start``: Spawn subtask execution tasks and return a RunningEngine
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass, field
from typing import Any, Optional

from src.models.program import EdgeType, LogicalEdge, LogicalNode, LogicalProgram, OperatorType
from src.models.worker import TaskAssignment

logger = logging.getLogger(__name__)


@dataclass
class SubtaskInfo:
    """
    Information about a running subtask.

    Attributes:
        node_id: The operator node ID.
        subtask_idx: The subtask index.
        operator_name: Human-readable operator name.
        operator_type: The type of operator.
        status: Current execution status.
        records_processed: Number of records processed.
        checkpoints_completed: Number of checkpoints completed.
    """

    node_id: int
    subtask_idx: int
    operator_name: str
    operator_type: OperatorType
    status: str = "running"
    records_processed: int = 0
    checkpoints_completed: int = 0

    def to_dict(self) -> dict:
        return {
            "node_id": self.node_id,
            "subtask_idx": self.subtask_idx,
            "operator_name": self.operator_name,
            "operator_type": self.operator_type.value,
            "status": self.status,
            "records_processed": self.records_processed,
            "checkpoints_completed": self.checkpoints_completed,
        }


@dataclass
class RunningEngine:
    """
    Handle to a running execution engine.

    Attributes:
        engine_id: Unique identifier for this engine instance.
        subtasks: Map of (node_id, subtask_idx) to SubtaskInfo.
        is_running: Whether the engine is currently executing.
    """

    engine_id: str = field(default_factory=lambda: f"engine_{uuid.uuid4().hex[:8]}")
    subtasks: dict[tuple[int, int], SubtaskInfo] = field(default_factory=dict)
    is_running: bool = True

    @property
    def total_records(self) -> int:
        return sum(s.records_processed for s in self.subtasks.values())

    def stop(self) -> None:
        """Stop all subtasks."""
        for subtask in self.subtasks.values():
            subtask.status = "stopped"
        self.is_running = False
        logger.info("Engine %s stopped (%d subtasks)", self.engine_id, len(self.subtasks))

    def to_dict(self) -> dict:
        return {
            "engine_id": self.engine_id,
            "is_running": self.is_running,
            "subtask_count": len(self.subtasks),
            "total_records": self.total_records,
        }


class ExecutionEngine:
    """
    Builds and runs a physical execution graph from a logical program.

    Models Arroyo's engine (crates/arroyo-worker/src/engine.rs):
    - ``from_logical()``: Converts a LogicalProgram into physical subtask nodes
    - ``start()``: Spawns execution and returns a RunningEngine handle

    Example:
        >>> engine = ExecutionEngine()
        >>> engine.from_logical(program, assignments)
        >>> running = engine.start()
    """

    def __init__(self) -> None:
        self._program: Optional[LogicalProgram] = None
        self._assignments: list[TaskAssignment] = []
        self._subtasks: dict[tuple[int, int], SubtaskInfo] = {}

    def from_logical(
        self,
        program: LogicalProgram,
        assignments: list[TaskAssignment],
    ) -> None:
        """
        Convert a logical program into a physical execution plan.

        Instantiates concrete operator subtasks based on the logical graph
        and task assignments. This mirrors ``Program::from_logical``
        (engine.rs:L206-L358).

        Args:
            program: The compiled logical dataflow program.
            assignments: Task-to-worker assignment list.
        """
        self._program = program
        self._assignments = assignments

        # Build subtask instances from assignments
        node_lookup = {node.node_id: node for node in program.nodes}

        for assignment in assignments:
            node = node_lookup.get(assignment.node_id)
            if node is None:
                logger.warning("Assignment references unknown node %d", assignment.node_id)
                continue

            key = (assignment.node_id, assignment.subtask_idx)
            self._subtasks[key] = SubtaskInfo(
                node_id=assignment.node_id,
                subtask_idx=assignment.subtask_idx,
                operator_name=node.operator_name,
                operator_type=node.operator_type,
            )

        logger.info(
            "Built physical graph: %d subtasks from %d nodes",
            len(self._subtasks),
            len(program.nodes),
        )

    def start(self) -> RunningEngine:
        """
        Start executing the physical graph.

        Spawns subtask execution and returns a RunningEngine handle.
        This mirrors ``Engine::start`` (engine.rs:L515-L557).

        Returns:
            A RunningEngine handle for monitoring and control.
        """
        if not self._subtasks:
            raise RuntimeError("No subtasks to execute. Call from_logical() first.")

        running = RunningEngine(subtasks=dict(self._subtasks))

        logger.info(
            "Engine %s started with %d subtasks",
            running.engine_id,
            len(running.subtasks),
        )

        return running
