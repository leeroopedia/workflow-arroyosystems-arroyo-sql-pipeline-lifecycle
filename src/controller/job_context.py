"""
Job context — shared mutable state for the controller state machine.

Mirrors Arroyo's ``JobContext`` (crates/arroyo-controller/src/states/mod.rs),
which carries the job configuration, status, program, workers, scheduler, and
database connection through each state transition.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional

from src.models.job import Job
from src.models.program import LogicalProgram
from src.models.worker import Worker


@dataclass
class JobContext:
    """
    Mutable context passed through each state in the controller state machine.

    Attributes:
        job: The job being managed.
        program: The compiled logical program for the pipeline.
        workers: Map of worker_id to Worker instances.
        stop_requested: Whether a stop has been requested by the user.
        checkpoint_epochs: List of completed checkpoint epoch numbers.
        max_running_ticks: Maximum simulation ticks for the Running state.
    """

    job: Job
    program: Optional[LogicalProgram] = None
    workers: dict[str, Worker] = field(default_factory=dict)
    stop_requested: bool = False
    checkpoint_epochs: list[int] = field(default_factory=list)
    max_running_ticks: int = 100
