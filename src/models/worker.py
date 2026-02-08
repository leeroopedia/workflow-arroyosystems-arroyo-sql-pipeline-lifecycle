"""Worker model representing a pipeline execution worker process."""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Optional


class WorkerStatus(str, Enum):
    """Status of a worker process."""

    STARTING = "Starting"
    CONNECTED = "Connected"
    RUNNING = "Running"
    STOPPING = "Stopping"
    STOPPED = "Stopped"
    FAILED = "Failed"


@dataclass
class TaskAssignment:
    """
    Assignment of an operator subtask to a specific worker.

    Attributes:
        node_id: The operator node ID.
        subtask_idx: The subtask index within the operator.
        worker_id: The assigned worker's ID.
        worker_addr: Network address of the assigned worker.
    """

    node_id: int
    subtask_idx: int
    worker_id: str
    worker_addr: str

    def to_dict(self) -> dict:
        return {
            "node_id": self.node_id,
            "subtask_idx": self.subtask_idx,
            "worker_id": self.worker_id,
            "worker_addr": self.worker_addr,
        }


@dataclass
class Worker:
    """
    A worker process that executes pipeline operator subtasks.

    Workers are launched by the scheduler and communicate with the controller
    via gRPC. Each worker can handle multiple subtasks based on its slot count.

    Attributes:
        worker_id: Unique identifier for this worker.
        address: Network address for gRPC communication.
        slots: Number of subtask slots available on this worker.
        status: Current worker status.
        assignments: Task assignments given to this worker.
        last_heartbeat: Timestamp of the last heartbeat received.
    """

    address: str
    slots: int = 1
    worker_id: str = field(default_factory=lambda: f"worker_{uuid.uuid4().hex[:8]}")
    status: WorkerStatus = WorkerStatus.STARTING
    assignments: list[TaskAssignment] = field(default_factory=list)
    last_heartbeat: Optional[datetime] = None

    @property
    def is_healthy(self) -> bool:
        """Check if the worker is responding to heartbeats."""
        if self.last_heartbeat is None:
            return self.status == WorkerStatus.STARTING
        from datetime import timedelta

        return (datetime.utcnow() - self.last_heartbeat) < timedelta(seconds=30)

    def to_dict(self) -> dict:
        return {
            "worker_id": self.worker_id,
            "address": self.address,
            "slots": self.slots,
            "status": self.status.value,
            "assignments": [a.to_dict() for a in self.assignments],
            "is_healthy": self.is_healthy,
        }
