"""Pipeline model representing a SQL streaming pipeline definition."""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum
from typing import Optional


class PipelineStatus(str, Enum):
    """Lifecycle status of a pipeline."""

    CREATED = "Created"
    COMPILING = "Compiling"
    SCHEDULING = "Scheduling"
    RUNNING = "Running"
    CHECKPOINT_STOPPING = "CheckpointStopping"
    STOPPING = "Stopping"
    STOPPED = "Stopped"
    FINISHING = "Finishing"
    FINISHED = "Finished"
    FAILING = "Failing"
    FAILED = "Failed"
    RECOVERING = "Recovering"


@dataclass
class Pipeline:
    """
    Represents an Arroyo SQL streaming pipeline.

    A pipeline is the top-level entity created when a user submits a SQL query.
    It contains the query text, configuration, and a reference to the compiled
    logical program.

    Attributes:
        pipeline_id: Unique public identifier for this pipeline.
        name: Human-readable pipeline name.
        query: The SQL query text defining the pipeline logic.
        parallelism: Number of parallel subtasks per operator.
        checkpoint_interval: Duration between periodic checkpoints.
        preview: Whether sinks are replaced with preview sinks.
        enable_sinks: Whether output sinks are active.
        status: Current lifecycle status of the pipeline.
        created_at: Timestamp when the pipeline was created.
    """

    name: str
    query: str
    parallelism: int = 1
    checkpoint_interval: timedelta = field(default_factory=lambda: timedelta(seconds=10))
    preview: bool = False
    enable_sinks: bool = True
    pipeline_id: str = field(default_factory=lambda: f"pl_{uuid.uuid4().hex[:12]}")
    status: PipelineStatus = PipelineStatus.CREATED
    created_at: datetime = field(default_factory=datetime.utcnow)
    job_id: Optional[str] = None

    def to_dict(self) -> dict:
        """Serialize pipeline metadata to a dictionary."""
        return {
            "pipeline_id": self.pipeline_id,
            "name": self.name,
            "query": self.query,
            "parallelism": self.parallelism,
            "checkpoint_interval_ms": int(self.checkpoint_interval.total_seconds() * 1000),
            "preview": self.preview,
            "enable_sinks": self.enable_sinks,
            "status": self.status.value,
            "created_at": self.created_at.isoformat(),
        }
