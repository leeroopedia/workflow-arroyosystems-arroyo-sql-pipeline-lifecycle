"""Job model representing a running instance of a pipeline."""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum
from typing import Optional


class StopMode(str, Enum):
    """How the pipeline should be stopped."""

    CHECKPOINT = "checkpoint"
    GRACEFUL = "graceful"
    IMMEDIATE = "immediate"
    FORCE = "force"
    NONE = "none"


@dataclass
class JobConfig:
    """
    Configuration for a pipeline job execution.

    Attributes:
        job_id: Unique identifier for this job run.
        pipeline_id: The pipeline this job belongs to.
        parallelism: Operator parallelism for this run.
        checkpoint_interval: Time between checkpoints.
        stop_mode: Requested stop behavior.
        ttl: Optional time-to-live for preview pipelines.
        restarts: Number of times this job has been restarted.
        run_id: Unique identifier for this specific run attempt.
    """

    pipeline_id: str
    parallelism: int = 1
    checkpoint_interval: timedelta = field(default_factory=lambda: timedelta(seconds=10))
    stop_mode: StopMode = StopMode.NONE
    ttl: Optional[timedelta] = None
    job_id: str = field(default_factory=lambda: f"job_{uuid.uuid4().hex[:12]}")
    restarts: int = 0
    run_id: int = 0


@dataclass
class Job:
    """
    A running instance of a pipeline.

    Attributes:
        config: Job configuration.
        state: Current state machine state name.
        start_time: When the job was started.
        finish_time: When the job completed (if applicable).
        failure_message: Error message if the job failed.
    """

    config: JobConfig
    state: str = "Created"
    start_time: Optional[datetime] = None
    finish_time: Optional[datetime] = None
    failure_message: Optional[str] = None

    @property
    def job_id(self) -> str:
        return self.config.job_id

    @property
    def is_terminal(self) -> bool:
        return self.state in ("Stopped", "Finished", "Failed")

    def to_dict(self) -> dict:
        """Serialize job metadata to a dictionary."""
        return {
            "job_id": self.config.job_id,
            "pipeline_id": self.config.pipeline_id,
            "state": self.state,
            "start_time": self.start_time.isoformat() if self.start_time else None,
            "finish_time": self.finish_time.isoformat() if self.finish_time else None,
            "failure_message": self.failure_message,
            "restarts": self.config.restarts,
        }
