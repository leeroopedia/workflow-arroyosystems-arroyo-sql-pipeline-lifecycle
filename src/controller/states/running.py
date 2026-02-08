"""
Running state — monitors the pipeline during steady-state execution.

Mirrors Arroyo's Running state (crates/arroyo-controller/src/states/running.rs),
which loops monitoring worker heartbeats, triggering periodic checkpoints,
handling user stop requests, and detecting failures.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta
from typing import TYPE_CHECKING

from src.controller.states.base import State, StateTransition
from src.models.worker import WorkerStatus

if TYPE_CHECKING:
    from src.controller.job_context import JobContext

logger = logging.getLogger(__name__)


class RunningState(State):
    """
    Running state: monitor the executing pipeline.

    During this state the controller:
    1. Monitors worker heartbeats for failure detection.
    2. Triggers periodic checkpoint barriers at the configured interval.
    3. Collects metrics from workers.
    4. Handles user requests (stop, restart, rescale).

    Transitions:
    - CheckpointStopping: When user requests a checkpoint-then-stop.
    - Stopping: When user requests immediate/graceful stop.
    - Recovering: When a worker failure is detected.
    - Finishing: When all sources report completion (bounded sources).
    """

    @property
    def name(self) -> str:
        return "Running"

    def next(self, ctx: JobContext) -> StateTransition:
        logger.info("[%s] Entering Running state", ctx.job.job_id)

        ctx.job.start_time = datetime.utcnow()

        # Simulate steady-state monitoring loop
        checkpoint_count = 0
        checkpoint_interval = ctx.job.config.checkpoint_interval
        elapsed = timedelta(seconds=0)
        tick = timedelta(milliseconds=200)

        # Run a bounded simulation of the monitoring loop
        max_ticks = ctx.max_running_ticks
        for i in range(max_ticks):
            elapsed += tick

            # Check for stop request
            if ctx.stop_requested:
                logger.info("[%s] Stop requested, initiating shutdown", ctx.job.job_id)
                from src.controller.states.checkpoint_stopping import CheckpointStoppingState

                return StateTransition.advance(
                    self,
                    CheckpointStoppingState(),
                    "User requested stop",
                )

            # Check worker health
            unhealthy = [
                w
                for w in ctx.workers.values()
                if w.status == WorkerStatus.FAILED
            ]
            if unhealthy:
                worker_ids = [w.worker_id for w in unhealthy]
                logger.warning(
                    "[%s] Workers failed: %s — triggering recovery",
                    ctx.job.job_id,
                    worker_ids,
                )
                return StateTransition.error(
                    f"Worker failure detected: {worker_ids}"
                )

            # Trigger periodic checkpoints
            if elapsed >= checkpoint_interval * (checkpoint_count + 1):
                checkpoint_count += 1
                ctx.checkpoint_epochs.append(checkpoint_count)
                logger.info(
                    "[%s] Checkpoint epoch %d triggered at elapsed=%s",
                    ctx.job.job_id,
                    checkpoint_count,
                    elapsed,
                )

        # After simulation, if a stop was queued, transition
        if ctx.stop_requested:
            from src.controller.states.checkpoint_stopping import CheckpointStoppingState

            return StateTransition.advance(self, CheckpointStoppingState())

        # Otherwise, the pipeline runs until externally stopped
        logger.info(
            "[%s] Running state completed simulation: %d checkpoints taken",
            ctx.job.job_id,
            checkpoint_count,
        )

        # Default: transition to checkpoint-stopping for a clean shutdown
        from src.controller.states.checkpoint_stopping import CheckpointStoppingState

        return StateTransition.advance(
            self,
            CheckpointStoppingState(),
            "Simulation complete, initiating clean shutdown",
        )
