"""
Stopping state — sends stop commands to workers and waits for graceful shutdown.

Mirrors Arroyo's Stopping state (crates/arroyo-controller/src/states/stopping.rs).
Sends stop signals to all workers, waits for them to finish processing
and flush pending data to sinks, then transitions to the Stopped terminal state.
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import TYPE_CHECKING

from src.controller.states.base import State, StateTransition
from src.models.worker import WorkerStatus

if TYPE_CHECKING:
    from src.controller.job_context import JobContext

logger = logging.getLogger(__name__)


class StoppingState(State):
    """
    Stopping state: gracefully shut down all workers.

    Steps:
    1. Send stop command to each worker.
    2. Wait for workers to finish processing and report completion.
    3. Clean up worker resources.
    4. Transition to the Stopped terminal state.
    """

    @property
    def name(self) -> str:
        return "Stopping"

    def next(self, ctx: JobContext) -> StateTransition:
        logger.info("[%s] Entering Stopping state", ctx.job.job_id)

        # Send stop commands to all workers
        for worker_id, worker in ctx.workers.items():
            if worker.status in (WorkerStatus.RUNNING, WorkerStatus.CONNECTED):
                logger.info(
                    "[%s] Sending stop command to worker %s",
                    ctx.job.job_id,
                    worker_id,
                )
                worker.status = WorkerStatus.STOPPING

        # Simulate waiting for workers to finish
        for worker_id, worker in ctx.workers.items():
            worker.status = WorkerStatus.STOPPED
            worker.assignments.clear()
            logger.info(
                "[%s] Worker %s stopped successfully",
                ctx.job.job_id,
                worker_id,
            )

        ctx.job.finish_time = datetime.utcnow()

        logger.info(
            "[%s] All workers stopped. Pipeline shutdown complete.",
            ctx.job.job_id,
        )

        return StateTransition.stop("Pipeline stopped successfully")
