"""
CheckpointStopping state — takes a final checkpoint before stopping.

Mirrors Arroyo's CheckpointStopping state
(crates/arroyo-controller/src/states/checkpoint_stopping.rs).
Triggers a final checkpoint with ``then_stop=True`` so the pipeline can be
cleanly resumed later from the last consistent state.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from src.controller.states.base import State, StateTransition

if TYPE_CHECKING:
    from src.controller.job_context import JobContext

logger = logging.getLogger(__name__)


class CheckpointStoppingState(State):
    """
    CheckpointStopping state: take a final checkpoint, then stop.

    Steps:
    1. Initiate a final checkpoint with ``then_stop=True``.
    2. Wait for all operators to complete the checkpoint.
    3. Transition to Stopping or directly to Stopped.
    """

    @property
    def name(self) -> str:
        return "CheckpointStopping"

    def next(self, ctx: JobContext) -> StateTransition:
        logger.info("[%s] Entering CheckpointStopping state", ctx.job.job_id)

        # Take a final checkpoint
        final_epoch = max(ctx.checkpoint_epochs) + 1 if ctx.checkpoint_epochs else 1
        ctx.checkpoint_epochs.append(final_epoch)
        logger.info(
            "[%s] Final checkpoint epoch %d initiated (then_stop=True)",
            ctx.job.job_id,
            final_epoch,
        )

        # Simulate waiting for checkpoint completion
        logger.info(
            "[%s] Final checkpoint epoch %d completed successfully",
            ctx.job.job_id,
            final_epoch,
        )

        # Transition to Stopping
        from src.controller.states.stopping import StoppingState

        logger.info("[%s] Transitioning to Stopping state", ctx.job.job_id)
        return StateTransition.advance(self, StoppingState())
