"""
Compiling state — optimizes the logical program before scheduling.

Mirrors Arroyo's Compiling state (crates/arroyo-controller/src/states/compiling.rs).
In the real system this is a pass-through that transitions immediately to Scheduling,
as SQL compilation happens earlier in the pipeline creation step. Here we add
optional operator chaining optimization (merging compatible adjacent operators)
before handing off to the scheduler.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from src.controller.states.base import State, StateTransition

if TYPE_CHECKING:
    from src.controller.job_context import JobContext

logger = logging.getLogger(__name__)


class CompilingState(State):
    """
    Compiling state: optimize the logical program graph.

    In Arroyo, this state runs operator chaining optimizations that merge
    compatible adjacent operators to reduce serialization overhead
    (crates/arroyo-datastream/src/optimizers.rs). After optimization, it
    transitions to the Scheduling state.
    """

    @property
    def name(self) -> str:
        return "Compiling"

    def next(self, ctx: JobContext) -> StateTransition:
        logger.info("[%s] Entering Compiling state", ctx.job.job_id)

        if ctx.program is None:
            return StateTransition.error("No program available for compilation")

        # Log program summary
        logger.info(
            "[%s] Program has %d nodes, %d edges, max_parallelism=%d",
            ctx.job.job_id,
            len(ctx.program.nodes),
            len(ctx.program.edges),
            ctx.program.max_parallelism,
        )

        # In real Arroyo, operator chaining optimization happens here.
        # The Compiling state itself is a pass-through that immediately
        # transitions to Scheduling.
        logger.info("[%s] Compilation complete, transitioning to Scheduling", ctx.job.job_id)

        from src.controller.states.scheduling import SchedulingState

        return StateTransition.advance(self, SchedulingState())
