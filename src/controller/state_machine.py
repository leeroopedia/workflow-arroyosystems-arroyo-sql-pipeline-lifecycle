"""
State machine — drives the pipeline job through its lifecycle states.

Mirrors Arroyo's controller state machine loop
(crates/arroyo-controller/src/states/mod.rs), which repeatedly calls
``state.next(ctx)`` and processes the returned transition until the job
reaches a terminal state (Stopped, Finished, or Failed).
"""

from __future__ import annotations

import logging
from typing import Optional

from src.controller.job_context import JobContext
from src.controller.states.base import State, StateTransition, TransitionType
from src.controller.states.compiling import CompilingState
from src.models.job import Job
from src.models.pipeline import PipelineStatus
from src.models.program import LogicalProgram

logger = logging.getLogger(__name__)

# Map of state names to pipeline status values
_STATE_TO_STATUS = {
    "Compiling": PipelineStatus.COMPILING,
    "Scheduling": PipelineStatus.SCHEDULING,
    "Running": PipelineStatus.RUNNING,
    "CheckpointStopping": PipelineStatus.CHECKPOINT_STOPPING,
    "Stopping": PipelineStatus.STOPPING,
}


class StateMachine:
    """
    Controller state machine that drives a job through its lifecycle.

    The state machine starts in the Created/Compiling state and transitions
    through Scheduling, Running, CheckpointStopping, Stopping, and finally
    to Stopped. Each state performs its work and returns a transition
    indicating the next state.

    Example:
        >>> sm = StateMachine(job, program)
        >>> result = sm.run()
        >>> print(result.job.state)  # "Stopped"
    """

    def __init__(
        self,
        job: Job,
        program: LogicalProgram,
        max_running_ticks: int = 100,
    ) -> None:
        self._job = job
        self._program = program
        self._max_running_ticks = max_running_ticks
        self._state_history: list[str] = []

    @property
    def state_history(self) -> list[str]:
        """Return the list of states the machine has traversed."""
        return list(self._state_history)

    def run(self, stop_after_running: bool = True) -> JobContext:
        """
        Execute the state machine until a terminal state is reached.

        Args:
            stop_after_running: If True, automatically request a stop after
                the Running state simulation completes. This enables a full
                lifecycle demonstration without external stop signals.

        Returns:
            The final JobContext after the state machine terminates.
        """
        ctx = JobContext(
            job=self._job,
            program=self._program,
            max_running_ticks=self._max_running_ticks,
            stop_requested=stop_after_running,
        )

        current_state: State = CompilingState()
        self._state_history.append(current_state.name)
        ctx.job.state = current_state.name

        logger.info("Starting state machine for job %s", ctx.job.job_id)

        max_transitions = 20  # safety limit
        for _ in range(max_transitions):
            logger.info("State: %s", current_state.name)

            transition = current_state.next(ctx)

            if transition.transition_type == TransitionType.STOP:
                ctx.job.state = "Stopped"
                self._state_history.append("Stopped")
                logger.info(
                    "State machine stopped: %s. History: %s",
                    transition.message,
                    " -> ".join(self._state_history),
                )
                return ctx

            if transition.transition_type == TransitionType.ERROR:
                ctx.job.state = "Failed"
                ctx.job.failure_message = transition.message
                self._state_history.append("Failed")
                logger.error(
                    "State machine failed: %s. History: %s",
                    transition.message,
                    " -> ".join(self._state_history),
                )
                return ctx

            if transition.next_state is None:
                ctx.job.state = "Failed"
                ctx.job.failure_message = "No next state in advance transition"
                self._state_history.append("Failed")
                logger.error("Invalid transition: no next state")
                return ctx

            current_state = transition.next_state
            self._state_history.append(current_state.name)
            ctx.job.state = current_state.name

        # Safety: should not reach here
        ctx.job.state = "Failed"
        ctx.job.failure_message = "Exceeded maximum state transitions"
        logger.error("State machine exceeded maximum transitions")
        return ctx
