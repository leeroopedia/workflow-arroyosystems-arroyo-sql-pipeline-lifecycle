"""
Scheduling state — launches workers and assigns tasks.

Mirrors Arroyo's Scheduling state (crates/arroyo-controller/src/states/scheduling.rs).
Calculates required worker slots based on program parallelism, launches worker
processes via the scheduler, waits for workers to connect, computes task
assignments, and sends StartExecution commands to each worker.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from src.controller.states.base import State, StateTransition
from src.models.worker import TaskAssignment, Worker, WorkerStatus

if TYPE_CHECKING:
    from src.controller.job_context import JobContext

logger = logging.getLogger(__name__)


def _compute_slots_needed(ctx: JobContext) -> int:
    """
    Calculate the number of worker slots required for the job.

    Corresponds to ``slots_for_job`` in scheduling.rs:L59-L65, which returns
    the maximum parallelism across all operators in the program.
    """
    if ctx.program is None:
        return 0
    return ctx.program.max_parallelism


def _compute_assignments(
    workers: list[Worker],
    ctx: JobContext,
) -> list[TaskAssignment]:
    """
    Distribute operator subtasks across available workers using round-robin.

    Mirrors ``compute_assignments`` (scheduling.rs:L67-L93), which iterates
    over all operator nodes and assigns each subtask to a worker slot.

    Args:
        workers: List of connected workers with available slots.
        ctx: Job context containing the program graph.

    Returns:
        List of TaskAssignment objects mapping subtasks to workers.
    """
    if ctx.program is None:
        return []

    assignments: list[TaskAssignment] = []
    worker_idx = 0
    current_count = 0

    for node in ctx.program.nodes:
        for subtask_idx in range(node.parallelism):
            if worker_idx >= len(workers):
                worker_idx = 0
                current_count = 0

            assignments.append(
                TaskAssignment(
                    node_id=node.node_id,
                    subtask_idx=subtask_idx,
                    worker_id=workers[worker_idx].worker_id,
                    worker_addr=workers[worker_idx].address,
                )
            )
            current_count += 1

            if current_count >= workers[worker_idx].slots:
                worker_idx += 1
                current_count = 0

    return assignments


class SchedulingState(State):
    """
    Scheduling state: launch workers and assign tasks.

    Steps:
    1. Calculate required worker slots from program parallelism.
    2. Launch worker processes via the scheduler.
    3. Wait for workers to connect and report readiness.
    4. Compute task-to-worker assignments (round-robin).
    5. Send StartExecution commands with assignments to workers.
    6. Transition to Running state.
    """

    @property
    def name(self) -> str:
        return "Scheduling"

    def next(self, ctx: JobContext) -> StateTransition:
        logger.info("[%s] Entering Scheduling state", ctx.job.job_id)

        if ctx.program is None:
            return StateTransition.error("No program available for scheduling")

        # Step 1: Calculate required slots
        slots_needed = _compute_slots_needed(ctx)
        logger.info("[%s] Need %d worker slots", ctx.job.job_id, slots_needed)

        if slots_needed == 0:
            return StateTransition.error("Program requires 0 worker slots")

        # Step 2: Launch workers
        num_workers = max(1, slots_needed)
        slots_per_worker = max(1, ctx.program.total_subtasks // num_workers + 1)

        workers: list[Worker] = []
        for i in range(num_workers):
            worker = Worker(
                address=f"localhost:{9100 + i}",
                slots=slots_per_worker,
            )
            worker.status = WorkerStatus.CONNECTED
            workers.append(worker)
            logger.info(
                "[%s] Worker %s started at %s with %d slots",
                ctx.job.job_id,
                worker.worker_id,
                worker.address,
                worker.slots,
            )

        # Step 3: Workers are connected (simulated)
        ctx.workers = {w.worker_id: w for w in workers}

        # Step 4: Compute task assignments
        assignments = _compute_assignments(workers, ctx)
        logger.info(
            "[%s] Computed %d task assignments across %d workers",
            ctx.job.job_id,
            len(assignments),
            len(workers),
        )

        # Step 5: Distribute assignments to workers
        for assignment in assignments:
            worker = ctx.workers.get(assignment.worker_id)
            if worker:
                worker.assignments.append(assignment)

        for worker in workers:
            worker.status = WorkerStatus.RUNNING
            logger.debug(
                "[%s] Worker %s assigned %d tasks",
                ctx.job.job_id,
                worker.worker_id,
                len(worker.assignments),
            )

        # Step 6: Transition to Running
        logger.info("[%s] All workers running, transitioning to Running state", ctx.job.job_id)

        from src.controller.states.running import RunningState

        return StateTransition.advance(self, RunningState())
