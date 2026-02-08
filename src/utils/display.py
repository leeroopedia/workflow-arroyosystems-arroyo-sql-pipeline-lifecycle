"""Display utilities for rendering pipeline lifecycle information."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from src.controller.job_context import JobContext
    from src.models.pipeline import Pipeline
    from src.models.program import LogicalProgram


def print_pipeline_summary(pipeline: Pipeline, program: LogicalProgram) -> None:
    """Print a formatted summary of a pipeline and its compiled program."""
    print()
    print("=" * 70)
    print(f"  Pipeline: {pipeline.name}")
    print("=" * 70)
    print(f"  ID:                 {pipeline.pipeline_id}")
    print(f"  Status:             {pipeline.status.value}")
    print(f"  Parallelism:        {pipeline.parallelism}")
    print(f"  Checkpoint Interval:{pipeline.checkpoint_interval}")
    print(f"  Preview:            {pipeline.preview}")
    print()
    print(f"  SQL Query:")
    for line in pipeline.query.strip().split("\n"):
        print(f"    {line}")
    print()
    print(f"  Compiled Program:")
    print(f"    Nodes: {len(program.nodes)}")
    for node in program.nodes:
        print(f"      [{node.node_id}] {node.operator_name} "
              f"(type={node.operator_type.value}, parallelism={node.parallelism})")
    print(f"    Edges: {len(program.edges)}")
    for edge in program.edges:
        print(f"      {edge.source_id} -> {edge.target_id} ({edge.edge_type.value})")
    print("=" * 70)
    print()


def print_state_history(state_history: list[str]) -> None:
    """Print the state machine transition history."""
    print()
    print("State Machine History:")
    print("  " + " -> ".join(state_history))
    print()


def print_execution_summary(ctx: JobContext) -> None:
    """Print a summary of the pipeline execution."""
    print()
    print("=" * 70)
    print("  Execution Summary")
    print("=" * 70)
    print(f"  Job ID:         {ctx.job.job_id}")
    print(f"  Final State:    {ctx.job.state}")
    print(f"  Start Time:     {ctx.job.start_time}")
    print(f"  Finish Time:    {ctx.job.finish_time}")
    print(f"  Workers Used:   {len(ctx.workers)}")
    print(f"  Checkpoints:    {len(ctx.checkpoint_epochs)}")
    if ctx.checkpoint_epochs:
        print(f"  Checkpoint Epochs: {ctx.checkpoint_epochs}")
    if ctx.job.failure_message:
        print(f"  Failure:        {ctx.job.failure_message}")
    print("=" * 70)
    print()
