"""Tests for the controller state machine."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.api.sql_compiler import SQLCompiler
from src.controller.state_machine import StateMachine
from src.models.job import Job, JobConfig


class TestStateMachine:
    """Test the controller state machine lifecycle."""

    def _make_job_and_program(self, query="SELECT id FROM events", parallelism=1):
        compiler = SQLCompiler()
        result = compiler.compile(query, parallelism=parallelism)
        assert result.is_valid
        job = Job(config=JobConfig(pipeline_id="test_pipeline", parallelism=parallelism))
        return job, result.program

    def test_full_lifecycle(self):
        """The state machine traverses the full lifecycle to Stopped."""
        job, program = self._make_job_and_program()
        sm = StateMachine(job, program, max_running_ticks=50)
        ctx = sm.run(stop_after_running=True)

        assert ctx.job.state == "Stopped"
        assert "Compiling" in sm.state_history
        assert "Scheduling" in sm.state_history
        assert "Running" in sm.state_history
        assert "CheckpointStopping" in sm.state_history
        assert "Stopping" in sm.state_history
        assert "Stopped" in sm.state_history

    def test_state_order(self):
        """States are visited in the correct order."""
        job, program = self._make_job_and_program()
        sm = StateMachine(job, program, max_running_ticks=10)
        sm.run(stop_after_running=True)

        expected_order = [
            "Compiling",
            "Scheduling",
            "Running",
            "CheckpointStopping",
            "Stopping",
            "Stopped",
        ]
        assert sm.state_history == expected_order

    def test_workers_are_created(self):
        """Workers are created during the scheduling state."""
        job, program = self._make_job_and_program(parallelism=2)
        sm = StateMachine(job, program, max_running_ticks=10)
        ctx = sm.run(stop_after_running=True)

        assert len(ctx.workers) > 0

    def test_checkpoints_are_taken(self):
        """Checkpoints are recorded during the running state."""
        job, program = self._make_job_and_program()
        sm = StateMachine(job, program, max_running_ticks=200)
        ctx = sm.run(stop_after_running=True)

        # At least the final checkpoint should be taken
        assert len(ctx.checkpoint_epochs) >= 1

    def test_complex_query_lifecycle(self):
        """A complex query with window, filter, and aggregation completes successfully."""
        query = """
        INSERT INTO output
        SELECT window_start, COUNT(*)
        FROM TUMBLE(events, interval '1 minute')
        WHERE active = true
        GROUP BY window_start
        """
        job, program = self._make_job_and_program(query=query, parallelism=3)
        sm = StateMachine(job, program, max_running_ticks=10)
        ctx = sm.run(stop_after_running=True)

        assert ctx.job.state == "Stopped"
        assert len(program.nodes) >= 6  # source, watermark, filter, proj, window, agg, sink

    def test_workers_stopped_at_end(self):
        """All workers are in Stopped status after the state machine completes."""
        job, program = self._make_job_and_program()
        sm = StateMachine(job, program, max_running_ticks=10)
        ctx = sm.run(stop_after_running=True)

        from src.models.worker import WorkerStatus

        for worker in ctx.workers.values():
            assert worker.status == WorkerStatus.STOPPED
