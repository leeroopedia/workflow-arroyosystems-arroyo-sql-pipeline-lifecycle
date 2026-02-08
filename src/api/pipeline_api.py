"""
Pipeline API — validates SQL queries, compiles them into logical programs,
and creates pipeline + job records.

This module mirrors Arroyo's REST API layer (crates/arroyo-api/src/pipelines.rs),
which receives SQL from users, delegates compilation to the planner, and persists
pipeline metadata.
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any, Optional

from src.api.sql_compiler import SQLCompiler, CompilationResult, ValidationResult
from src.models.job import Job, JobConfig
from src.models.pipeline import Pipeline, PipelineStatus
from src.models.program import LogicalProgram

logger = logging.getLogger(__name__)


@dataclass
class PipelineStore:
    """In-memory store for pipelines and jobs (simulates database)."""

    pipelines: dict[str, Pipeline] = field(default_factory=dict)
    jobs: dict[str, Job] = field(default_factory=dict)
    programs: dict[str, LogicalProgram] = field(default_factory=dict)


class PipelineAPI:
    """
    API for managing SQL streaming pipelines.

    Provides methods matching Arroyo's pipeline REST endpoints:
    - validate_query: Check SQL correctness without creating a pipeline
    - create_pipeline: Compile SQL and create a persistent pipeline + job
    - get_pipeline: Retrieve pipeline metadata
    - stop_pipeline: Request pipeline shutdown

    Example:
        >>> api = PipelineAPI()
        >>> result = api.validate_query("SELECT * FROM source_table")
        >>> if result.is_valid:
        ...     pipeline = api.create_pipeline("my_pipeline", "SELECT * FROM source_table")
    """

    def __init__(self, store: Optional[PipelineStore] = None) -> None:
        self._store = store or PipelineStore()
        self._compiler = SQLCompiler()

    def validate_query(
        self,
        query: str,
        udfs: Optional[list[dict[str, Any]]] = None,
    ) -> ValidationResult:
        """
        Validate a SQL query without creating a pipeline.

        Builds a schema provider, loads UDFs and connection tables, then parses
        and compiles the SQL to verify correctness.

        Args:
            query: SQL query text to validate.
            udfs: Optional list of UDF definitions to include.

        Returns:
            ValidationResult with is_valid flag and any errors.

        Raises:
            ValueError: If the query string is empty.
        """
        if not query or not query.strip():
            raise ValueError("Query text must not be empty")

        logger.info("Validating SQL query (length=%d chars)", len(query))
        return self._compiler.validate(query, udfs=udfs)

    def create_pipeline(
        self,
        name: str,
        query: str,
        parallelism: int = 1,
        checkpoint_interval: timedelta = timedelta(seconds=10),
        preview: bool = False,
        enable_sinks: bool = True,
        udfs: Optional[list[dict[str, Any]]] = None,
    ) -> Pipeline:
        """
        Create a new pipeline from a SQL query.

        Compiles the SQL into a logical program, persists the pipeline definition,
        and creates an associated job record.

        This mirrors Arroyo's ``create_pipeline_int`` function
        (crates/arroyo-api/src/pipelines.rs:L294-L457).

        Args:
            name: Human-readable pipeline name.
            query: SQL query text.
            parallelism: Number of parallel subtasks per operator.
            checkpoint_interval: Duration between checkpoints.
            preview: If True, replace sinks with preview sinks.
            enable_sinks: If True, enable output sinks.
            udfs: Optional UDF definitions.

        Returns:
            The created Pipeline object.

        Raises:
            ValueError: If the query fails validation.
        """
        logger.info("Creating pipeline '%s' with parallelism=%d", name, parallelism)

        # Step 1: Compile SQL into logical program
        compilation = self._compiler.compile(
            query, parallelism=parallelism, udfs=udfs
        )
        if not compilation.is_valid:
            raise ValueError(
                f"SQL compilation failed: {'; '.join(compilation.errors)}"
            )

        program = compilation.program
        assert program is not None

        # Step 2: Create pipeline record
        pipeline = Pipeline(
            name=name,
            query=query,
            parallelism=parallelism,
            checkpoint_interval=checkpoint_interval,
            preview=preview,
            enable_sinks=enable_sinks,
        )

        # Step 3: Create job record
        job_config = JobConfig(
            pipeline_id=pipeline.pipeline_id,
            parallelism=parallelism,
            checkpoint_interval=checkpoint_interval,
        )
        job = Job(config=job_config)
        pipeline.job_id = job.job_id

        # Step 4: Persist to store
        self._store.pipelines[pipeline.pipeline_id] = pipeline
        self._store.jobs[job.job_id] = job
        self._store.programs[pipeline.pipeline_id] = program

        logger.info(
            "Pipeline '%s' created: id=%s, job_id=%s, nodes=%d, edges=%d",
            name,
            pipeline.pipeline_id,
            job.job_id,
            len(program.nodes),
            len(program.edges),
        )

        return pipeline

    def get_pipeline(self, pipeline_id: str) -> Optional[Pipeline]:
        """Retrieve a pipeline by its ID."""
        return self._store.pipelines.get(pipeline_id)

    def get_job(self, job_id: str) -> Optional[Job]:
        """Retrieve a job by its ID."""
        return self._store.jobs.get(job_id)

    def get_program(self, pipeline_id: str) -> Optional[LogicalProgram]:
        """Retrieve the compiled program for a pipeline."""
        return self._store.programs.get(pipeline_id)

    def list_pipelines(self) -> list[Pipeline]:
        """List all pipelines."""
        return list(self._store.pipelines.values())

    def update_pipeline_status(
        self, pipeline_id: str, status: PipelineStatus
    ) -> None:
        """Update the status of a pipeline."""
        pipeline = self._store.pipelines.get(pipeline_id)
        if pipeline:
            pipeline.status = status
            logger.debug("Pipeline %s status -> %s", pipeline_id, status.value)
