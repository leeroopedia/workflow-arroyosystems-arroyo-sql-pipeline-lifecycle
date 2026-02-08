#!/usr/bin/env python3
"""
Run the full SQL pipeline lifecycle from query to shutdown.

This is the primary entry point for demonstrating Arroyo's SQL pipeline
lifecycle. It walks through all 7 steps:

  1. SQL Query Validation
  2. Pipeline Creation
  3. Job Compilation
  4. Worker Scheduling
  5. Task Assignment & Execution Start
  6. Steady State Processing (with periodic checkpoints)
  7. Pipeline Shutdown

Usage:
    python scripts/run_pipeline.py
    python scripts/run_pipeline.py --query "SELECT id, name FROM events WHERE status = 'active'"
    python scripts/run_pipeline.py --config config/pipeline_config.yaml
    python scripts/run_pipeline.py --parallelism 4 --checkpoint-interval 5000
    python scripts/run_pipeline.py --help
"""

import argparse
import logging
import sys
from datetime import timedelta
from pathlib import Path

# Add project root to path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.api.pipeline_api import PipelineAPI
from src.controller.state_machine import StateMachine
from src.models.job import Job, JobConfig
from src.utils.display import print_execution_summary, print_pipeline_summary, print_state_history
from src.utils.logging_config import setup_logging

logger = logging.getLogger(__name__)

DEFAULT_QUERY = """\
INSERT INTO output_sink
SELECT
    window_start,
    window_end,
    vendor_id,
    COUNT(*) as trip_count,
    AVG(total_amount) as avg_amount
FROM TUMBLE(taxi_rides, interval '1 minute')
WHERE total_amount > 0
GROUP BY window_start, window_end, vendor_id\
"""


def load_config(config_path: str) -> dict:
    """Load pipeline configuration from a YAML file."""
    try:
        import yaml

        with open(config_path) as f:
            return yaml.safe_load(f) or {}
    except ImportError:
        logger.warning("PyYAML not installed; ignoring config file %s", config_path)
        return {}
    except FileNotFoundError:
        logger.warning("Config file not found: %s", config_path)
        return {}


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--name",
        default="demo_pipeline",
        help="Pipeline name (default: demo_pipeline)",
    )
    parser.add_argument(
        "--query",
        default=None,
        help="SQL query text. If not provided, uses a built-in demo query.",
    )
    parser.add_argument(
        "--parallelism",
        type=int,
        default=2,
        help="Operator parallelism (default: 2)",
    )
    parser.add_argument(
        "--checkpoint-interval",
        type=int,
        default=10000,
        help="Checkpoint interval in milliseconds (default: 10000)",
    )
    parser.add_argument(
        "--max-ticks",
        type=int,
        default=100,
        help="Max simulation ticks for the Running state (default: 100)",
    )
    parser.add_argument(
        "--config",
        default=None,
        help="Path to YAML configuration file",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="Logging level (default: INFO)",
    )

    args = parser.parse_args()
    setup_logging(args.log_level)

    # Load config from file if provided
    config = {}
    if args.config:
        config = load_config(args.config)

    query = args.query or config.get("query", DEFAULT_QUERY)
    name = config.get("name", args.name)
    parallelism = config.get("parallelism", args.parallelism)
    checkpoint_ms = config.get("checkpoint_interval_ms", args.checkpoint_interval)
    max_ticks = config.get("max_running_ticks", args.max_ticks)

    logger.info("=" * 70)
    logger.info("Arroyo SQL Pipeline Lifecycle — Full Demonstration")
    logger.info("=" * 70)

    # ── Step 1: SQL Query Validation ────────────────────────────────────
    logger.info("Step 1: Validating SQL query...")
    api = PipelineAPI()
    validation = api.validate_query(query)
    if not validation.is_valid:
        logger.error("Query validation failed: %s", validation.errors)
        sys.exit(1)
    logger.info("Query validation passed: %s", validation.graph_summary)

    # ── Step 2: Pipeline Creation ───────────────────────────────────────
    logger.info("Step 2: Creating pipeline '%s'...", name)
    pipeline = api.create_pipeline(
        name=name,
        query=query,
        parallelism=parallelism,
        checkpoint_interval=timedelta(milliseconds=checkpoint_ms),
    )
    program = api.get_program(pipeline.pipeline_id)
    assert program is not None
    print_pipeline_summary(pipeline, program)

    # ── Steps 3–7: Controller State Machine ─────────────────────────────
    logger.info("Steps 3-7: Starting controller state machine...")
    job = api.get_job(pipeline.job_id)
    assert job is not None

    sm = StateMachine(job=job, program=program, max_running_ticks=max_ticks)
    ctx = sm.run(stop_after_running=True)

    # Update pipeline status
    api.update_pipeline_status(
        pipeline.pipeline_id,
        pipeline.status,
    )

    # ── Results ─────────────────────────────────────────────────────────
    print_state_history(sm.state_history)
    print_execution_summary(ctx)

    if ctx.job.state == "Stopped":
        logger.info("Pipeline lifecycle completed successfully!")
        sys.exit(0)
    else:
        logger.error("Pipeline ended in unexpected state: %s", ctx.job.state)
        sys.exit(1)


if __name__ == "__main__":
    main()
