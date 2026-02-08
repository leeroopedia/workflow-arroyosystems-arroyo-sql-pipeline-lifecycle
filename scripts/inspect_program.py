#!/usr/bin/env python3
"""
Compile a SQL query and inspect the resulting dataflow program.

This script demonstrates Steps 1-2 of the pipeline lifecycle: SQL compilation
and program inspection. It shows the operator graph, edges, parallelism
settings, and other program metadata.

Usage:
    python scripts/inspect_program.py "SELECT id, COUNT(*) FROM events GROUP BY id"
    python scripts/inspect_program.py --file query.sql --parallelism 4
    python scripts/inspect_program.py --help
"""

import argparse
import json
import sys
from datetime import timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.api.pipeline_api import PipelineAPI
from src.utils.display import print_pipeline_summary
from src.utils.logging_config import setup_logging


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "query",
        nargs="?",
        default=None,
        help="SQL query text to compile",
    )
    parser.add_argument(
        "--file",
        default=None,
        help="Path to a file containing the SQL query",
    )
    parser.add_argument(
        "--parallelism",
        type=int,
        default=1,
        help="Operator parallelism (default: 1)",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Output program as JSON instead of formatted text",
    )
    parser.add_argument(
        "--log-level",
        default="WARNING",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="Logging level (default: WARNING)",
    )

    args = parser.parse_args()
    setup_logging(args.log_level)

    if args.file:
        query = Path(args.file).read_text()
    elif args.query:
        query = args.query
    else:
        parser.error("Provide a SQL query as an argument or via --file")
        return

    api = PipelineAPI()

    try:
        pipeline = api.create_pipeline(
            name="inspect",
            query=query,
            parallelism=args.parallelism,
        )
    except ValueError as e:
        print(f"Compilation error: {e}", file=sys.stderr)
        sys.exit(1)

    program = api.get_program(pipeline.pipeline_id)
    assert program is not None

    if args.json:
        print(json.dumps(program.to_dict(), indent=2))
    else:
        print_pipeline_summary(pipeline, program)


if __name__ == "__main__":
    main()
