#!/usr/bin/env python3
"""
Validate a SQL query without creating a pipeline.

This script demonstrates Step 1 of the pipeline lifecycle: SQL query
validation. It compiles the query and reports whether it's valid, along
with a summary of the resulting dataflow graph.

Usage:
    python scripts/validate_query.py "SELECT * FROM events WHERE status = 'active'"
    python scripts/validate_query.py --file query.sql
    python scripts/validate_query.py --help
"""

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.api.pipeline_api import PipelineAPI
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
        help="SQL query text to validate",
    )
    parser.add_argument(
        "--file",
        default=None,
        help="Path to a file containing the SQL query",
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
        result = api.validate_query(query)
    except ValueError as e:
        print(f"Error: {e}", file=sys.stderr)
        sys.exit(1)

    output = {
        "is_valid": result.is_valid,
        "errors": result.errors,
        "graph_summary": result.graph_summary,
    }

    print(json.dumps(output, indent=2))

    sys.exit(0 if result.is_valid else 1)


if __name__ == "__main__":
    main()
