# Arroyo SQL Pipeline Lifecycle

> A Python implementation modeling the end-to-end lifecycle of a SQL streaming pipeline in Arroyo — from query submission through compilation, scheduling, execution with periodic checkpointing, to graceful shutdown.

## Overview

### What is this?

This project models how [Arroyo](https://github.com/ArroyoSystems/arroyo), a distributed stream processing engine, manages a SQL pipeline from creation to shutdown. It walks through the complete 7-step lifecycle: validating a SQL query, compiling it into a dataflow graph, scheduling workers, assigning tasks, processing data with periodic checkpoints, and shutting down cleanly.

### Why use this?

Understanding how a streaming SQL engine orchestrates pipelines internally is valuable for:

- **Learning** how distributed stream processors work under the hood
- **Prototyping** pipeline orchestration logic before implementing it in a production system
- **Testing** state machine designs for job lifecycle management
- **Documenting** the Arroyo pipeline lifecycle in executable form

Without this workflow, understanding the pipeline lifecycle requires reading across 15+ Rust source files spanning multiple crates in the Arroyo codebase.

### When to use this?

Use this when you want to:

- Understand how Arroyo processes a SQL query end-to-end
- See the controller state machine transitions in action
- Experiment with different SQL queries and observe the resulting operator graphs
- Study how task-to-worker assignment and checkpoint scheduling work

**Example use cases:**
- Learning how streaming SQL engines compile queries into dataflow graphs
- Understanding the state machine pattern used in distributed job management
- Exploring how operator parallelism and task assignment work
- Studying checkpoint-based fault tolerance design

---

## Quick Start

### Prerequisites

- Python 3.10+

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-arroyosystems-arroyo-sql-pipeline-lifecycle.git
cd workflow-arroyosystems-arroyo-sql-pipeline-lifecycle
pip install -r requirements.txt
```

### Basic Usage

```bash
# Run the full pipeline lifecycle with the built-in demo query
python scripts/run_pipeline.py

# Run with a custom SQL query
python scripts/run_pipeline.py --query "SELECT id, name FROM events WHERE status = 'active'"

# Run with a windowed aggregation query and higher parallelism
python scripts/run_pipeline.py \
  --query "INSERT INTO output SELECT window_start, COUNT(*) FROM TUMBLE(events, interval '1 minute') GROUP BY window_start" \
  --parallelism 4

# Validate a query without running it
python scripts/validate_query.py "SELECT id FROM events"

# Inspect the compiled dataflow program
python scripts/inspect_program.py "SELECT status, COUNT(*) FROM events GROUP BY status" --json
```

---

## Project Structure

```
workflow-arroyosystems-arroyo-sql-pipeline-lifecycle/
├── README.md
├── requirements.txt
├── .gitignore
├── config/
│   └── pipeline_config.yaml        # Default pipeline configuration
├── src/
│   ├── __init__.py
│   ├── api/                         # Pipeline REST API layer
│   │   ├── __init__.py
│   │   ├── pipeline_api.py          # Pipeline CRUD and validation
│   │   └── sql_compiler.py          # SQL to dataflow graph compiler
│   ├── controller/                  # Controller state machine
│   │   ├── __init__.py
│   │   ├── job_context.py           # Shared state for the state machine
│   │   ├── state_machine.py         # State machine driver
│   │   └── states/                  # Individual state implementations
│   │       ├── __init__.py
│   │       ├── base.py              # State interface and transitions
│   │       ├── compiling.py         # Step 3: Job compilation
│   │       ├── scheduling.py        # Step 4: Worker scheduling
│   │       ├── running.py           # Step 6: Steady-state monitoring
│   │       ├── checkpoint_stopping.py  # Step 7a: Final checkpoint
│   │       └── stopping.py          # Step 7b: Worker shutdown
│   ├── models/                      # Domain models
│   │   ├── __init__.py
│   │   ├── pipeline.py              # Pipeline definition
│   │   ├── job.py                   # Job execution instance
│   │   ├── program.py               # Logical dataflow program
│   │   └── worker.py                # Worker and task assignment
│   ├── worker/                      # Worker execution engine
│   │   ├── __init__.py
│   │   └── engine.py                # Physical graph builder and runner
│   └── utils/                       # Shared utilities
│       ├── __init__.py
│       ├── logging_config.py        # Structured logging setup
│       └── display.py               # Formatted output helpers
├── scripts/
│   ├── run_pipeline.py              # Full lifecycle entry point
│   ├── validate_query.py            # SQL validation only
│   └── inspect_program.py           # Compile and inspect a program
└── tests/
    ├── __init__.py
    ├── test_sql_compiler.py         # SQL compilation tests
    ├── test_state_machine.py        # State machine lifecycle tests
    └── test_pipeline_api.py         # Pipeline API tests
```

**Why this structure?**

The repository mirrors the architecture of Arroyo itself, organized by the same component boundaries:

- **`src/api/`** corresponds to `crates/arroyo-api/` — the REST API that receives SQL queries and manages pipelines
- **`src/controller/states/`** corresponds to `crates/arroyo-controller/src/states/` — the state machine that drives each job through its lifecycle
- **`src/worker/`** corresponds to `crates/arroyo-worker/` — the execution engine that runs operator subtasks
- **`src/models/`** captures the domain objects (Pipeline, Job, LogicalProgram, Worker) that flow between components

This makes it straightforward to cross-reference the Python implementation with the original Rust source code.

---

## Configuration

Configuration can be provided via CLI arguments or a YAML config file.

### Key Parameters

| Parameter | CLI Flag | Description | Default |
|-----------|----------|-------------|---------|
| `name` | `--name` | Pipeline name | `demo_pipeline` |
| `query` | `--query` | SQL query text | Built-in demo query |
| `parallelism` | `--parallelism` | Subtasks per operator | `2` |
| `checkpoint_interval_ms` | `--checkpoint-interval` | ms between checkpoints | `10000` |
| `max_running_ticks` | `--max-ticks` | Simulation ticks for Running state | `100` |
| `log_level` | `--log-level` | Logging verbosity | `INFO` |

### Using a Config File

```bash
python scripts/run_pipeline.py --config config/pipeline_config.yaml
```

Edit `config/pipeline_config.yaml` to customize the default query, parallelism, and checkpoint settings.

---

## Detailed Usage

### Step-by-Step Guide

The pipeline lifecycle follows 7 steps, matching Arroyo's controller state machine:

**Step 1 — SQL Query Validation** (`src/api/sql_compiler.py`)

The SQL query is parsed and checked for correctness. Source/sink tables, windowing functions (TUMBLE, HOP, SESSION), filters, joins, and aggregations are identified.

**Step 2 — Pipeline Creation** (`src/api/pipeline_api.py`)

The validated SQL is compiled into a `LogicalProgram` — a directed graph of operators. A Pipeline record and Job record are created and persisted.

**Step 3 — Job Compilation** (`src/controller/states/compiling.py`)

The controller state machine picks up the job and enters the Compiling state. In real Arroyo, operator chaining optimizations run here.

**Step 4 — Worker Scheduling** (`src/controller/states/scheduling.py`)

The required number of worker slots is calculated from the program's parallelism. Workers are launched and connected.

**Step 5 — Task Assignment & Execution Start** (`src/controller/states/scheduling.py`)

Operator subtasks are distributed across workers using round-robin assignment. Workers receive their assignments and start execution.

**Step 6 — Steady State Processing** (`src/controller/states/running.py`)

The controller monitors the running pipeline: triggering periodic checkpoints, checking worker heartbeats, and watching for stop requests.

**Step 7 — Pipeline Shutdown** (`src/controller/states/checkpoint_stopping.py`, `stopping.py`)

A final checkpoint is taken (for clean resume capability), stop commands are sent to workers, and the pipeline transitions to Stopped.

### Advanced Options

```bash
# Verbose logging to see all state transitions
python scripts/run_pipeline.py --log-level DEBUG

# High parallelism with fast checkpoints
python scripts/run_pipeline.py --parallelism 8 --checkpoint-interval 2000

# Inspect the operator graph as JSON
python scripts/inspect_program.py \
  "SELECT a.id, b.name FROM events a JOIN users b ON a.uid = b.id WHERE a.active = true" \
  --parallelism 4 --json
```

---

## Development

### Running Tests

```bash
pytest tests/ -v
```

### Code Style

The project uses standard Python conventions:
- Type hints on all function signatures
- Docstrings on all public classes and methods
- `logging` module for structured output

---

## References

- [Arroyo GitHub Repository](https://github.com/ArroyoSystems/arroyo) — the original Rust streaming SQL engine
- [Arroyo Documentation](https://doc.arroyo.dev) — official docs and tutorials
- [Getting Started Guide](https://doc.arroyo.dev/getting-started) — how to run Arroyo locally
- [First Pipeline Tutorial](https://doc.arroyo.dev/tutorial/first-pipeline) — create your first streaming pipeline

### Key Source Files in Arroyo

| Component | Source File | Description |
|-----------|------------|-------------|
| Pipeline API | `crates/arroyo-api/src/pipelines.rs` | SQL validation and pipeline CRUD |
| SQL Planner | `crates/arroyo-planner/src/lib.rs` | SQL to logical plan compilation |
| State Machine | `crates/arroyo-controller/src/states/mod.rs` | Controller state definitions |
| Compiling | `crates/arroyo-controller/src/states/compiling.rs` | Compilation state |
| Scheduling | `crates/arroyo-controller/src/states/scheduling.rs` | Worker scheduling and task assignment |
| Running | `crates/arroyo-controller/src/states/running.rs` | Steady-state monitoring |
| Stopping | `crates/arroyo-controller/src/states/stopping.rs` | Graceful shutdown |
| Engine | `crates/arroyo-worker/src/engine.rs` | Physical execution graph |

---

## License

MIT
