# Building Temporal Workflows

A comprehensive skill for building production-grade Temporal workflows with the Python SDK. Covers core concepts through advanced features like signals, child workflows, versioning, and encrypted data converters.

## Install

```bash
brew install temporal
pip install "temporalio>=1.23.0"
```

## Learning Path

1. **[Core Concepts](reference/01-core-concepts.md)** — Workflows, Activities, Determinism, basic patterns
2. **[Signals, Queries & Updates](reference/02-signals-queries-updates.md)** — Interact with running workflows
3. **[Child Workflows](reference/03-child-workflows.md)** — Sub-orchestration and parallel children
4. **[Continue-As-New](reference/04-continue-as-new.md)** — Handle long-running workflows
5. **[Error Handling](reference/05-error-handling.md)** — Retries, timeouts, dead-letter queues
6. **[Testing](reference/06-testing.md)** — WorkflowEnvironment, mocking, time-skipping
7. **[Versioning](reference/07-versioning.md)** — Safe workflow code changes with `patched()`
8. **[Worker & Production](reference/08-worker-production.md)** — Heartbeating, graceful shutdown, Docker
9. **[Advanced](reference/09-advanced.md)** — Schedules, Interceptors, Data Converters
10. **[Troubleshooting](reference/10-troubleshooting.md)** — Diagnostic guide

## Quick Start

```bash
# Scaffold a new project
bash scripts/create-workflow.sh my-project
cd my-project && python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# Terminal 1: Start Temporal
temporal server start-dev

# Terminal 2: Start worker
python worker.py

# Terminal 3: Submit workflow
python starter.py
```

## Directory Structure

```
├── SKILL.md              # Quick reference card
├── reference/            # One authoritative file per topic
├── templates/            # Runnable copy-paste examples
└── scripts/              # Project scaffolding
```

## Templates

| File | Description |
|------|-------------|
| `templates/minimal-workflow.py` | Simplest runnable workflow |
| `templates/signals-workflow.py` | Approval flow with signals + queries |
| `templates/child-workflow.py` | Parent spawning child workflows |
| `templates/patterns.py` | Sequential, Parallel, DAG, Fan-out/Fan-in |
| `templates/testing-example.py` | WorkflowEnvironment tests |

## Links

- [Temporal Documentation](https://docs.temporal.io/)
- [Python SDK Reference](https://docs.temporal.io/develop/python)
- [Official Samples](https://github.com/temporalio/samples-python)
- [Temporal Web UI](http://localhost:8233) (when running `temporal server start-dev`)
