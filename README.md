# GitContext

GitContext is an AI-powered software engineering intelligence platform. Its planned
architecture has one backend engine, with a web application and IDE integrations
using shared APIs. This repository currently contains the Python **Pipeline Core**
foundation; the web application, integrations, and backend orchestration are not
implemented yet.

## What exists today

The Pipeline Core provides:

- Declarative pipeline and stage definitions.
- Pipeline and stage execution models, with a state machine that validates transitions
  and retry rules.
- SQLite persistence for executions, stages, attempts, artifact metadata, and events.
- Definition snapshots and request idempotency in the persistence layer.
- Local filesystem artifact storage with atomic writes, checksum verification, and
  `ArtifactManager` coordinating byte storage with metadata persistence.

The core can create, validate, and persist execution records, but it does not execute
stages or run pipelines. Artifact bytes are stored on the local filesystem with integrity
verification and safe compensation for metadata persistence failures.
There are no third-party runtime dependencies.

## Requirements

- Python 3.11 or newer
- `pytest` to run the test suite

## Install and test

From the repository root:

```shell
python -m venv .venv
```

Activate the virtual environment, then install the development dependencies and run
the tests:

```shell
python -m pip install -e ".[dev]"
python -m pytest -q
```

Alternatively, install `pytest` directly with `python -m pip install pytest`.

## Quick example

Create and persist a pipeline execution and its stage records:

```python
from gitcontext.pipeline.core.definitions import (
    PipelineDefinition,
    PipelineType,
    StageDefinition,
)
from gitcontext.pipeline.persistence import SqlitePipelineRepository
from gitcontext.pipeline.state.state_manager import StateManager

definition = PipelineDefinition(
    "demo",
    PipelineType.INBOUND,
    (StageDefinition("fetch"), StageDefinition("parse")),
)
state_manager = StateManager()
execution = state_manager.new_pipeline_execution(
    definition,
    idempotency_key="request-1",
)

with SqlitePipelineRepository.open("gitcontext.db") as repository:
    repository.create_pipeline_execution(execution, definition=definition)
    repository.create_stage_executions(
        state_manager.new_stage_executions(definition, execution.execution_id)
    )
```

This example stores initial records only; it does not run either stage.
`SqlitePipelineRepository.open()` initializes the database if needed and closes it
when the context manager exits. Use `":memory:"` instead of a filename for an
in-memory database.

## Project structure

```text
gitcontext/
  pipeline/
    core/           pipeline and stage definitions, core errors
    state/          states, allowed transitions, StateManager
    execution/      pipeline, stage, attempt, and error models
    artifacts/      artifact metadata, errors, store abstraction,
                    filesystem backend, manager
    observability/  execution event model
    persistence/    repository interface, SQLite implementation, schema,
                    database handling, serialization, persistence errors
    definitions/    definitions package for future pipeline registrations
tests/
  pipeline/         model, state-machine, persistence, and artifact storage tests
docs/
  pipeline/
    README.md       Pipeline Core overview and design notes
    state-machine.md
    persistence.md
    artifact-storage.md
pyproject.toml      package metadata and pytest configuration
```

## Documentation

- [Pipeline Core overview](docs/pipeline/README.md)
- [State machine and retry rules](docs/pipeline/state-machine.md)
- [SQLite persistence](docs/pipeline/persistence.md)
- [Artifact storage](docs/pipeline/artifact-storage.md)
