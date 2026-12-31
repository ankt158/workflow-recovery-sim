# Workflow Recovery Simulator

An offline Python CLI for exploring dependency orchestration, deterministic task failures, bounded retries and restart-safe checkpoints. Use it to reason about recovery semantics in data pipelines and agent workflows without deploying workers, databases, cloud resources or external services.

## Features

- Validates a directed acyclic graph (DAG): unknown dependencies, duplicate task IDs/dependencies, cycles and invalid retry settings are rejected.
- Single-worker scheduling uses a deterministic topological order with lexical tie-breaking.
- Each task can fail its first N attempts, retry within its configured limit, then either succeed or fail permanently.
- Permanently failed or blocked prerequisites block dependants transitively; independent work continues.
- A versioned, atomically replaced JSON checkpoint records events after each transition. Resume verifies the workflow fingerprint and validates the entire event prefix before continuing; completed simulation steps are not appended again.
- A JSON report and distinct exit codes make the simulator scriptable in CI.

## Run locally

Python 3.11+; there are no third-party runtime dependencies. From the repository root:

```sh
python -m workflow_recovery examples/retry-recovery.json
python -m unittest discover -s tests -v
```

The package manifest also defines an optional installation entry point, `workflow-recovery`, when setuptools is available.

### Demonstrate an interrupted run and recovery

```sh
python -m workflow_recovery examples/retry-recovery.json --checkpoint checkpoint.json --max-events 4
# exits 3: paused deliberately
python -m workflow_recovery examples/retry-recovery.json --checkpoint checkpoint.json --resume
# exits 0: all five tasks succeeded, 4 previous + 4 new events
```

Use a new checkpoint filename for a fresh run: an existing checkpoint is deliberately protected unless `--resume` is supplied. A completed checkpoint can be resumed idempotently, returning zero new events. Modifying the workflow (other than equivalent ordering/default changes) rejects resume.

Try the independent-branch failure example:

```sh
python -m workflow_recovery examples/permanent-failure.json
# exits 1: 1 succeeded, 1 failed, 2 blocked
```

The output is JSON containing the workflow SHA-256 fingerprint, interruption flag, previous/new event counts, status aggregation, individual task states and chronological event history.

| Exit code | Meaning |
| --- | --- |
| 0 | All tasks succeeded |
| 1 | Completed workflow has failed or blocked tasks |
| 2 | Invalid input, checkpoint or command arguments |
| 3 | Deliberate interruption (more events remain) |

## Input format

```json
{
  "version": 1,
  "tasks": [
    {"id": "extract"},
    {"id": "validate", "depends_on": ["extract"], "max_attempts": 3, "fail_until": 1},
    {"id": "publish", "depends_on": ["validate"]}
  ]
}
```

Task IDs must be unique, start with an ASCII letter, and contain no more than 64 ASCII letters, digits, dots, underscores or hyphens. Each `depends_on` references a known task. It defaults to an empty list. `max_attempts` counts the initial attempt, defaults to 1 and ranges from 1 to 20. `fail_until` defaults to 0 and ranges from 0 to 20. A task with `fail_until >= max_attempts` fails permanently.

Maximum 250 tasks and 16 MB JSON input; duplicate keys and non-finite JSON values are rejected. Unknown object keys are rejected rather than silently ignored.

## Architecture

```text
workflow.json
  -> strict JSON decoding and DAG validation
  -> normalized workflow + SHA-256 fingerprint
  -> deterministic event generator
     -> checkpoint validation and atomic event-prefix persistence
     -> per-task state and summary report
```

- `workflow_recovery/engine.py`: input validation, heap-based topological sort, event generator, canonical fingerprint and recovery.
- `workflow_recovery/__main__.py`: command parsing, protected checkpoint path, report and exit codes.
- `examples/`: entirely synthetic workflows.
- `tests/`: unit and subprocess tests covering retry, permanent failure, transitive blocking, invalid graphs, checkpoint corruption, equivalent fingerprints, protection against accidental overwrite and actual CLI exit codes.

The scheduler computes a single-worker deterministic topological ordering before execution; retries are immediate within that order. Each emitted event represents a simulated state transition, not actual execution. Checkpoints are prefix-validated against replayed expected events rather than trusting arbitrary stored states.

## Limitations and extensions

This is a simulation, not a production orchestrator. It does **not** run shell commands, call APIs, persist task outputs, implement real backoff timing, model concurrency, guarantee exactly-once external side effects or provide authorization. Fingerprints detect workflow drift but are not authentication signatures. The checkpoint is intended for a single local writer; atomic file replacement and file fsync protect completed writes under normal operation, but the containing directory is not fsynced, so crash durability is not guaranteed. History is rewritten after each event and replayed on resume, so a production system should use transactional storage and an append-only durable event log.

A next step could be a virtual-time retry/backoff scheduler, resource-constrained parallel workers, or a benchmark comparing full-history persistence and an append-only journal.

## License and attribution

MIT. This portfolio prototype was developed with AI assistance and uses synthetic examples only. It does not claim production deployment, customer adoption, or unaided human authorship.
