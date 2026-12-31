"""Validate a workflow and compute deterministic execution events.

Tasks are simulations, not executable commands. No external actions occur.
"""
from __future__ import annotations
from dataclasses import dataclass
import hashlib
import heapq
import json
import re
from pathlib import Path
import tempfile
import os

MAX_TASKS = 250
MAX_ATTEMPTS = 20
MAX_JSON_BYTES = 16_000_000
NAME = re.compile(r"^[A-Za-z][A-Za-z0-9_.-]{0,63}$")


class WorkflowError(ValueError):
    """Invalid workflow, checkpoint or simulator configuration."""


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise WorkflowError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _reject_constant(value):
    raise WorkflowError(f"invalid JSON constant: {value}")


def load_json(path: Path):
    try:
        with path.open("rb") as f:
            data = f.read(MAX_JSON_BYTES + 1)
        if len(data) > MAX_JSON_BYTES:
            raise WorkflowError("JSON input exceeds size limit")
        return json.loads(data, object_pairs_hook=_unique_object,
                          parse_constant=_reject_constant)
    except (OSError, UnicodeError, json.JSONDecodeError, RecursionError) as exc:
        raise WorkflowError(f"cannot read JSON: {exc}") from exc


@dataclass(frozen=True)
class Task:
    id: str
    depends_on: tuple[str, ...]
    max_attempts: int
    fail_until: int


@dataclass(frozen=True)
class Workflow:
    tasks: tuple[Task, ...]
    order: tuple[str, ...]
    fingerprint: str


def _valid_name(value):
    return isinstance(value, str) and NAME.fullmatch(value) is not None


def _integer(value, low, high):
    return type(value) is int and low <= value <= high


def parse_workflow(raw) -> Workflow:
    if not isinstance(raw, dict) or set(raw) != {"version", "tasks"} or type(raw["version"]) is not int or raw["version"] != 1:
        raise WorkflowError("workflow must contain exactly version: 1 and tasks")
    entries = raw["tasks"]
    if not isinstance(entries, list) or not 1 <= len(entries) <= MAX_TASKS:
        raise WorkflowError(f"workflow must contain 1–{MAX_TASKS} tasks")
    mapping = {}
    for entry in entries:
        if not isinstance(entry, dict) or set(entry) - {"id", "depends_on", "max_attempts", "fail_until"}:
            raise WorkflowError("unrecognized task fields or invalid task object")
        ident = entry.get("id")
        deps = entry.get("depends_on", [])
        attempts = entry.get("max_attempts", 1)
        fails = entry.get("fail_until", 0)
        if not _valid_name(ident):
            raise WorkflowError("invalid task id")
        if ident in mapping:
            raise WorkflowError(f"duplicate task id: {ident}")
        if not isinstance(deps, list) or not all(_valid_name(d) for d in deps):
            raise WorkflowError(f"{ident}: invalid dependencies")
        if len(deps) != len(set(deps)) or ident in deps:
            raise WorkflowError(f"{ident}: duplicated dependency or self dependency")
        if not _integer(attempts, 1, MAX_ATTEMPTS) or not _integer(fails, 0, MAX_ATTEMPTS):
            raise WorkflowError(f"{ident}: invalid retry configuration")
        mapping[ident] = Task(ident, tuple(sorted(deps)), attempts, fails)
    outgoing = {t: [] for t in mapping}
    indegree = {}
    for ident, task in mapping.items():
        indegree[ident] = len(task.depends_on)
        for dep in task.depends_on:
            if dep not in mapping:
                raise WorkflowError(f"{ident}: unknown dependency {dep}")
            outgoing[dep].append(ident)
    ready = [t for t in mapping if indegree[t] == 0]
    heapq.heapify(ready)
    order = []
    while ready:
        ident = heapq.heappop(ready)
        order.append(ident)
        for child in outgoing[ident]:
            indegree[child] -= 1
            if indegree[child] == 0:
                heapq.heappush(ready, child)
    if len(order) != len(mapping):
        raise WorkflowError("dependency graph contains a cycle")
    tasks = tuple(mapping[t] for t in sorted(mapping))
    normalized = [{"id": t.id, "depends_on": t.depends_on,
                   "max_attempts": t.max_attempts, "fail_until": t.fail_until} for t in tasks]
    fingerprint = hashlib.sha256(json.dumps(
        {"version": 1, "tasks": normalized}, separators=(",", ":"), sort_keys=True
    ).encode()).hexdigest()
    return Workflow(tasks, tuple(order), fingerprint)


def events(workflow: Workflow):
    """Yield deterministic events in a single-worker topological order."""
    mapping = {t.id: t for t in workflow.tasks}
    terminal = {}
    seq = 0
    for ident in workflow.order:
        task = mapping[ident]
        blocked = [dep for dep in task.depends_on if terminal[dep] != "succeeded"]
        if blocked:
            seq += 1
            terminal[ident] = "blocked"
            yield {"sequence": seq, "task": ident, "attempt": 0,
                   "status": "blocked", "blocked_by": blocked}
            continue
        for attempt in range(1, task.max_attempts + 1):
            status = ("succeeded" if attempt > task.fail_until else
                      "failed" if attempt == task.max_attempts else "retry")
            seq += 1
            yield {"sequence": seq, "task": ident, "attempt": attempt, "status": status}
            if status != "retry":
                terminal[ident] = status
                break


def checkpoint_data(workflow, history):
    return {"version": 1, "workflow_sha256": workflow.fingerprint, "events": history}


def validate_checkpoint(workflow: Workflow, raw):
    """Return the history only if every event matches a canonical prefix."""
    if not isinstance(raw, dict) or set(raw) != {"version", "workflow_sha256", "events"} or type(raw["version"]) is not int or raw["version"] != 1:
        raise WorkflowError("invalid checkpoint format")
    if raw["workflow_sha256"] != workflow.fingerprint:
        raise WorkflowError("checkpoint workflow fingerprint does not match")
    history = raw["events"]
    if not isinstance(history, list):
        raise WorkflowError("checkpoint events must be a list")
    expected = events(workflow)
    for observed in history:
        candidate = next(expected, None)
        # Compare serialized representations to reject bools in numeric fields.
        if candidate is None or json.dumps(observed, sort_keys=True) != json.dumps(candidate, sort_keys=True):
            raise WorkflowError("checkpoint is not a valid event prefix")
    return history, expected


def save_checkpoint(path: Path, workflow: Workflow, history):
    """Replace checkpoint atomically on the same filesystem."""
    temp = None
    try:
        with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=path.parent,
                                         prefix=".workflow-", delete=False) as f:
            temp = Path(f.name)
            json.dump(checkpoint_data(workflow, history), f, separators=(",", ":"), allow_nan=False)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(temp, path)
    except OSError as exc:
        raise WorkflowError(f"cannot save checkpoint: {exc}") from exc
    finally:
        if temp is not None:
            temp.unlink(missing_ok=True)


def run(workflow: Workflow, checkpoint: Path | None = None,
        resume: bool = False, max_events: int | None = None):
    if max_events is not None and not _integer(max_events, 0, MAX_TASKS * MAX_ATTEMPTS):
        raise WorkflowError("max-events out of bounds")
    if resume:
        if checkpoint is None:
            raise WorkflowError("resume requires a checkpoint")
        history, remaining = validate_checkpoint(workflow, load_json(checkpoint))
    else:
        if checkpoint is not None and checkpoint.exists():
            raise WorkflowError("checkpoint already exists; use --resume or a new path")
        history, remaining = [], events(workflow)
        if checkpoint is not None:
            save_checkpoint(checkpoint, workflow, history)

    start = len(history)
    interrupted = False
    for event in remaining:
        if max_events is not None and len(history) - start >= max_events:
            interrupted = True
            break
        history.append(event)
        if checkpoint is not None:
            save_checkpoint(checkpoint, workflow, history)

    latest = {}
    for event in history:
        latest[event["task"]] = event["status"]
    states = {t.id: latest.get(t.id, "pending") for t in workflow.tasks}
    summary = {status: list(states.values()).count(status)
               for status in ("pending", "retry", "succeeded", "failed", "blocked")}
    return {"workflow_sha256": workflow.fingerprint, "interrupted": interrupted,
            "previous_events": start, "new_events": len(history) - start,
            "summary": summary, "states": states, "events": history}
