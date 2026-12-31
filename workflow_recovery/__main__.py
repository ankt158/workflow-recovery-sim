"""Command-line interface."""
import argparse
import json
import sys
from pathlib import Path
from .engine import WorkflowError, load_json, parse_workflow, run


def main(argv=None):
    parser = argparse.ArgumentParser(description="Simulate a recoverable dependency workflow.")
    parser.add_argument("workflow", type=Path)
    parser.add_argument("--checkpoint", type=Path)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--max-events", type=int, help="pause after this many new events")
    args = parser.parse_args(argv)
    try:
        if args.checkpoint is not None:
            same = args.workflow.resolve() == args.checkpoint.resolve()
            if not same and args.workflow.exists() and args.checkpoint.exists():
                same = args.workflow.samefile(args.checkpoint)
            if same:
                raise WorkflowError("checkpoint must not overwrite workflow")
        report = run(parse_workflow(load_json(args.workflow)), args.checkpoint,
                     args.resume, args.max_events)
    except (WorkflowError, OSError, RuntimeError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(report, indent=2))
    if report["interrupted"]:
        return 3
    return int(bool(report["summary"]["failed"] or report["summary"]["blocked"]))


if __name__ == "__main__":
    sys.exit(main())
