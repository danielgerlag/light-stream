"""Extract the completed LeaseCommands histories printed by TLC as JSON."""

import hashlib
import json
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def export_traces(log, destination, model_dir=None):
    traces = {}
    plan_counts = set()
    for line in log.read_text(encoding="utf-8").splitlines():
        if not line.startswith('"TRACE_JSON:'):
            continue
        decoded = json.loads(line)
        record = json.loads(decoded.removeprefix("TRACE_JSON:"))
        plan_counts.add(record["planCount"])
        history = record["history"]
        if not isinstance(history, list) or not history:
            raise ValueError("TLC exported an empty or invalid history")
        for item in history:
            if set(item) != {"command", "expected"} or set(item["expected"]) != {"new", "result"}:
                raise ValueError("Unexpected TLC trace schema")
            item["expected"]["new"].pop("receipts", None)
        traces[json.dumps(history, sort_keys=True)] = history
    if not traces:
        raise ValueError("No completed TLC histories found")
    if plan_counts != {len(traces)}:
        raise ValueError(f"Incomplete TLC histories: found {len(traces)}, expected {plan_counts}")
    inputs = model_dir or ROOT / "verification" / "tla"
    payload = {
        "format": 1,
        "model_sha256": hashlib.sha256((inputs / "LeaseCommands.tla").read_bytes()).hexdigest(),
        "config_sha256": hashlib.sha256((inputs / "LeaseCommands.cfg").read_bytes()).hexdigest(),
        "traces": [traces[key] for key in sorted(traces)],
    }
    destination.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return payload
