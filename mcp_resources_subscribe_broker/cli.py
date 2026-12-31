"""CLI entrypoint for mcp-resources-subscribe-broker."""
import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

from .core import ResourceBrokerError, simulate_broker_workload


def _demo_payloads() -> List[Dict[str, Any]]:
    return [
        {
            "clients": [
                {"client_id": "editor-a", "allowed_globs": ["file:///repo/src/*"], "max_queue": 8, "debounce_ms": 100},
            ],
            "actions": [
                {"op": "subscribe", "client_id": "editor-a", "uri": "file:///repo/src/app.py"},
                {"op": "publish", "uri": "file:///repo/src/app.py", "timestamp_ms": 1000, "version": "v1"},
                {"op": "publish", "uri": "file:///repo/src/app.py", "timestamp_ms": 1050, "version": "v2"},
                {"op": "flush", "timestamp_ms": 1200},
            ],
        },
        {
            "clients": [
                {"client_id": "guest-b", "allowed_globs": ["file:///repo/docs/*"], "max_queue": 1, "debounce_ms": 50},
            ],
            "actions": [
                {"op": "subscribe", "client_id": "guest-b", "uri": "file:///repo/secrets/key.pem"},
                {"op": "subscribe", "client_id": "guest-b", "uri": "file:///repo/docs/a.md"},
                {"op": "subscribe", "client_id": "guest-b", "uri": "file:///repo/docs/b.md"},
                {"op": "publish", "uri": "file:///repo/docs/a.md", "timestamp_ms": 2000},
                {"op": "publish", "uri": "file:///repo/docs/b.md", "timestamp_ms": 2010},
                {"op": "flush", "timestamp_ms": 2100},
            ],
        },
    ]


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="mcp-resources-subscribe-broker",
        description="Simulate and audit MCP resource subscriptions, URI glob ACLs, coalescing, and backpressure.",
    )
    parser.add_argument("--demo", action="store_true", help="Run built-in valid and ACL/backpressure demos")
    parser.add_argument("--input", type=str, help="Path to JSON broker workload")
    parser.add_argument("--json", action="store_true", help="Emit JSON output")
    args = parser.parse_args(argv)

    if args.demo:
        reports = [simulate_broker_workload(item).to_dict() for item in _demo_payloads()]
        if args.json:
            print(json.dumps({"demo": True, "reports": reports}, indent=2))
        else:
            for idx, rep in enumerate(reports, start=1):
                m = rep["metrics"]
                print(
                    f"demo[{idx}] valid={rep['valid']} delivered={m['total_delivered']} "
                    f"coalesced={m['total_coalesced']} dropped={m['total_dropped']}"
                )
        return 0

    if not args.input:
        parser.error("Provide --input <path> or --demo")

    try:
        payload = json.loads(Path(args.input).read_text(encoding="utf-8"))
        report = simulate_broker_workload(payload)
    except (OSError, json.JSONDecodeError, ResourceBrokerError) as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 2

    if args.json:
        print(json.dumps(report.to_dict(), indent=2))
    else:
        print(
            f"valid={report.valid} delivered={report.metrics.total_delivered} "
            f"coalesced={report.metrics.total_coalesced} dropped={report.metrics.total_dropped}"
        )
        for f in report.findings:
            print(f"[{f.severity}] {f.code} ({f.client_id}): {f.message}")
    return 0 if report.valid else 1


if __name__ == "__main__":
    raise SystemExit(main())
