import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from mcp_resources_subscribe_broker import (
    ResourceBrokerError,
    SubscribeBroker,
    __version__,
    simulate_broker_workload,
)
from mcp_resources_subscribe_broker.cli import main


class TestMcpResourcesSubscribeBroker(unittest.TestCase):
    def test_version_and_acl_enforcement(self):
        self.assertEqual(__version__, "0.1.0")
        broker = SubscribeBroker()
        broker.register_client("c1", ["file:///workspace/public/*"])
        self.assertTrue(broker.subscribe("c1", "file:///workspace/public/readme.md"))
        self.assertFalse(broker.subscribe("c1", "file:///workspace/private/env"))
        self.assertEqual(broker.metrics.total_subscribe_denied, 1)
        self.assertEqual(broker.findings[0].code, "URI_ACL_DENIED")

    def test_debounce_coalescing(self):
        broker = SubscribeBroker()
        broker.register_client("c1", ["file:///app/*"], debounce_ms=100)
        broker.subscribe("c1", "file:///app/index.ts")
        broker.publish_update("file:///app/index.ts", 1000, version="1")
        broker.publish_update("file:///app/index.ts", 1040, version="2")
        broker.publish_update("file:///app/index.ts", 1080, version="3")
        self.assertEqual(broker.flush(1120), [])
        notes = broker.flush(1200)
        self.assertEqual(len(notes), 1)
        self.assertEqual(notes[0].coalesced_count, 3)
        self.assertEqual(notes[0].payload["method"], "notifications/resources/updated")
        self.assertEqual(notes[0].payload["params"]["_meta"]["version"], "3")
        self.assertEqual(broker.metrics.total_coalesced, 2)

    def test_backpressure_drop_oldest_and_newest(self):
        broker = SubscribeBroker()
        broker.register_client("old", ["mem://*"], max_queue=2, debounce_ms=100, drop_policy="drop_oldest")
        broker.register_client("new", ["mem://*"], max_queue=2, debounce_ms=100, drop_policy="drop_newest")
        for u in ("mem://a", "mem://b", "mem://c"):
            broker.subscribe("old", u)
            broker.subscribe("new", u)
            broker.publish_update(u, 1000)

        self.assertEqual(broker.metrics.total_dropped, 2)
        notes = broker.flush(1200)
        old_uris = [n.uri for n in notes if n.client_id == "old"]
        new_uris = [n.uri for n in notes if n.client_id == "new"]
        self.assertEqual(old_uris, ["mem://b", "mem://c"])
        self.assertEqual(new_uris, ["mem://a", "mem://b"])

    def test_unsubscribe_clears_queue(self):
        broker = SubscribeBroker()
        broker.register_client("c1", ["mem://*"], debounce_ms=50)
        broker.subscribe("c1", "mem://item")
        broker.publish_update("mem://item", 500)
        self.assertTrue(broker.unsubscribe("c1", "mem://item"))
        self.assertEqual(broker.flush(700), [])
        self.assertFalse(broker.unsubscribe("c1", "mem://item"))
        self.assertEqual(broker.findings[-1].code, "UNSUBSCRIBE_NOT_FOUND")

    def test_invalid_inputs_raise_error(self):
        with self.assertRaises(ResourceBrokerError):
            simulate_broker_workload({"clients": "bad", "actions": []})
        broker = SubscribeBroker()
        with self.assertRaises(ResourceBrokerError):
            broker.register_client("c1", ["mem://*"], max_queue=0)

    def test_cli_demo_and_input_file(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = main(["--demo", "--json"])
        self.assertEqual(rc, 0)
        data = json.loads(buf.getvalue())
        self.assertTrue(data["reports"][0]["valid"])
        self.assertFalse(data["reports"][1]["valid"])

        payload = {
            "clients": [{"client_id": "cli", "allowed_globs": ["file:///ok/*"], "debounce_ms": 10}],
            "actions": [
                {"op": "subscribe", "client_id": "cli", "uri": "file:///ok/a.txt"},
                {"op": "publish", "uri": "file:///ok/a.txt", "timestamp_ms": 10},
                {"op": "flush", "timestamp_ms": 50},
            ],
        }
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "workload.json"
            p.write_text(json.dumps(payload), encoding="utf-8")
            out = io.StringIO()
            with redirect_stdout(out):
                rc2 = main(["--input", str(p), "--json"])
            self.assertEqual(rc2, 0)
            rep = json.loads(out.getvalue())
            self.assertTrue(rep["valid"])
            self.assertEqual(rep["metrics"]["total_delivered"], 1)


if __name__ == "__main__":
    unittest.main()
