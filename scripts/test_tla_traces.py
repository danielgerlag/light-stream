import json
import tempfile
import unittest
from pathlib import Path

from scripts.tla_traces import export_traces


class TraceExportTests(unittest.TestCase):
    def test_extracts_tlc_json_and_deduplicates(self):
        history = [{"command": {"op": "restart"}, "expected": {"new": {}, "result": "restart"}}]
        line = json.dumps("TRACE_JSON:" + json.dumps({"planCount": 1, "history": history}))
        with tempfile.TemporaryDirectory() as temporary:
            source = Path(temporary) / "tlc.log"
            destination = Path(temporary) / "traces.json"
            source.write_text(line + "\n" + line + "\n", encoding="utf-8")
            payload = export_traces(source, destination)
            self.assertEqual(payload["traces"], [history])
            self.assertEqual(json.loads(destination.read_text())["format"], 1)

    def test_incomplete_terminal_histories_fail(self):
        record = {"planCount": 2, "history": [
            {"command": {"op": "restart"}, "expected": {"new": {}, "result": "restart"}}
        ]}
        with tempfile.TemporaryDirectory() as temporary:
            source = Path(temporary) / "tlc.log"
            source.write_text(json.dumps("TRACE_JSON:" + json.dumps(record)), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "Incomplete TLC"):
                export_traces(source, Path(temporary) / "traces.json")

    def test_missing_traces_fail_explicitly(self):
        with tempfile.TemporaryDirectory() as temporary:
            source = Path(temporary) / "tlc.log"
            source.write_text("Parsing succeeded\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "No completed"):
                export_traces(source, Path(temporary) / "traces.json")
