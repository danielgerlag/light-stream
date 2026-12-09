import tempfile
import unittest
from pathlib import Path

from scripts.check_tla import check_result, verify_digest


class TlcGateTests(unittest.TestCase):
    def test_requires_completed_search(self):
        check_result(0, "Model checking completed. No error has been found.\n0 states left on queue")
        for code, text in [(0, "Parsing finished"), (1, "0 states left on queue")]:
            with self.assertRaises(RuntimeError):
                check_result(code, text)

    def test_counterexample_requires_named_property_and_exit(self):
        expected = (12, "Invariant Safe is violated")
        check_result(12, "Invariant Safe is violated\nThe behavior up to this point is:", expected)
        for code, text in [(12, "Invariant Other is violated"), (150, "Invariant Safe is violated"),
                           (12, "Invariant Safe is violated")]:
            with self.assertRaises(RuntimeError):
                check_result(code, text, expected)

    def test_rejects_corrupt_cached_jar(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "tla.jar"
            path.write_bytes(b"not the pinned tools")
            with self.assertRaisesRegex(ValueError, "checksum mismatch"):
                verify_digest(path)
