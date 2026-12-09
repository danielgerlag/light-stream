import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts.check_tla import TLC_SOURCE, check_result, verified_jar, verify_digest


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
            path = verified_jar(Path(temporary))
            path.write_bytes(b"not the pinned tools")
            with self.assertRaisesRegex(ValueError, "checksum mismatch"):
                verified_jar(Path(temporary))

    def test_bootstraps_empty_cache_from_vendored_jar(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = verified_jar(Path(temporary) / "cache")
            verify_digest(path)
            self.assertEqual(path.read_bytes(), TLC_SOURCE.read_bytes())
            self.assertEqual(verified_jar(path.parent), path)

    def test_rejects_corrupt_vendored_jar_without_populating_cache(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "bad.jar"
            source.write_bytes(b"corrupt")
            cache = root / "cache"
            with patch("scripts.check_tla.TLC_SOURCE", source):
                with self.assertRaisesRegex(ValueError, "checksum mismatch"):
                    verified_jar(cache)
            self.assertEqual(list(cache.iterdir()), [])
