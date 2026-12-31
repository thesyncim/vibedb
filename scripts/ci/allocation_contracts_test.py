"""Check the Go test event policy without building packages."""
from contextlib import redirect_stderr
from io import StringIO
import unittest

from allocation_contracts import check


class AllocationContracts(unittest.TestCase):
    def accepts(self, *events):
        with redirect_stderr(StringIO()):
            return check(events, [("pkg", "TestRead")])

    def test_requires_exact_package_and_test(self):
        self.assertTrue(self.accepts({"Action": "pass", "Package": "pkg", "Test": "TestRead"}))
        self.assertFalse(self.accepts(
            {"Action": "pass", "Package": "pkg"},
            {"Action": "pass", "Package": "other", "Test": "TestRead"},
            {"Action": "pass", "Package": "pkg", "Test": "TestRead/cold"},
        ))

    def test_skipped_case_fails_even_if_parent_passes(self):
        self.assertFalse(self.accepts(
            {"Action": "skip", "Package": "pkg", "Test": "TestRead/cold"},
            {"Action": "pass", "Package": "pkg", "Test": "TestRead"},
        ))
