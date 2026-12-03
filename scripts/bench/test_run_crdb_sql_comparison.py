import importlib.util
from pathlib import Path
import unittest

MODULE_PATH = Path(__file__).with_name("run-crdb-sql-comparison.py")
SPEC = importlib.util.spec_from_file_location("run_crdb_sql_comparison", MODULE_PATH)
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


def trial(workload, clients, repetition, contention):
    return {"workload": workload, "clients": clients, "repetition": repetition, "host_contention": contention}


class ContentionSummaryTest(unittest.TestCase):
    def test_names_contended_trials(self):
        throttled = {"source": "cgroup_v2", "cpu_throttled_periods": 4, "cpu_throttled_usec": 9000, "contended": True}
        quiet = {"source": "cgroup_v2", "cpu_throttled_periods": 0, "cpu_throttled_usec": 0, "contended": False}
        report = {"results": [trial("update_existing", 1, 1, quiet), trial("update_existing", 1, 2, throttled)]}
        self.assertEqual(MODULE.contention_summary(report),
                         "1 of 2 trials contended (CPU-throttled): update_existing c=1 rep=2")

    def test_uncontended_run(self):
        quiet = {"source": "cgroup_v2", "cpu_throttled_periods": 0, "cpu_throttled_usec": 0, "contended": False}
        self.assertEqual(MODULE.contention_summary({"results": [trial("point_hit", 8, 1, quiet)]}),
                         "no CPU throttling in 1 measured trials")

    def test_unmeasured_host_is_not_reported_as_quiet(self):
        missing = {"source": "unavailable", "unavailable": "no cgroup v2", "cpu_throttled_periods": 0,
                   "cpu_throttled_usec": 0, "contended": False}
        self.assertEqual(MODULE.contention_summary({"results": [trial("point_hit", 1, 1, missing)]}),
                         "host contention not measured (no cgroup v2)")


if __name__ == "__main__":
    unittest.main()
