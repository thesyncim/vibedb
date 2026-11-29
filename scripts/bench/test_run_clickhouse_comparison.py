import importlib.util
from pathlib import Path
import unittest


def load_module():
    path = Path(__file__).resolve().with_name("run-clickhouse-comparison.py")
    spec = importlib.util.spec_from_file_location("run_clickhouse_comparison", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


MODULE = load_module()


class TestRunClickHouseComparison(unittest.TestCase):
    def test_cells_equal_handles_exact_and_float_tolerance(self):
        self.assertTrue(MODULE.cells_equal("us-east", "us-east"))
        self.assertTrue(MODULE.cells_equal("123.45", "123.450000"))
        self.assertTrue(MODULE.cells_equal("1000000.1234", "1000000.1235"))
        self.assertFalse(MODULE.cells_equal("us-east", "us-west"))
        self.assertFalse(MODULE.cells_equal("100.0", "101.0"))
        self.assertFalse(MODULE.cells_equal("nan", "NaN"))

    def test_verify_query_results_matches_and_detects_mismatch(self):
        vq = {"row_count": 2, "sample_rows": [["1", "10.500000"], ["2", "20.250000"]]}
        cq = {"row_count": 2, "sample_rows": [["1", "10.5"], ["2", "20.25"]]}
        ok, note = MODULE.verify_query_results(vq, cq)
        self.assertTrue(ok)
        self.assertEqual(note, "exact/within-tol")

        bad_cq = {"row_count": 2, "sample_rows": [["1", "10.5"], ["2", "99.99"]]}
        ok, note = MODULE.verify_query_results(vq, bad_cq)
        self.assertFalse(ok)
        self.assertIn("row 1 col 1 mismatch", note)

        err_vq = {"error": "syntax error", "row_count": 0, "sample_rows": []}
        ok, note = MODULE.verify_query_results(err_vq, cq)
        self.assertFalse(ok)
        self.assertIn("query error", note)

    def test_build_comparison_and_render_markdown(self):
        io_sample = {
            "available": True,
            "source": "cgroup_v2_io_stat",
            "delta": {"rbytes": 2 * 1024 * 1024, "wbytes": 4 * 1024 * 1024, "rios": 100, "wios": 200},
            "read_iops": 50.0,
            "write_iops": 100.0,
            "read_mb_per_sec": 1.0,
            "write_mb_per_sec": 2.0,
        }
        vibe = {
            "engine": "vibedb",
            "rows": 1000000,
            "repetitions": 3,
            "load": {
                "elapsed_ns": 20_000_000_000,
                "rows_per_sec": 50000.0,
                "disk_bytes_after_load": 50 * 1024 * 1024,
                "bytes_per_row_after_load": 52.43,
                "io": io_sample,
            },
            "queries": [
                {
                    "name": "count_all",
                    "cold_ns": 10_000_000,
                    "warm_ns": [5_000_000, 4_000_000, 6_000_000],
                    "p50_ns": 5_000_000,
                    "p99_ns": 6_000_000,
                    "row_count": 1,
                    "sample_rows": [["1000000"]],
                    "io": io_sample,
                },
            ],
        }
        ch = {
            "engine": "clickhouse",
            "rows": 1000000,
            "repetitions": 3,
            "load": {
                "elapsed_ns": 2_000_000_000,
                "rows_per_sec": 500000.0,
                "disk_bytes_after_load": 25 * 1024 * 1024,
                "bytes_per_row_after_load": 26.21,
                "disk_bytes_after_settle": 20 * 1024 * 1024,
                "bytes_per_row_after_settle": 20.97,
                "io": io_sample,
            },
            "queries": [
                {
                    "name": "count_all",
                    "cold_ns": 4_000_000,
                    "warm_ns": [2_000_000, 2_000_000, 3_000_000],
                    "p50_ns": 2_000_000,
                    "p99_ns": 3_000_000,
                    "row_count": 1,
                    "sample_rows": [["1000000"]],
                    "io": io_sample,
                },
            ],
        }
        comp = MODULE.build_comparison(vibe, ch)
        self.assertTrue(comp["all_results_matched"])
        self.assertEqual(len(comp["queries"]), 1)
        self.assertAlmostEqual(comp["queries"][0]["p50_ratio_vibedb_over_ch"], 2.5)
        md = MODULE.render_markdown(comp, {"limits": {"cpus": 8, "memory": "8g"}, "clickhouse_image": MODULE.CLICKHOUSE})
        self.assertIn("PASS (all queries match)", md)
        self.assertIn("2.50×", md)
        self.assertIn("2.00R/4.00W", md)
        self.assertIn("20.00", md)

    def test_partial_failure_and_missing_engine_report(self):
        failed_vibe = {
            "engine": "vibedb",
            "status": "failed",
            "error": "insert batch 1..64: SQLSTATE 54000",
            "rows": 1000000,
            "repetitions": 3,
            "load": {"rows": 0, "elapsed_ns": 0, "rows_per_sec": 0.0},
            "queries": [],
        }
        ok_ch = {
            "engine": "clickhouse",
            "status": "complete",
            "rows": 1000000,
            "repetitions": 3,
            "load": {
                "rows": 1000000,
                "elapsed_ns": 1_000_000_000,
                "rows_per_sec": 1_000_000.0,
                "disk_bytes_after_load": 20 * 1024 * 1024,
                "bytes_per_row_after_load": 20.97,
                "io": {"available": False},
            },
            "queries": [
                {
                    "name": "count_all",
                    "cold_ns": 1_000_000,
                    "warm_ns": [1_000_000],
                    "p50_ns": 1_000_000,
                    "p99_ns": 1_000_000,
                    "row_count": 1,
                    "sample_rows": [["1000000"]],
                    "io": {"available": False},
                }
            ],
        }
        comp = MODULE.build_comparison(failed_vibe, ok_ch)
        self.assertFalse(comp["all_results_matched"])
        md = MODULE.render_markdown(comp)
        self.assertIn("| VibeDB (`USING columnar`) | FAILED |", md)
        self.assertIn("SQLSTATE 54000", md)

        comp_missing = MODULE.build_comparison(None, ok_ch)
        self.assertFalse(comp_missing["all_results_matched"])
        md_missing = MODULE.render_markdown(comp_missing)
        self.assertIn("| VibeDB (`USING columnar`) | FAILED |", md_missing)
        self.assertIn("report missing", md_missing)


if __name__ == "__main__":
    unittest.main()
