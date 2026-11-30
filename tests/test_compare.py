"""End-to-end comparison of the two move strategies."""

from __future__ import annotations

import shutil
import tempfile
import unittest

from hqfs import compare, moves


class ComparisonTests(unittest.TestCase):
    def setUp(self):
        self.workdir = tempfile.mkdtemp(prefix="hqfs-cmp-")

    def tearDown(self):
        shutil.rmtree(self.workdir, ignore_errors=True)

    def test_both_strategies_reach_identical_state(self):
        result = compare.compare(
            self.workdir,
            {"files": 8, "size": 1024, "writers": 2, "crash_after": 4,
             "settle_seconds": 3.0, "seed": 7},
        )
        runs = result["runs"]
        freeze = runs[moves.FREEZE]
        inc = runs[moves.INCREMENTAL]
        for run in (freeze, inc):
            self.assertEqual(run["verify"], [])
            self.assertEqual(run["final_phase"], "committed")
            self.assertEqual(run["writes_missed"], [])
        self.assertEqual(freeze["before"], inc["before"])
        self.assertTrue(
            result["diff"]["same_final_tree"],
            f"final trees differ: {result['diff']['final_tree_missing']}",
        )
        # every write landed, and every landed write is charged exactly once
        self.assertEqual(freeze["after"]["usage"]["alpha"]["charged"], 0)
        self.assertEqual(inc["after"]["usage"]["alpha"]["charged"], 0)
        self.assertEqual(
            freeze["after"]["usage"]["beta"]["charged"],
            inc["after"]["usage"]["beta"]["charged"],
        )
        # freeze holds writers for longer than incremental does
        self.assertGreaterEqual(
            result["diff"]["freeze_frozen_seconds"],
            result["diff"]["incremental_frozen_seconds"],
        )

    def test_tree_reader_never_sees_a_duplicate_or_half_file(self):
        result = compare.compare(
            self.workdir,
            {"files": 10, "size": 2048, "writers": 2, "crash_after": 6,
             "settle_seconds": 3.0, "seed": 3},
        )
        for run in result["runs"].values():
            self.assertEqual(run["reader_bad_views"], 0)
            self.assertEqual(run["reader_failures"], 0)
            self.assertGreater(run["reader_views"], 0)

    def test_during_view_has_a_split_that_sums_back(self):
        """While a move is open, the two projects' charges are a partition."""
        cfg = {"files": 6, "size": 1024, "writers": 0, "crash_after": 3,
               "settle_seconds": 30.0, "seed": 1}
        result = compare.compare(self.workdir, cfg)
        inc = result["runs"][moves.INCREMENTAL]
        total_changed = 6 * 2 * 1024
        during = inc["during"]["usage"]
        self.assertEqual(
            during["alpha"]["charged"] + during["beta"]["charged"], total_changed
        )


if __name__ == "__main__":
    unittest.main()
