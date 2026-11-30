"""Directory moves: accurate transfer, live source, cancellation, late children."""

from __future__ import annotations

import unittest

from hqfs import (
    AlreadyExists,
    DestinationClosed,
    FileSystem,
    InvalidMove,
    MoveInProgress,
    QuotaExceeded,
)
from tests import DbCase, payload


class BasicMoveTests(DbCase, unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.a = self.fs.create_project("alpha", 10_000)
        self.b = self.fs.create_project("beta", 10_000)

    def test_move_transfers_charge_exactly(self):
        self.a.mkdir("big")
        self.a.mkdir("big/sub")
        self.a.create_file("big/x", payload("X", 120))
        self.a.create_file("big/sub/y", payload("Y", 340))
        self.assertEqual(self.a.charge(), 460)
        before_a = self.fs.project("alpha")
        self.fs.move("/alpha/big", "/beta").run()
        self.assertEqual(self.a.charge(), 0)
        self.assertEqual(self.b.charge(), 460)
        self.assertEqual(self.b.read("big/sub/y"), payload("Y", 340))
        self.assertFalse(self.a.exists("big"))
        self.assertEqual(self.fs.verify(), [])
        self.assertEqual(before_a["physical"], 460)  # nothing was copied

    def test_move_into_subdirectory_of_destination(self):
        self.b.mkdir("inbox")
        self.a.mkdir("pkg")
        self.a.create_file("pkg/f", b"data")
        self.fs.move("/alpha/pkg", "/beta/inbox").run()
        self.assertEqual(self.b.read("inbox/pkg/f"), b"data")
        self.assertEqual(self.fs.stat("/beta/inbox")["charge"], 4)

    def test_move_keeps_file_hashes(self):
        self.a.mkdir("d")
        self.a.create_file("d/f", payload("H", 64))
        self.b.mkdir("dest")
        before = self.fs.snapshot()["/alpha/d/f"]["hash"]
        self.fs.move("/alpha/d", "/beta/dest").run()
        snap = self.fs.snapshot()
        self.assertNotIn("/alpha/d/f", snap)
        self.assertEqual(snap["/beta/dest/d/f"]["hash"], before)

    def test_move_does_not_copy_blocks(self):
        self.a.mkdir("d")
        self.a.create_file("d/f", payload("P", 500))
        self.b.mkdir("dest")
        blocks_before = self.fs._db.one("SELECT COUNT(*) AS n FROM blocks")["n"]
        self.fs.move("/alpha/d", "/beta/dest").run()
        blocks_after = self.fs._db.one("SELECT COUNT(*) AS n FROM blocks")["n"]
        self.assertEqual(blocks_before, blocks_after)

    def test_move_refuses_existing_destination_name(self):
        self.a.mkdir("d")
        self.b.mkdir("d")
        with self.assertRaises(AlreadyExists):
            self.fs.move("/alpha/d", "/beta")

    def test_move_refuses_into_itself(self):
        self.a.mkdir("d")
        self.a.mkdir("d/inside")
        with self.assertRaises(InvalidMove):
            self.fs.move("/alpha/d", "/alpha/d/inside")

    def test_move_refuses_project_root(self):
        with self.assertRaises(InvalidMove):
            self.fs.move("/alpha", "/beta")

    def test_move_refuses_shut_down_destination(self):
        self.a.mkdir("d")
        self.fs.shutdown("beta")
        with self.assertRaises(DestinationClosed):
            self.fs.move("/alpha/d", "/beta")

    def test_move_of_empty_directory(self):
        self.a.mkdir("empty")
        self.fs.move("/alpha/empty", "/beta").run()
        self.assertTrue(self.b.exists("empty"))
        self.assertEqual(self.a.charge(), 0)

    def test_move_of_shared_block_keeps_one_reference_each(self):
        shared = payload("S", 300)
        self.a.create_file("one", shared)
        self.b.create_file("two", shared)
        self.a.mkdir("d")
        self.a.create_file("d/three", shared)
        self.fs.move("/alpha/d", "/beta").run()
        # alpha keeps one reference, beta now has two files referencing the
        # same block; each project charges the block exactly once.
        self.assertEqual(self.a.charge(), 300)
        self.assertEqual(self.b.charge(), 300)
        self.assertEqual(self.fs.verify(), [])


class LiveSourceTests(DbCase, unittest.TestCase):
    """The source keeps working while the move is only part-way through."""

    def setUp(self):
        super().setUp()
        self.a = self.fs.create_project("alpha", 10_000)
        self.b = self.fs.create_project("beta", 10_000)
        self.a.mkdir("big")
        for i in range(5):
            self.a.create_file(f"big/f{i}", payload(f"F{i}", 100))

    def _advance_until(self, handle, path_predicate):
        for _ in range(100):
            status = handle.status
            if status["phase"] != "open":
                return status
            if path_predicate():
                return status
            handle.step()
        raise AssertionError("move never reached the requested state")

    def test_pending_file_is_still_writable_in_source(self):
        handle = self.fs.move("/alpha/big", "/beta")
        # find a file that has not been transferred yet
        self._advance_until(handle, lambda: self.a.exists("big/f4"))
        self.assertTrue(self.fs.exists("/alpha/big/f4"))
        self.a.write("big/f4", payload("LATE", 50))
        self.assertEqual(self.fs.project("alpha")["charged"], 500 + 50)
        handle.run()
        self.assertEqual(self.fs.read("/beta/big/f4")[-50:], payload("LATE", 50))
        self.assertEqual(self.a.charge(), 0)
        self.assertEqual(self.b.charge(), 550)

    def test_transferred_file_is_writable_via_destination(self):
        handle = self.fs.move("/alpha/big", "/beta")
        # advance until f0 has moved
        self._advance_until(handle, lambda: self.fs.exists("/beta/big/f0"))
        self.assertTrue(self.fs.exists("/beta/big/f0"))
        self.b.write("big/f0", b"MORE")
        self.assertEqual(self.fs.read("/beta/big/f0")[-4:], b"MORE")
        handle.run()
        self.assertEqual(self.fs.verify(), [])
        self.assertEqual(self.fs.read("/beta/big/f0")[-4:], b"MORE")

    def test_new_file_created_in_source_before_commit_is_refused(self):
        """The journal pins the tree shape; creates inside a moving subtree fail."""
        handle = self.fs.move("/alpha/big", "/beta")
        self._advance_until(handle, lambda: self.fs.exists("/beta/big"))
        with self.assertRaises(MoveInProgress):
            self.a.create_file("big/late-created", payload("NEW", 70))
        handle.run()
        self.assertEqual(self.fs.verify(), [])
        self.assertFalse(self.fs.exists("/beta/big/late-created"))
        self.assertEqual(self.fs.project("alpha")["charged"], 0)

    def test_structural_change_inside_moving_subtree_is_refused(self):
        handle = self.fs.move("/alpha/big", "/beta")
        with self.assertRaises(MoveInProgress):
            self.a.create_file("big/nope", b"x")
        handle.run()
        self.assertFalse(self.fs.exists("/beta/big/nope"))


class TreeVisibilityTests(DbCase, unittest.TestCase):
    """A reader walking the tree never sees a file twice or half-moved."""

    def setUp(self):
        super().setUp()
        self.a = self.fs.create_project("alpha", 10_000_000)
        self.b = self.fs.create_project("beta", 10_000_000)
        self.a.mkdir("big")
        for i in range(40):
            self.a.create_file(f"big/f{i}", bytes([i]) * 100)

    def test_atomic_snapshots_during_move_see_each_file_once(self):
        import os
        import threading

        stop = threading.Event()
        seen = {"views": 0, "dups": 0, "wrong_count": 0}

        def reader():
            while not stop.is_set():
                tree = self.fs.tree_atomic()
                names = [os.path.basename(p) for p in tree]
                seen["views"] += 1
                if len(names) != len(set(names)):
                    seen["dups"] += 1
                if len(names) != 40:
                    seen["wrong_count"] += 1

        thread = threading.Thread(target=reader)
        thread.start()
        self.fs.move("/alpha/big", "/beta").run()
        stop.set()
        thread.join()
        self.assertGreater(seen["views"], 0)
        self.assertEqual(seen["dups"], 0)
        self.assertEqual(seen["wrong_count"], 0)

    def test_file_readable_by_old_path_until_it_moves(self):
        handle = self.fs.move("/alpha/big", "/beta")
        handle.step()  # top directory reparented; files not yet moved
        # a file not yet transferred is still readable via the source
        self.assertEqual(self.fs.read("/alpha/big/f0"), bytes([0]) * 100)
        handle.run()
        self.assertEqual(self.fs.read("/beta/big/f0"), bytes([0]) * 100)
        with self.assertRaises(Exception):
            self.fs.read("/alpha/big/f0")


class DeepTreeTests(DbCase, unittest.TestCase):
    def test_deep_move_preserves_levels_and_bytes(self):
        a = self.fs.create_project("alpha", 100_000)
        b = self.fs.create_project("beta", 100_000)
        a.mkdir("l1")
        a.mkdir("l1/l2"); a.mkdir("l1/l2/l3"); a.mkdir("l1/l2/l3/l4")
        a.create_file("l1/l2/l3/l4/deep", b"D" * 50)
        a.create_file("l1/top", b"T" * 30)
        self.fs.move("/alpha/l1", "/beta").run()
        self.assertEqual(a.charge(), 0)
        self.assertEqual(b.charge(), 80)
        self.assertEqual(self.fs.read("/beta/l1/l2/l3/l4/deep"), b"D" * 50)
        level = self.fs._db.one(
            "SELECT level FROM nodes WHERE name = 'deep'"
        )["level"]
        root_level = self.fs._db.one(
            "SELECT level FROM nodes WHERE name = 'l1' AND parent IS NOT NULL"
        )["level"]
        self.assertEqual(int(level) - int(root_level), 4)  # l2, l3, l4, deep
        self.assertEqual(self.fs.verify(), [])


class CancelTests(DbCase, unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.a = self.fs.create_project("alpha", 10_000)
        self.b = self.fs.create_project("beta", 10_000)
        self.a.mkdir("big")
        self.a.mkdir("big/sub")
        for i in range(3):
            self.a.create_file(f"big/f{i}", payload(f"F{i}", 100))
        self.a.create_file("big/sub/deep", payload("D", 200))

    def test_cancel_midway_restores_source_completely(self):
        before = self.fs.snapshot()
        handle = self.fs.move("/alpha/big", "/beta")
        handle.step()
        handle.step()
        result = handle.cancel("test")
        self.assertEqual(result["phase"], "cancelled")
        after = self.fs.snapshot()
        self.assertEqual(set(before), set(after))
        for path in before:
            self.assertEqual(before[path]["hash"], after[path]["hash"])
            self.assertEqual(before[path]["project"], after[path]["project"])
        self.assertEqual(self.a.charge(), 500)
        self.assertEqual(self.b.charge(), 0)
        self.assertFalse(self.b.exists("big"))
        self.assertEqual(self.fs.verify(), [])

    def test_deadline_cancels_cleanly(self):
        handle = self.fs.move("/alpha/big", "/beta", deadline=-1)
        phase = handle.run()
        self.assertEqual(phase, "cancelled")
        self.assertEqual(self.a.charge(), 500)
        self.assertEqual(self.b.charge(), 0)
        self.assertEqual(self.fs.verify(), [])

    def test_destination_shutdown_cancels(self):
        handle = self.fs.move("/alpha/big", "/beta")
        handle.step()
        self.fs.shutdown("beta")
        phase = handle.run()
        self.assertEqual(phase, "cancelled")
        self.assertEqual(self.a.charge(), 500)
        self.assertEqual(self.b.charge(), 0)
        self.assertEqual(self.fs.verify(), [])

    def test_open_move_blocks_conflicting_move(self):
        handle = self.fs.move("/alpha/big", "/beta")
        handle.step()
        with self.assertRaises(MoveInProgress):
            self.fs.move("/alpha/big/sub", "/beta")
        handle.run()

    def test_cancelled_move_can_be_retried(self):
        handle = self.fs.move("/alpha/big", "/beta")
        handle.step()
        handle.cancel()
        handle2 = self.fs.move("/alpha/big", "/beta")
        handle2.run()
        self.assertEqual(self.b.charge(), 500)
        self.assertEqual(self.a.charge(), 0)
        self.assertEqual(self.fs.verify(), [])


class QuotaDuringMoveTests(DbCase, unittest.TestCase):
    def test_move_into_full_destination_is_refused_at_planning(self):
        """A transfer is charged like any other bytes: no silent overrun."""
        a = self.fs.create_project("alpha", 10_000)
        b = self.fs.create_project("beta", 10_000)
        a.mkdir("d")
        a.create_file("d/f", payload("Q", 400))
        b.create_file("fill", payload("Z", 9_700))
        with self.assertRaises(QuotaExceeded):
            self.fs.move("/alpha/d", "/beta")
        self.assertTrue(a.exists("d"))
        self.assertEqual(a.charge(), 400)
        self.assertEqual(b.charge(), 9_700)
        self.assertEqual(self.fs.verify(), [])

    def test_move_cancels_if_destination_fills_midway(self):
        """Growth during the move cancels cleanly instead of overrunning."""
        a = self.fs.create_project("alpha", 10_000)
        b = self.fs.create_project("beta", 1_000)
        a.mkdir("d")
        for i in range(4):
            a.create_file(f"d/f{i}", payload(f"F{i}", 200))  # 800 total
        handle = self.fs.move("/alpha/d", "/beta")
        handle.step()          # move the top directory
        self.assertEqual(handle.status["done"], 1)
        # fill the destination so the next file no longer fits
        b.create_file("hog", payload("H", 900))
        phase = handle.run()
        self.assertEqual(phase, "cancelled")
        self.assertIn("quota", handle.status["reason"])
        self.assertEqual(a.charge(), 800)
        self.assertEqual(b.charge(), 900)
        self.assertEqual(sorted(a.listdir("d")), ["f0", "f1", "f2", "f3"])
        self.assertEqual(self.fs.verify(), [])

    def test_directory_quota_travels_with_moved_directory(self):
        a = self.fs.create_project("alpha", 10_000)
        b = self.fs.create_project("beta", 10_000)
        a.mkdir("bounded", quota=200)
        a.create_file("bounded/f", payload("B", 150))
        self.fs.move("/alpha/bounded", "/beta").run()
        self.assertEqual(self.fs.dir_quota("/beta/bounded"), 200)
        with self.assertRaises(QuotaExceeded):
            b.create_file("bounded/g", payload("G", 100))
        b.create_file("bounded/g", payload("G", 50))
        self.assertEqual(self.fs.verify(), [])


if __name__ == "__main__":
    unittest.main()
