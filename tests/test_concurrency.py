"""Concurrency: simultaneous moves, writes during moves, shared blocks."""

from __future__ import annotations

import threading
import time
import unittest

from hqfs import FileSystem, QuotaExceeded
from tests import DbCase, payload


class ConcurrentMoveTests(DbCase, unittest.TestCase):
    def _seed(self, projects=3, dirs=3, files=4, size=200):
        handles = []
        for p in range(projects):
            proj = self.fs.create_project(f"p{p}", 1_000_000)
            for d in range(dirs):
                proj.mkdir(f"d{d}")
                for f in range(files):
                    proj.create_file(
                        f"d{d}/f{f}", payload(f"P{p}D{d}F{f}", size)
                    )
            handles.append(proj)
        return handles

    def test_two_disjoint_moves_run_concurrently(self):
        projs = self._seed(projects=2)
        self.fs.mkdir("/p0/target")
        self.fs.mkdir("/p1/target")
        barrier = threading.Barrier(3)
        errors = []

        def run(src, dst):
            try:
                barrier.wait(timeout=5)
                self.fs.move(src, dst).run()
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        t1 = threading.Thread(target=run, args=("/p0/d0", "/p0/target"))
        t2 = threading.Thread(target=run, args=("/p1/d0", "/p1/target"))
        t1.start(); t2.start()
        barrier.wait(timeout=5)
        t1.join(); t2.join()
        self.assertEqual(errors, [])
        self.assertEqual(self.fs.verify(), [])
        self.assertTrue(self.fs.exists("/p0/target/d0/f0"))
        self.assertTrue(self.fs.exists("/p1/target/d0/f0"))

    def test_writers_and_mover_run_together(self):
        """Writers hammer the source while a move runs; nothing is lost."""
        a = self.fs.create_project("alpha", 1_000_000)
        b = self.fs.create_project("beta", 1_000_000)
        a.mkdir("big")
        for i in range(20):
            a.create_file(f"big/f{i}", payload(f"F{i}", 100))
        stop = threading.Event()
        written = []
        errors = []

        def writer():
            i = 0
            while not stop.is_set() and i < 200:
                name = f"big/f{i % 20}"
                try:
                    if self.fs.exists("/alpha/" + name):
                        self.fs.write("/alpha/" + name, b"W")
                        written.append(("alpha", name))
                    elif self.fs.exists("/beta/" + name):
                        self.fs.write("/beta/" + name, b"W")
                        written.append(("beta", name))
                except Exception as exc:  # noqa: BLE001
                    # Benign contention: another writer holds the file, or the
                    # item moved between the exists() probe and the open.
                    if "live write handle" in str(exc):
                        continue
                    if type(exc).__name__ in ("NotFound", "IsADirectory"):
                        continue
                    errors.append(exc)
                i += 1

        threads = [threading.Thread(target=writer) for _ in range(4)]
        for t in threads:
            t.start()
        self.fs.move("/alpha/big", "/beta").run()
        stop.set()
        for t in threads:
            t.join()
        self.assertEqual(errors, [], f"unexpected errors: {errors[:3]}")
        self.assertEqual(self.fs.verify(), [])
        # every file survived with at least its original 100 bytes
        for i in range(20):
            data = self.fs.read(f"/beta/big/f{i}")
            self.assertGreaterEqual(len(data), 100)

    def test_shared_block_written_before_and_after_move(self):
        shared = payload("SHARED", 300)
        a = self.fs.create_project("alpha", 100_000)
        b = self.fs.create_project("beta", 100_000)
        a.mkdir("d")
        a.create_file("d/shared", shared)
        b.create_file("keep", shared)
        # before the move, both projects pay for the shared block
        self.assertEqual(a.charge(), 300)
        self.assertEqual(b.charge(), 300)
        # write a distinct block into the shared file, then move
        a.write("d/shared", b"tail")
        self.fs.move("/alpha/d", "/beta").run()
        self.assertEqual(a.charge(), 0)
        # beta reaches the 300-byte shared block from two files but pays once,
        # plus the 4-byte tail block.
        self.assertEqual(b.charge(), 300 + 4)
        self.assertEqual(self.fs.read("/beta/d/shared"), shared + b"tail")
        self.assertEqual(self.fs.read("/beta/keep"), shared)
        self.assertEqual(self.fs.verify(), [])

    def test_destination_quota_contended_by_two_moves(self):
        """Two concurrent transfers into a tight project do not overrun it."""
        a = self.fs.create_project("alpha", 100_000)
        b = self.fs.create_project("beta", 10_000)
        dst = self.fs.create_project("dst", 500)
        a.mkdir("x"); a.create_file("x/f", payload("X", 300))
        b.mkdir("y"); b.create_file("y/f", payload("Y", 300))
        self.fs.mkdir("/dst/inbox")
        phases = []
        errors = []
        barrier = threading.Barrier(3)

        def run(src):
            try:
                barrier.wait(timeout=5)
                handle = self.fs.move(src, "/dst/inbox")
                phases.append(handle.run())
            except QuotaExceeded:
                phases.append("rejected")
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        t1 = threading.Thread(target=run, args=("/alpha/x",))
        t2 = threading.Thread(target=run, args=("/beta/y",))
        t1.start(); t2.start()
        barrier.wait(timeout=5)
        t1.join(); t2.join()
        self.assertEqual(errors, [])
        self.assertLessEqual(dst.charge(), 500)
        # exactly one transfer fit; the other was rejected or cancelled cleanly
        self.assertIn("committed", phases)
        self.assertEqual(self.fs.verify(), [])


class FreezeStrategyTests(DbCase, unittest.TestCase):
    def test_frozen_writers_wait_until_move_commits(self):
        a = self.fs.create_project("alpha", 100_000)
        b = self.fs.create_project("beta", 100_000)
        a.mkdir("big")
        a.create_file("big/f", payload("F", 100))
        handle = self.fs.move("/alpha/big", "/beta", strategy="freeze")
        self.assertTrue(handle.status["frozen"])
        result = {}
        started = time.monotonic()

        def writer():
            # This blocks outside its transaction until the move thaws.
            self.fs.write("/alpha/big/f", b"late")
            result["at"] = time.monotonic() - started

        t = threading.Thread(target=writer)
        t.start()
        time.sleep(0.05)
        self.assertNotIn("at", result, "the writer must still be waiting")
        handle.run()
        t.join(timeout=5)
        self.assertIn("at", result)
        self.assertEqual(self.fs.read("/beta/big/f"), payload("F", 100) + b"late")
        self.assertEqual(self.fs.verify(), [])

    def test_freeze_records_hold_duration(self):
        a = self.fs.create_project("alpha", 100_000)
        b = self.fs.create_project("beta", 100_000)
        a.mkdir("big")
        for i in range(6):
            a.create_file(f"big/f{i}", payload(str(i), 50))
        handle = self.fs.move("/alpha/big", "/beta", strategy="freeze")
        handle.run()
        status = handle.status
        self.assertFalse(status["frozen"])
        self.assertIsNotNone(status["frozen_for"])
        self.assertGreater(status["frozen_for"], 0)


if __name__ == "__main__":
    unittest.main()
