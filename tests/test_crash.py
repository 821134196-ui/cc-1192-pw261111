"""Process exit: mid-move (in-process and SIGKILL) and mid-write."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
import unittest

from hqfs import CrashInjected, FileSystem, QuotaClosed
from hqfs.errors import FsError
from tests import DbCase, payload

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class CrashHookTests(DbCase, unittest.TestCase):
    def test_exit_before_a_move_commit_rolls_that_item_back(self):
        a = self.fs.create_project("alpha", 100_000)
        b = self.fs.create_project("beta", 100_000)
        a.mkdir("big")
        for i in range(4):
            a.create_file(f"big/f{i}", payload(str(i), 100))
        # Die just before the 3rd item commits.
        calls = {"n": 0}

        def hook(op):
            if op == "move_step":
                calls["n"] += 1
                if calls["n"] == 3:
                    raise CrashInjected("kill before commit")

        self.fs.set_crash_hook(hook)
        handle = self.fs.move("/alpha/big", "/beta")
        with self.assertRaises(CrashInjected):
            handle.run()
        self.fs.set_crash_hook(None)
        # The connection is still usable in this test; in a real exit it would
        # not be.  The rolled-back item must be absent from the destination.
        status = self.fs.move_status(handle.id)
        self.assertEqual(status["phase"], "open")
        self.assertEqual(status["done"], 2)
        # Reopen (fresh process) and finish.
        self.reopen()
        result = self.fs.recover()
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["phase"], "committed")
        self.assertEqual(self.fs.project("alpha")["charged"], 0)
        self.assertEqual(self.fs.project("beta")["charged"], 400)
        self.assertEqual(self.fs.verify(), [])

    def test_exit_during_commit_write_leaves_no_partial_bytes(self):
        a = self.fs.create_project("alpha", 100_000)
        a.create_file("f", b"base")
        seen = {"n": 0}

        def hook(op):
            if op == "commit_write":
                seen["n"] += 1
                raise CrashInjected("kill before commit")

        self.fs.set_crash_hook(hook)
        with self.assertRaises(CrashInjected):
            a.write("f", b"more")
        self.fs.set_crash_hook(None)
        self.assertEqual(self.fs.read("/alpha/f"), b"base")
        self.assertEqual(self.fs.project("alpha")["charged"], 4)
        # The claim never resolved: the dead writer's session still holds it.
        self.assertEqual(self.fs.project("alpha")["pending"], 4)
        self.assertEqual(self.fs.reap_session(self.fs.session), 1)
        self.assertEqual(self.fs.project("alpha")["pending"], 0)

    def test_exit_during_create_leaves_no_node(self):
        a = self.fs.create_project("alpha", 100_000)
        self.fs.set_crash_hook(lambda op: (_ for _ in ()).throw(CrashInjected()) if op == "create_file" else None)
        with self.assertRaises(CrashInjected):
            a.create_file("ghost", b"x" * 10)
        self.fs.set_crash_hook(None)
        self.assertFalse(a.exists("ghost"))
        self.assertEqual(a.charge(), 0)

    def test_exit_during_plan_leaves_no_journal(self):
        a = self.fs.create_project("alpha", 100_000)
        b = self.fs.create_project("beta", 100_000)
        a.mkdir("big"); a.create_file("big/f", b"x")
        self.fs.set_crash_hook(lambda op: (_ for _ in ()).throw(CrashInjected()) if op == "move" else None)
        with self.assertRaises(CrashInjected):
            self.fs.move("/alpha/big", "/beta")
        self.fs.set_crash_hook(None)
        self.assertEqual(self.fs.resumable(), [])
        self.assertTrue(a.exists("big"))
        self.assertEqual(self.fs.verify(), [])


class SubprocessKillTests(DbCase, unittest.TestCase):
    """Drive the move in a child process and SIGKILL it mid-flight."""

    def _seed(self, files=12, size=4096):
        a = self.fs.create_project("alpha", 10_000_000)
        b = self.fs.create_project("beta", 10_000_000)
        a.mkdir("big"); a.mkdir("big/sub")
        for i in range(files):
            a.create_file(f"big/f{i}", payload(f"F{i}", size))
            a.create_file(f"big/sub/s{i}", payload(f"S{i}", size))
        self.fs.close()
        return files * 2 * size

    def _plan(self):
        fs = FileSystem(self.db_path)
        handle = fs.move("/alpha/big", "/beta")
        move_id = handle.id
        fs.close()
        return move_id

    def _driver(self, move_id, journal, stop_after=None):
        argv = [sys.executable, "-m", "hqfs.driver", self.db_path, str(move_id), journal]
        if stop_after is not None:
            argv.append(str(stop_after))
        return subprocess.Popen(argv, cwd=ROOT, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE)

    def test_sigkill_midmove_then_recover(self):
        total = self._seed()
        move_id = self._plan()
        journal = os.path.join(self.tmpdir, "journal.jsonl")
        # Run the driver but stop it after 5 items, then kill it.
        proc = self._driver(move_id, journal, stop_after=5)
        out, err = proc.communicate(timeout=30)
        self.assertEqual(proc.returncode, 0, err.decode())
        # Start it again for the rest, and kill it partway through the sleep.
        proc = self._driver(move_id, journal)
        # Give it a moment to commit some items, then kill hard.
        time.sleep(0.05)
        if proc.poll() is None:
            proc.send_signal(signal.SIGKILL)
        proc.communicate(timeout=30)

        fs = FileSystem(self.db_path)
        try:
            mid = fs.move_status(move_id)
            # The move is either already committed (fast machine) or open.
            if mid["phase"] == "open":
                self.assertGreater(mid["done"], 0)
                self.assertLess(mid["done"], mid["total"])
            recovered = fs.recover()
            self.assertEqual(len(recovered), 1)
            self.assertEqual(recovered[0]["phase"], "committed")
            alpha = fs.project("alpha")
            beta = fs.project("beta")
            self.assertEqual(alpha["charged"], 0)
            self.assertEqual(beta["charged"], total)
            self.assertEqual(fs.verify(), [])
            # every file is present exactly once with the right bytes
            snap = fs.snapshot()
            for i in range(12):
                self.assertIn(f"/beta/big/f{i}", snap)
                self.assertIn(f"/beta/big/sub/s{i}", snap)
                self.assertEqual(fs.read(f"/beta/big/f{i}"), payload(f"F{i}", 4096))
            self.assertFalse(any(p.startswith("/alpha/big/") for p in snap))
        finally:
            fs.close()

    def test_sigkill_leaves_no_duplicate_and_no_half_tree(self):
        total = self._seed(files=8, size=1024)
        move_id = self._plan()
        journal = os.path.join(self.tmpdir, "j.jsonl")
        proc = self._driver(move_id, journal)
        time.sleep(0.03)
        if proc.poll() is None:
            proc.send_signal(signal.SIGKILL)
        proc.communicate(timeout=30)
        fs = FileSystem(self.db_path)
        try:
            # Before recovery: the union of both projects holds each file once.
            snap = fs.snapshot()
            names = sorted(os.path.basename(p) for p in snap)
            self.assertEqual(len(names), len(set(names)), "a file was duplicated")
            self.assertEqual(fs.verify(), [])
            fs.recover()
            self.assertEqual(fs.project("alpha")["charged"], 0)
            self.assertEqual(fs.project("beta")["charged"], total)
            self.assertEqual(fs.verify(), [])
        finally:
            fs.close()

    def test_driver_stop_after_is_resumable(self):
        self._seed(files=5, size=512)
        move_id = self._plan()
        journal = os.path.join(self.tmpdir, "j2.jsonl")
        proc = self._driver(move_id, journal, stop_after=3)
        out, err = proc.communicate(timeout=30)
        self.assertEqual(proc.returncode, 0, err.decode())
        fs = FileSystem(self.db_path)
        try:
            status = fs.move_status(move_id)
            self.assertEqual(status["phase"], "open")
            self.assertGreater(status["done"], 0)
            fs.recover()
            self.assertEqual(fs.move_status(move_id)["phase"], "committed")
            self.assertEqual(fs.verify(), [])
        finally:
            fs.close()


if __name__ == "__main__":
    unittest.main()
