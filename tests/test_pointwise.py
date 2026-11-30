"""Pointwise writes: claims, confirmed commits, and no residue after failure."""

from __future__ import annotations

import unittest

from hqfs import FileSystem, QuotaClosed, QuotaExceeded
from tests import DbCase, payload


class ClaimTests(DbCase, unittest.TestCase):
    def test_open_holds_nothing_until_write(self):
        a = self.fs.create_project("alpha", 1000)
        a.create_file("f")
        handle = a.open("f")
        self.assertEqual(a.pending(), 0)
        self.assertEqual(a.charge(), 0)
        handle.close()
        self.assertEqual(a.pending(), 0)

    def test_buffered_bytes_are_pending_not_charged(self):
        a = self.fs.create_project("alpha", 1000)
        a.create_file("f")
        handle = a.open("f")
        handle.write(b"12345")
        self.assertEqual(a.pending(), 5)
        self.assertEqual(a.charge(), 0)
        handle.abort()
        self.assertEqual(a.pending(), 0)
        self.assertEqual(a.read("f"), b"")

    def test_commit_charges_and_appends(self):
        a = self.fs.create_project("alpha", 1000)
        a.create_file("f", b"hello ")
        a.write("f", b"world")
        self.assertEqual(a.read("f"), b"hello world")
        self.assertEqual(a.charge(), 11)
        self.assertEqual(a.pending(), 0)

    def test_claim_rejected_over_quota_leaves_no_trace(self):
        a = self.fs.create_project("alpha", 10)
        a.create_file("f")
        handle = a.open("f")
        with self.assertRaises(QuotaExceeded):
            handle.write(b"x" * 11)
        self.assertEqual(a.pending(), 0)       # the partial admission rolled back
        self.assertEqual(a.read("f"), b"")
        self.assertEqual(a.charge(), 0)
        self.assertEqual(self.fs.verify(), [])

    def test_failed_commit_of_partial_claim_leaves_nothing(self):
        a = self.fs.create_project("alpha", 1000)
        a.create_file("f")
        claim = a.reserve("f", 50)
        self.assertEqual(a.pending(), 50)
        claim.cancel()
        self.assertEqual(a.pending(), 0)
        self.assertEqual(a.read("f"), b"")

    def test_second_open_is_refused(self):
        a = self.fs.create_project("alpha", 1000)
        a.create_file("f")
        handle = a.open("f")
        with self.assertRaises(Exception):
            a.open("f")
        handle.abort()
        a.open("f").abort()

    def test_abort_releases_pending(self):
        a = self.fs.create_project("alpha", 1000)
        a.create_file("f")
        with a.open("f") as handle:
            handle.write(b"abcdef")
        self.assertEqual(a.charge(), 6)
        handle = a.open("f")
        handle.write(b"0123456789")
        self.assertEqual(a.pending(), 10)
        handle.abort()
        self.assertEqual(a.pending(), 0)
        self.assertEqual(a.charge(), 6)
        self.assertEqual(a.read("f"), b"abcdef")

    def test_context_manager_aborts_on_exception(self):
        a = self.fs.create_project("alpha", 1000)
        a.create_file("f")
        with self.assertRaises(RuntimeError):
            with a.open("f") as handle:
                handle.write(b"abc")
                raise RuntimeError("boom")
        self.assertEqual(a.pending(), 0)
        self.assertEqual(a.read("f"), b"")
        self.assertEqual(a.charge(), 0)

    def test_claim_survives_reopen_of_filesystem(self):
        a = self.fs.create_project("alpha", 1000)
        a.create_file("f")
        handle = a.open("f")
        handle.write(b"pending")
        self.reopen()
        self.assertEqual(self.fs.project("alpha")["pending"], 7)
        # the old handle's session is gone; reap it
        dead = handle.fs.session
        self.fs.reap_session(dead)
        self.assertEqual(self.fs.project("alpha")["pending"], 0)
        self.assertEqual(self.fs.read("/alpha/f"), b"")

    def test_claim_hold_time_is_recorded(self):
        a = self.fs.create_project("alpha", 1000)
        a.create_file("f")
        claim = a.reserve("f", 10)
        record = self.fs.claim(claim.id)
        self.assertEqual(record["state"], "live")
        self.assertGreaterEqual(record["held_for"], 0.0)
        claim.cancel()
        record = self.fs.claim(claim.id)
        self.assertEqual(record["state"], "cancelled")
        self.assertIsNotNone(record["resolved"])


class ShutdownTests(DbCase, unittest.TestCase):
    def test_shutdown_blocks_new_writes(self):
        a = self.fs.create_project("alpha", 1000)
        a.create_file("f")
        self.fs.shutdown("alpha")
        with self.assertRaises(QuotaClosed):
            a.create_file("g", b"x")
        with self.assertRaises(QuotaClosed):
            a.open("f")
        self.fs.reopen("alpha")
        a.write("f", b"ok")

    def test_write_in_flight_when_project_shuts_down_loses_its_charge(self):
        """The confirmed-before-shutdown write lands; the one after does not."""
        a = self.fs.create_project("alpha", 1000)
        a.create_file("confirmed", b"")
        a.create_file("late", b"")
        # Writer A writes and commits before the shutdown.
        with a.open("confirmed") as handle:
            handle.write(payload("C", 100))
        # Writer B holds a claim, the project shuts down, then B commits.
        stuck = a.open("late")
        stuck.write(payload("L", 200))
        self.assertEqual(a.pending(), 200)
        self.fs.shutdown("alpha")
        with self.assertRaises(QuotaClosed):
            stuck.commit()
        stuck.abort()
        self.assertEqual(a.pending(), 0)
        self.assertEqual(a.charge(), 100, "only the confirmed write stays charged")
        self.assertEqual(a.read("confirmed"), payload("C", 100))
        self.assertEqual(a.read("late"), b"")
        self.assertEqual(self.fs.verify(), [])

    def test_commit_failure_marks_claim_failed_not_live(self):
        a = self.fs.create_project("alpha", 1000)
        a.create_file("f")
        claim = a.reserve("f", 10)
        self.fs.shutdown("alpha")
        with self.assertRaises(QuotaClosed):
            claim.commit(b"0123456789")
        record = self.fs.claim(claim.id)
        self.assertEqual(record["state"], "failed")
        self.assertIsNotNone(record["resolved"])
        self.assertEqual(a.pending(), 0)


if __name__ == "__main__":
    unittest.main()
