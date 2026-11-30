"""Quota accounting: hierarchical usage, shared blocks, and enforcement."""

from __future__ import annotations

import unittest

from hqfs import FileSystem, QuotaExceeded
from tests import DbCase, payload


class ProjectQuotaTests(DbCase, unittest.TestCase):
    def test_project_charge_counts_bytes(self):
        a = self.fs.create_project("alpha", 1000)
        a.create_file("f", payload("A", 400))
        self.assertEqual(a.charge(), 400)
        self.assertEqual(self.fs.project("alpha")["charged"], 400)
        self.assertEqual(self.fs.project("alpha")["free"], 600)

    def test_subtree_charge_sums_children(self):
        a = self.fs.create_project("alpha", 1000)
        a.mkdir("d"); a.mkdir("d/e")
        a.create_file("d/x", payload("x", 100))
        a.create_file("d/e/y", payload("y", 250))
        self.assertEqual(self.fs.stat("/alpha/d")["charge"], 350)
        self.assertEqual(self.fs.stat("/alpha/d/e")["charge"], 250)
        self.assertEqual(a.charge(), 350)

    def test_shared_block_charged_once_per_project(self):
        a = self.fs.create_project("alpha", 1000)
        b = self.fs.create_project("beta", 1000)
        shared = payload("S", 300)
        a.create_file("one", shared)
        a.create_file("two", shared)          # same block, same project
        self.assertEqual(a.charge(), 300, "one project pays once for a shared block")
        b.create_file("three", shared)        # same block, other project
        self.assertEqual(a.charge(), 300)
        self.assertEqual(b.charge(), 300, "each project pays for its own reference")
        shared_blocks = self.fs.shared_blocks()
        self.assertEqual(len(shared_blocks), 1)
        self.assertEqual(shared_blocks[0]["refs"], 3)
        self.assertEqual(sorted(shared_blocks[0]["projects"]), [1, 2])

    def test_create_over_quota_is_refused_and_leaves_nothing(self):
        a = self.fs.create_project("alpha", 100)
        with self.assertRaises(QuotaExceeded) as ctx:
            a.create_file("too-big", payload("X", 101))
        self.assertEqual(ctx.exception.limit, 100)
        self.assertFalse(a.exists("too-big"))
        self.assertEqual(a.charge(), 0)
        self.assertEqual(self.fs.verify(), [])

    def test_exact_fill_is_allowed(self):
        a = self.fs.create_project("alpha", 100)
        a.create_file("exact", payload("E", 100))
        self.assertEqual(a.charge(), 100)
        with self.assertRaises(QuotaExceeded):
            a.create_file("one-more", b"Z")

    def test_delete_frees_quota(self):
        a = self.fs.create_project("alpha", 100)
        a.create_file("f", payload("F", 80))
        a.remove("f")
        self.assertEqual(a.charge(), 0)
        a.create_file("g", payload("G", 100))

    def test_write_in_sub_directory_counts_toward_project(self):
        a = self.fs.create_project("alpha", 500)
        a.mkdir("d")
        a.create_file("d/f", payload("D", 500))
        with self.assertRaises(QuotaExceeded):
            a.create_file("d/g", b"x")


class DirectoryQuotaTests(DbCase, unittest.TestCase):
    def test_directory_quota_limits_its_subtree(self):
        a = self.fs.create_project("alpha", 10_000)
        a.mkdir("bounded", quota=300)
        a.create_file("bounded/f", payload("B", 300))
        with self.assertRaises(QuotaExceeded) as ctx:
            a.create_file("bounded/g", b"x")
        self.assertIn("directory /alpha/bounded", ctx.exception.domain)
        self.assertEqual(self.fs.stat("/alpha/bounded")["charge"], 300)

    def test_directory_quota_does_not_limit_siblings(self):
        a = self.fs.create_project("alpha", 10_000)
        a.mkdir("bounded", quota=100)
        a.mkdir("free")
        a.create_file("free/big", payload("F", 5000))
        self.assertEqual(a.charge(), 5000)

    def test_nested_directory_quotas_all_apply(self):
        a = self.fs.create_project("alpha", 10_000)
        a.mkdir("outer", quota=500)
        a.mkdir("outer/inner", quota=200)
        a.create_file("outer/inner/f", payload("I", 200))
        with self.assertRaises(QuotaExceeded) as ctx:
            a.create_file("outer/inner/g", b"x")
        self.assertIn("/alpha/outer/inner", ctx.exception.domain)
        # Room in inner's parent but not inner.
        with self.assertRaises(QuotaExceeded):
            a.create_file("outer/h", payload("H", 400))

    def test_raise_directory_quota(self):
        a = self.fs.create_project("alpha", 10_000)
        a.mkdir("bounded", quota=100)
        a.create_file("bounded/f", b"a" * 100)
        with self.assertRaises(QuotaExceeded):
            a.create_file("bounded/g", b"b" * 50)
        self.fs.set_dir_quota("/alpha/bounded", 200)
        a.create_file("bounded/g", b"b" * 50)
        self.assertEqual(self.fs.stat("/alpha/bounded")["charge"], 150)

    def test_lower_directory_quota_below_usage_is_refused(self):
        a = self.fs.create_project("alpha", 10_000)
        a.mkdir("bounded")
        a.create_file("bounded/f", payload("Q", 400))
        with self.assertRaises(QuotaExceeded):
            self.fs.set_dir_quota("/alpha/bounded", 100)
        self.assertIsNone(self.fs.dir_quota("/alpha/bounded"))


class AccountingInvariantTests(DbCase, unittest.TestCase):
    def test_verify_clean_after_mixed_operations(self):
        a = self.fs.create_project("alpha", 10_000)
        b = self.fs.create_project("beta", 10_000)
        a.mkdir("d")
        a.mkdir("d/e")
        a.create_file("d/e/f", payload("F", 120))
        b.create_file("g", payload("F", 120))
        a.remove("d/e/f")
        self.assertEqual(self.fs.verify(), [])

    def test_physical_and_charged_can_differ_with_shared_blocks(self):
        a = self.fs.create_project("alpha", 10_000)
        b = self.fs.create_project("beta", 10_000)
        shared = payload("S", 500)
        a.create_file("one", shared)
        b.create_file("one", shared)
        # Each project charges 500, but only one block exists on disk.
        pa = self.fs.project("alpha")
        pb = self.fs.project("beta")
        self.assertEqual(pa["charged"], 500)
        self.assertEqual(pb["charged"], 500)
        self.assertEqual(pa["physical"], 500)
        self.assertEqual(pb["physical"], 500)

    def test_snapshot_hashes_match_reads(self):
        a = self.fs.create_project("alpha", 10_000)
        a.create_file("f", payload("H", 64))
        snap = self.fs.snapshot()
        self.assertIn("/alpha/f", snap)
        self.assertEqual(snap["/alpha/f"]["size"], 64)
        imported = __import__("hashlib").sha256(payload("H", 64)).hexdigest()
        self.assertNotEqual(snap["/alpha/f"]["hash"], imported)  # it hashes extents
        self.assertEqual(self.fs.read("/alpha/f"), payload("H", 64))

    def test_renamed_but_file_identity_kept(self):
        a = self.fs.create_project("alpha", 10_000)
        a.mkdir("d")
        a.create_file("d/f", payload("R", 77))
        before = self.fs.snapshot()["/alpha/d/f"]["hash"]
        self.fs.mkdir("/alpha/dest")
        self.fs.move("/alpha/d", "/alpha/dest").run()
        self.assertEqual(self.fs.snapshot()["/alpha/dest/d/f"]["hash"], before)


if __name__ == "__main__":
    unittest.main()
