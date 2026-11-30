"""Shared fixtures."""

from __future__ import annotations

import shutil
import tempfile

from hqfs import FileSystem

# Deterministic payloads: each call names a distinct block.
def payload(tag: str, size: int) -> bytes:
    seed = (tag.encode() * ((size // max(1, len(tag))) + 1))[:size]
    return seed


class DbCase:
    """Mixin giving each test an isolated on-disk database."""

    def setUp(self):
        self.tmpdir = tempfile.mkdtemp(prefix="hqfs-")
        self.db_path = f"{self.tmpdir}/fs.db"
        self.fs = FileSystem(self.db_path)

    def tearDown(self):
        try:
            self.fs.close()
        finally:
            shutil.rmtree(self.tmpdir, ignore_errors=True)

    def reopen(self):
        self.fs.close()
        self.fs = FileSystem(self.db_path)
        return self.fs

    def tree_files(self):
        out = {}
        for path in self.fs.snapshot():
            out[path] = self.fs.snapshot()[path]
        return out
