"""SQLite storage: schema, connection setup, and a tiny transaction wrapper.

The database is the source of truth.  Every mutation runs in one
``BEGIN IMMEDIATE`` transaction, so a simulated process exit is exactly
"raise before COMMIT": SQLite rolls that mutation back in full, and any
already-committed step of a journaled move survives.
"""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager

SCHEMA = """
CREATE TABLE counters(name TEXT PRIMARY KEY, value INTEGER NOT NULL);
INSERT INTO counters(name, value) VALUES
    ('node', 0), ('block', 0), ('extent', 0), ('claim', 0), ('move', 0);

CREATE TABLE projects(
    id        INTEGER PRIMARY KEY,
    name      TEXT NOT NULL UNIQUE,
    capacity  INTEGER NOT NULL,
    accepting INTEGER NOT NULL DEFAULT 1,
    root      INTEGER,
    seq       INTEGER NOT NULL DEFAULT 0
);

-- Per-directory limits.  A directory without a row inherits nothing but its
-- project limit; a row bounds everything below it as well as itself.
CREATE TABLE quotas(node INTEGER PRIMARY KEY, capacity INTEGER NOT NULL);

CREATE TABLE nodes(
    id      INTEGER PRIMARY KEY,
    proj    INTEGER NOT NULL,
    parent  INTEGER,
    name    TEXT NOT NULL,
    kind    INTEGER NOT NULL,          -- 1 = dir, 2 = file
    level   INTEGER NOT NULL DEFAULT 0,
    created INTEGER NOT NULL,
    size    INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX node_root_name ON nodes(name) WHERE parent IS NULL;
CREATE UNIQUE INDEX node_name ON nodes(parent, name) WHERE parent IS NOT NULL;
CREATE INDEX node_parent ON nodes(parent);
CREATE INDEX node_proj ON nodes(proj);

-- Immutable content-addressed bytes.  ``origin`` records the project that
-- first introduced the block; references may be shared by any project.
CREATE TABLE blocks(
    id     INTEGER PRIMARY KEY,
    data   BLOB NOT NULL,
    sha    TEXT NOT NULL,
    length INTEGER NOT NULL,
    origin INTEGER NOT NULL
);
CREATE INDEX block_sha ON blocks(sha);
CREATE TABLE extents(
    id       INTEGER PRIMARY KEY,
    file     INTEGER NOT NULL,
    position INTEGER NOT NULL,
    block    INTEGER NOT NULL
);
CREATE UNIQUE INDEX extent_pos ON extents(file, position);
CREATE INDEX extent_block ON extents(block);

-- Pointwise write reservations.  Rows are kept after resolution so the
-- harness can audit hold times; only state='live' counts as pending.
CREATE TABLE claims(
    id       INTEGER PRIMARY KEY,
    node     INTEGER NOT NULL,
    nbytes   INTEGER NOT NULL,
    state    TEXT NOT NULL,            -- live | committed | failed | cancelled
    owner    TEXT,                     -- writer session, for crash reaping
    created  REAL NOT NULL,
    resolved REAL
);
CREATE INDEX claim_node ON claims(node);
CREATE INDEX claim_state ON claims(state);
CREATE INDEX claim_owner ON claims(owner, state);

CREATE TABLE moves(
    id         INTEGER PRIMARY KEY,
    src        INTEGER NOT NULL,
    dst        INTEGER NOT NULL,
    src_proj   INTEGER NOT NULL,
    dst_proj   INTEGER NOT NULL,
    strategy   TEXT NOT NULL,          -- incremental | freeze
    phase      TEXT NOT NULL,          -- open | committed | cancelled
    freeze     INTEGER NOT NULL DEFAULT 0,
    deadline   REAL,
    reason     TEXT,
    total      INTEGER NOT NULL DEFAULT 0,
    created    REAL NOT NULL,
    frozen_at  REAL,
    thawed_at  REAL,
    finished   REAL
);
CREATE TABLE move_items(
    move       INTEGER NOT NULL,
    node       INTEGER NOT NULL,
    shadow     INTEGER NOT NULL,       -- destination id for dirs; == node for files
    old_parent INTEGER,
    old_proj   INTEGER NOT NULL,
    new_parent INTEGER NOT NULL,
    new_proj   INTEGER NOT NULL,
    name       TEXT NOT NULL,
    kind       INTEGER NOT NULL,
    depth      INTEGER NOT NULL,
    bytes      INTEGER NOT NULL DEFAULT 0,
    done       INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (move, node)
);
CREATE INDEX mi_order ON move_items(move, done, depth, node);
CREATE INDEX mi_shadow ON move_items(move, shadow);
"""


class _NullLock:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class Db:
    """A connection plus an optional in-process lock shared by every user."""

    def __init__(self, raw: sqlite3.Connection, lock=None, path: str | None = None) -> None:
        self.raw = raw
        self.lock = lock
        self.path = path

    def _acq(self):
        return self.lock if self.lock is not None else _NullLock()

    def one(self, sql, args=()):
        with self._acq():
            return self.raw.execute(sql, args).fetchone()

    def all(self, sql, args=()):
        with self._acq():
            return self.raw.execute(sql, args).fetchall()

    def x(self, sql, args=()):
        with self._acq():
            return self.raw.execute(sql, args)

    def nextid(self, kind: str) -> int:
        with self._acq():
            row = self.raw.execute(
                "UPDATE counters SET value = value + 1 WHERE name = ? RETURNING value",
                (kind,),
            ).fetchone()
        return int(row["value"])

    def nextids(self, kind: str, n: int) -> int:
        """Reserve ``n`` ids and return the first."""
        with self._acq():
            row = self.raw.execute(
                "UPDATE counters SET value = value + ? WHERE name = ? RETURNING value",
                (int(n), kind),
            ).fetchone()
        return int(row["value"]) - int(n) + 1

    @contextmanager
    def tx(self, op: str = "mutation"):
        with self._acq():
            self.raw.execute("BEGIN IMMEDIATE")
            try:
                yield self
                hook = getattr(self, "precommit", None)
                if hook is not None:
                    hook(op)
                self.raw.execute("COMMIT")
            except BaseException:
                try:
                    self.raw.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise


def connect(path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(
        path, timeout=60.0, isolation_level=None, check_same_thread=False
    )
    conn.row_factory = sqlite3.Row
    if path != ":memory:":
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=FULL")
    conn.execute("PRAGMA busy_timeout=60000")
    return conn


def init_schema(conn: sqlite3.Connection) -> None:
    if conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='projects'"
    ).fetchone():
        return
    conn.execute("BEGIN IMMEDIATE")
    try:
        # ``executescript`` commits implicitly, so run statements one at a
        # time, accumulating until SQLite sees a complete statement (this
        # also copes with semicolons inside comments).
        buffer = ""
        for line in SCHEMA.splitlines(keepends=True):
            buffer += line
            if sqlite3.complete_statement(buffer):
                conn.execute(buffer)
                buffer = ""
        if buffer.strip():
            conn.execute(buffer)
        conn.execute("COMMIT")
    except BaseException:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        raise
