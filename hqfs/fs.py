"""The public file-system object: projects, paths, pointwise writes, moves."""

from __future__ import annotations

import hashlib
import threading
import time
import uuid

from . import account, moves
from .errors import (
    AlreadyExists,
    FsError,
    IsADirectory,
    MoveInProgress,
    NotADirectory,
    NotFound,
    QuotaClosed,
    QuotaExceeded,
    Timeout,
    WriteFailed,
)
from .store import Db, connect, init_schema

DIR = 1
FILE = 2


class _Frozen(Exception):
    """Internal: a write landed in a freeze window; retried after waiting."""

    def __init__(self, node_id):
        self.node_id = node_id
        super().__init__(f"node {node_id} is inside a frozen move")


class Handle:
    """An open file.  Admitted-but-unwritten bytes hold a live claim."""

    __slots__ = ("fs", "claim", "node", "project", "path", "_buf", "_open")

    def __init__(self, fs, claim_id, node_id, project, path):
        self.fs = fs
        self.claim = claim_id
        self.node = node_id
        self.project = project
        self.path = path
        self._buf = bytearray()
        self._open = True

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        if exc_type is not None:
            self.abort()
            return False
        try:
            self.commit()
        except BaseException:
            self.abort()
            raise
        return False

    @property
    def pending(self) -> int:
        return self.fs._claim_nbytes(self.claim)

    @property
    def buffered(self) -> int:
        return len(self._buf)

    @property
    def open(self) -> bool:
        return self._open

    def write(self, data) -> int:
        if not self._open:
            raise FsError("handle is closed")
        if isinstance(data, str):
            data = data.encode()
        data = bytes(data)
        if not data:
            return 0
        self.fs._admit(self.claim, self.node, len(self._buf) + len(data))
        self._buf += data
        return len(data)

    def commit(self) -> int:
        """Land the confirmed write, or fail leaving no charge behind."""
        if not self._open:
            raise FsError("handle is closed")
        try:
            self.fs._commit(self.claim, self.node, bytes(self._buf))
            return len(self._buf)
        finally:
            self._open = False
            self._buf.clear()

    def abort(self) -> None:
        if not self._open:
            return
        self.fs._resolve_claim(self.claim, "cancelled")
        self._open = False
        self._buf.clear()

    close = abort


class Claim:
    """A bare reservation, for callers that confirm a write later."""

    __slots__ = ("fs", "id", "node", "path", "_open")

    def __init__(self, fs, cid, node, path):
        self.fs = fs
        self.id = cid
        self.node = node
        self.path = path
        self._open = True

    @property
    def nbytes(self) -> int:
        return self.fs._claim_nbytes(self.id)

    @property
    def live(self) -> bool:
        record = self.fs.claim(self.id)
        return record is not None and record["state"] == "live"

    def commit(self, data=b"") -> int:
        if not self._open:
            raise FsError("claim is closed")
        data = data.encode() if isinstance(data, str) else bytes(data)
        try:
            self.fs._commit(self.id, self.node, data)
            return len(data)
        finally:
            self._open = False

    def cancel(self) -> None:
        if not self._open:
            return
        self.fs._resolve_claim(self.id, "cancelled")
        self._open = False

    close = cancel

    def __repr__(self):  # pragma: no cover
        return f"Claim({self.id}, {self.path!r}, {self.nbytes}B)"


class MoveHandle:
    """A journaled move the caller drives one item at a time."""

    def __init__(self, fs, move_id):
        self.fs = fs
        self.id = move_id

    @property
    def status(self) -> dict:
        return moves.status(self.fs._db, self.id)

    def step(self) -> str:
        event = moves.step(self.fs._db, self.id)
        self.fs._wake()
        return event

    def run(self, *, crash_after=None, pause_after=None) -> str:
        try:
            return moves.finish(
                self.fs._db, self.id, crash_after=crash_after, pause_after=pause_after
            )
        finally:
            self.fs._wake()

    def cancel(self, reason="cancelled") -> dict:
        moves.cancel(self.fs._db, self.id, reason)
        self.fs._wake()
        return self.status


class Project:
    """A view whose paths are relative to one project root."""

    def __init__(self, fs, project_id, name):
        self.fs = fs
        self.id = int(project_id)
        self.name = name

    def _abs(self, path) -> str:
        return "/".join([self.name, *FileSystem.split(path)])

    def exists(self, path) -> bool:
        return self.fs.exists(self._abs(path))

    def listdir(self, path="/") -> list:
        return self.fs.listdir(self._abs(path))

    def walk(self, path="/") -> list:
        return self.fs.walk(self._abs(path))

    def read(self, path) -> bytes:
        return self.fs.read(self._abs(path))

    def stat(self, path="/") -> dict:
        return self.fs.stat(self._abs(path))

    def mkdir(self, path, quota=None) -> int:
        return self.fs.mkdir(self._abs(path), quota=quota)

    def create_file(self, path, data=b"") -> int:
        return self.fs.create_file(self._abs(path), data)

    def remove(self, path) -> None:
        self.fs.remove(self._abs(path))

    def open(self, path) -> Handle:
        return self.fs.open(self._abs(path))

    def reserve(self, path, nbytes) -> Claim:
        return self.fs.reserve(self._abs(path), nbytes)

    def write(self, path, data) -> int:
        return self.fs.write(self._abs(path), data)

    def info(self) -> dict:
        return self.fs.project(self.id)

    def charge(self) -> int:
        return account.project_charge(self.fs._db, self.id)

    def pending(self) -> int:
        return account.pending_project(self.fs._db, self.id)

    def __repr__(self):  # pragma: no cover
        return f"Project({self.id}, {self.name!r})"


class FileSystem:
    def __init__(self, path: str = ":memory:", *, session: str | None = None) -> None:
        self.path = path
        self.session = session or uuid.uuid4().hex
        self._conn = connect(path)
        init_schema(self._conn)
        self._db = Db(self._conn, threading.RLock(), path)
        self._cond = threading.Condition(threading.RLock())
        self._db.precommit = None

    # -- lifecycle ------------------------------------------------------
    def close(self) -> None:
        """Close the connection; live claims stay charged for reaping."""
        with self._db.lock:
            self._conn.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False

    def set_crash_hook(self, hook) -> None:
        """``hook(op)`` runs just before every mutation commits.

        Raising :class:`~hqfs.errors.CrashInjected` simulates a process exit
        at that instant; SQLite rolls that mutation back in full.
        """
        self._db.precommit = hook

    def crash(self) -> None:
        """Simulate the owning process dying, then provide a fresh connection.

        Every unresolved claim of this session is released (a dead process
        cannot confirm a write), and open moves stay open for
        :meth:`recover`.  Blocked writers wake and retry against the new
        state.  The object remains usable, standing in for a restart.
        """
        try:
            self.reap_session(self.session)
        except Exception:  # pragma: no cover - database already gone
            pass
        with self._db.lock:
            try:
                self._conn.close()
            except Exception:  # pragma: no cover
                pass
        self._conn = connect(self.path)
        self.session = uuid.uuid4().hex
        self._db = Db(self._conn, self._db.lock, self.path)
        self._wake()

    def _wake(self) -> None:
        with self._cond:
            self._cond.notify_all()

    # -- projects -------------------------------------------------------
    def create_project(self, name, limit, *, quota=None) -> Project:
        if quota is not None:
            limit = quota
        limit = int(limit)
        if limit < 0:
            raise FsError("limit must be non-negative")
        with self._db.tx("create_project"):
            if self._db.one("SELECT 1 FROM projects WHERE name = ?", (name,)):
                raise AlreadyExists(f"project {name}")
            root = self._db.nextid("node")
            cur = self._db.x(
                "INSERT INTO projects(name, capacity, root) VALUES (?, ?, ?)",
                (name, limit, root),
            )
            pid = cur.lastrowid
            self._db.x(
                "INSERT INTO nodes(id, proj, parent, name, kind, level, created)"
                " VALUES (?, ?, NULL, ?, ?, 0, ?)",
                (root, pid, name, DIR, time.time_ns()),
            )
        return Project(self, pid, name)

    def project(self, project) -> dict:
        row = self._project_row(project)
        pid = int(row["id"])
        charged = account.project_charge(self._db, pid)
        pending = account.pending_project(self._db, pid)
        physical = int(
            self._db.one(
                "SELECT COALESCE(SUM(b.length), 0) AS u FROM blocks b"
                " JOIN extents e ON e.block = b.id JOIN nodes n ON n.id = e.file"
                " WHERE n.proj = ?",
                (pid,),
            )["u"]
        )
        return {
            "id": pid,
            "name": row["name"],
            "capacity": int(row["capacity"]),
            "accepting": bool(row["accepting"]),
            "root": int(row["root"]),
            "root_path": "/" + row["name"],
            "charged": charged,
            "pending": pending,
            "physical": physical,
            "free": int(row["capacity"]) - charged - pending,
            "seq": int(row["seq"]),
        }

    def _project_row(self, project):
        with self._db.lock:
            if isinstance(project, Project):
                project = project.id
            if isinstance(project, int) and not isinstance(project, bool):
                row = self._conn.execute(
                    "SELECT * FROM projects WHERE id = ?", (project,)
                ).fetchone()
            else:
                row = self._conn.execute(
                    "SELECT * FROM projects WHERE name = ?", (str(project),)
                ).fetchone()
        if row is None:
            raise NotFound(f"project {project}")
        return row

    def project_handle(self, project) -> Project:
        row = self._project_row(project)
        return Project(self, int(row["id"]), row["name"])

    def projects(self) -> list:
        return [
            self.project(r["id"])
            for r in self._db.all("SELECT id FROM projects ORDER BY id")
        ]

    def shutdown(self, project) -> int:
        """Stop admitting writes for ``project``; returns its live claims."""
        pid = int(self._project_row(project)["id"])
        with self._db.tx("shutdown"):
            self._db.x("UPDATE projects SET accepting = 0 WHERE id = ?", (pid,))
            return int(
                self._db.one(
                    "SELECT COUNT(*) AS n FROM claims WHERE state = 'live'"
                    " AND node IN (SELECT id FROM nodes WHERE proj = ?)",
                    (pid,),
                )["n"]
            )

    def reopen(self, project) -> None:
        pid = int(self._project_row(project)["id"])
        with self._db.tx("reopen"):
            self._db.x("UPDATE projects SET accepting = 1 WHERE id = ?", (pid,))

    def set_limit(self, project, limit) -> dict:
        pid = int(self._project_row(project)["id"])
        limit = int(limit)
        with self._db.tx("set_limit"):
            used = account.project_charge(self._db, pid) + account.pending_project(
                self._db, pid
            )
            if used > limit:
                raise QuotaExceeded(f"project {pid}", used, limit)
            self._db.x("UPDATE projects SET capacity = ? WHERE id = ?", (limit, pid))
        return self.project(pid)

    def set_dir_quota(self, path, limit) -> None:
        node = self.resolve(path)
        if int(node["kind"]) != DIR:
            raise NotADirectory(path)
        limit = int(limit)
        label = account.path_of(self._db, int(node["id"]))
        with self._db.tx("set_dir_quota"):
            used = account.dir_charge(self._db, int(node["id"])) + account.pending_dir(
                self._db, int(node["id"])
            )
            if used > limit:
                raise QuotaExceeded(f"directory {label}", used, limit)
            self._db.x(
                "INSERT INTO quotas(node, capacity) VALUES (?, ?)"
                " ON CONFLICT(node) DO UPDATE SET capacity = excluded.capacity",
                (int(node["id"]), limit),
            )

    def dir_quota(self, path):
        node = self.resolve(path)
        row = self._db.one("SELECT capacity FROM quotas WHERE node = ?", (int(node["id"]),))
        return None if row is None else int(row["capacity"])

    # -- paths ----------------------------------------------------------
    @staticmethod
    def split(path) -> list:
        if isinstance(path, (list, tuple)):
            return [str(p) for p in path if str(p) not in ("", ".")]
        if isinstance(path, (bytes, bytearray)):
            path = path.decode()
        return [p for p in str(path).split("/") if p not in ("", ".")]

    def resolve(self, path):
        parts = self.split(path)
        if not parts:
            raise FsError("the virtual root is not a node; name a project root")
        cur = None
        for i, name in enumerate(parts):
            if cur is None:
                row = self._db.one(
                    "SELECT id FROM nodes WHERE parent IS NULL AND name = ?", (name,)
                )
            else:
                if int(cur["kind"]) != DIR:
                    raise NotADirectory("/" + "/".join(parts[:i]))
                row = self._db.one(
                    "SELECT id FROM nodes WHERE parent = ? AND name = ?",
                    (int(cur["id"]), name),
                )
            if row is None:
                raise NotFound("/" + "/".join(parts))
            cur = self._db.one("SELECT * FROM nodes WHERE id = ?", (int(row["id"]),))
        return cur

    def exists(self, path) -> bool:
        try:
            self.resolve(path)
            return True
        except (NotFound, NotADirectory):
            return False

    def node_id(self, path) -> int:
        return int(self.resolve(path)["id"])

    def path_of(self, node_id: int) -> str:
        return account.path_of(self._db, node_id)

    # -- reads ----------------------------------------------------------
    def read(self, path) -> bytes:
        node = self.resolve(path)
        if int(node["kind"]) == DIR:
            raise IsADirectory(str(path))
        rows = self._db.all(
            "SELECT b.data FROM extents e JOIN blocks b ON b.id = e.block"
            " WHERE e.file = ? ORDER BY e.position",
            (int(node["id"]),),
        )
        return b"".join(bytes(r["data"]) for r in rows)

    def listdir(self, path) -> list:
        node = self.resolve(path)
        if int(node["kind"]) != DIR:
            raise NotADirectory(str(path))
        return [
            r["name"]
            for r in self._db.all(
                "SELECT name FROM nodes WHERE parent = ? ORDER BY name", (int(node["id"]),)
            )
        ]

    def walk(self, path="/") -> list:
        out = []
        if path == "/" or path is None:
            roots = self._db.all(
                "SELECT id, name FROM nodes WHERE parent IS NULL ORDER BY name"
            )
            for r in roots:
                out.append(self._walk_entry(int(r["id"]), "/" + r["name"]))
                self._walk_children(int(r["id"]), "/" + r["name"], out)
            return out
        node = self.resolve(path)
        if int(node["kind"]) != DIR:
            raise NotADirectory(str(path))
        base = account.path_of(self._db, int(node["id"]))
        self._walk_children(int(node["id"]), base, out)
        return out

    def _walk_entry(self, node_id, path):
        node = self._db.one("SELECT * FROM nodes WHERE id = ?", (int(node_id),))
        return {
            "path": path,
            "id": int(node_id),
            "kind": "dir" if int(node["kind"]) == DIR else "file",
            "size": int(node["size"]),
            "charge": account.node_charge(self._db, int(node_id)),
            "project": int(node["proj"]),
        }

    def _walk_children(self, node_id, prefix, out):
        for row in self._db.all(
            "SELECT id, name FROM nodes WHERE parent = ? ORDER BY name", (int(node_id),)
        ):
            path = prefix + "/" + row["name"]
            entry = self._walk_entry(int(row["id"]), path)
            out.append(entry)
            if entry["kind"] == "dir":
                self._walk_children(int(row["id"]), path, out)

    def stat(self, path) -> dict:
        node = self.resolve(path)
        return {
            "path": account.path_of(self._db, int(node["id"])),
            "kind": "dir" if int(node["kind"]) == DIR else "file",
            "size": int(node["size"]),
            "charge": account.node_charge(self._db, int(node["id"])),
            "project": int(node["proj"]),
        }

    def extents(self, path) -> list:
        node = self.resolve(path)
        if int(node["kind"]) == DIR:
            raise IsADirectory(str(path))
        return [
            {
                "position": int(r["position"]),
                "length": int(r["length"]),
                "block": int(r["block"]),
                "sha": r["sha"],
            }
            for r in self._db.all(
                "SELECT e.position, b.length, b.id AS block, b.sha FROM extents e"
                " JOIN blocks b ON b.id = e.block WHERE e.file = ? ORDER BY e.position",
                (int(node["id"]),),
            )
        ]

    def shared_blocks(self) -> list:
        rows = self._db.all(
            "SELECT b.id, b.sha, b.length, COUNT(e.id) AS refs FROM blocks b"
            " JOIN extents e ON e.block = b.id GROUP BY b.id HAVING refs > 1"
            " ORDER BY b.id"
        )
        out = []
        for row in rows:
            holders = self._db.all(
                "SELECT n.id FROM extents e JOIN nodes n ON n.id = e.file WHERE e.block = ?",
                (int(row["id"]),),
            )
            projs = sorted(
                {account.node_project(self._db, int(h["id"])) for h in holders}
            )
            out.append(
                {
                    "block": int(row["id"]),
                    "sha": row["sha"],
                    "length": int(row["length"]),
                    "refs": int(row["refs"]),
                    "paths": sorted(
                        account.path_of(self._db, int(h["id"])) for h in holders
                    ),
                    "projects": [p for p in projs if p is not None],
                }
            )
        return out

    def snapshot(self) -> dict:
        """Point-in-time view of every file: ``path -> {hash, size, project}``."""
        own = self.path != ":memory:"
        conn = connect(self.path) if own else self._conn
        try:
            if own:
                conn.execute("BEGIN")
            nodes = conn.execute(
                "SELECT id, parent, name, kind, proj FROM nodes"
            ).fetchall()
            by_id = {int(r["id"]): r for r in nodes}
            exts: dict[int, list] = {}
            for r in conn.execute(
                "SELECT e.file, b.sha, b.length FROM extents e"
                " JOIN blocks b ON b.id = e.block ORDER BY e.file, e.position"
            ):
                exts.setdefault(int(r["file"]), []).append((r["sha"], int(r["length"])))
            if own:
                conn.execute("COMMIT")
        finally:
            if own:
                conn.close()
        files = {}
        for nid, row in by_id.items():
            if int(row["kind"]) != FILE:
                continue
            parts = []
            cur = nid
            guard = 0
            while cur in by_id and guard < 100_000:
                guard += 1
                parts.append(by_id[cur]["name"])
                if by_id[cur]["parent"] is None:
                    break
                cur = int(by_id[cur]["parent"])
            digest = hashlib.sha256()
            total = 0
            for sha, length in exts.get(nid, []):
                digest.update(f"{sha}:{length};".encode())
                total += length
            files["/" + "/".join(reversed(parts))] = {
                "hash": digest.hexdigest(),
                "size": total,
                "project": int(row["proj"]),
            }
        return files

    def tree_atomic(self) -> dict:
        """Every file's path, hash, size and project, from one read snapshot.

        Unlike :meth:`snapshot` this keeps the transaction open while it
        assembles the paths, so the returned tree is a single consistent
        instant: no file appears under two paths, and none vanishes midway.
        """
        own = self.path != ":memory:"
        conn = connect(self.path) if own else self._conn
        try:
            if own:
                conn.execute("BEGIN")
            nodes = conn.execute(
                "SELECT id, parent, name, kind, proj FROM nodes"
            ).fetchall()
            by_id = {int(r["id"]): r for r in nodes}
            exts: dict[int, list] = {}
            for r in conn.execute(
                "SELECT e.file, b.sha, b.length FROM extents e"
                " JOIN blocks b ON b.id = e.block ORDER BY e.file, e.position"
            ):
                exts.setdefault(int(r["file"]), []).append((r["sha"], int(r["length"])))
            out = {}
            for nid, row in by_id.items():
                if int(row["kind"]) != FILE:
                    continue
                parts = []
                cur = nid
                guard = 0
                while cur in by_id and guard < 100_000:
                    guard += 1
                    parts.append(by_id[cur]["name"])
                    if by_id[cur]["parent"] is None:
                        break
                    cur = int(by_id[cur]["parent"])
                digest = hashlib.sha256()
                total = 0
                for sha, length in exts.get(nid, []):
                    digest.update(f"{sha}:{length};".encode())
                    total += length
                out["/" + "/".join(reversed(parts))] = {
                    "hash": digest.hexdigest(),
                    "size": total,
                    "project": int(row["proj"]),
                }
            if own:
                conn.execute("COMMIT")
            return out
        finally:
            if own:
                conn.close()

    # -- structure ------------------------------------------------------
    def _parent_for(self, path):
        parts = self.split(path)
        if not parts:
            raise FsError("cannot create the virtual root")
        if len(parts) == 1:
            if self._db.one(
                "SELECT 1 FROM nodes WHERE name = ? AND parent IS NULL", (parts[0],)
            ):
                raise AlreadyExists(str(path))
            raise NotFound(str(path))
        parent = self.resolve(parts[:-1])
        if int(parent["kind"]) != DIR:
            raise NotADirectory(str(path))
        return parent

    def mkdir(self, path, quota=None) -> int:
        parts = self.split(path)
        with self._db.tx("mkdir"):
            parent = self._parent_for(path)
            if moves.covered_by_open_move(self._db, int(parent["id"])):
                raise MoveInProgress("parent directory is part of an open move")
            if self._db.one(
                "SELECT 1 FROM nodes WHERE parent = ? AND name = ?",
                (int(parent["id"]), parts[-1]),
            ):
                raise AlreadyExists(str(path))
            nid = self._db.nextid("node")
            self._db.x(
                "INSERT INTO nodes(id, proj, parent, name, kind, level, created)"
                " VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    nid,
                    int(parent["proj"]),
                    int(parent["id"]),
                    parts[-1],
                    DIR,
                    int(parent["level"]) + 1,
                    time.time_ns(),
                ),
            )
            if quota is not None:
                self._db.x(
                    "INSERT INTO quotas(node, capacity) VALUES (?, ?)", (nid, int(quota))
                )
        return nid

    def create_file(self, path, data=b"") -> int:
        data = data.encode() if isinstance(data, str) else bytes(data)
        parts = self.split(path)
        with self._db.tx("create_file"):
            parent = self._parent_for(path)
            if moves.covered_by_open_move(self._db, int(parent["id"])):
                raise MoveInProgress("parent directory is part of an open move")
            if self._db.one(
                "SELECT 1 FROM nodes WHERE parent = ? AND name = ?",
                (int(parent["id"]), parts[-1]),
            ):
                raise AlreadyExists(str(path))
            pid = int(parent["proj"])
            if data:
                self._check_new(int(parent["id"]), len(data))
            nid = self._db.nextid("node")
            self._db.x(
                "INSERT INTO nodes(id, proj, parent, name, kind, level, created, size)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    nid,
                    pid,
                    int(parent["id"]),
                    parts[-1],
                    FILE,
                    int(parent["level"]) + 1,
                    time.time_ns(),
                    len(data),
                ),
            )
            if data:
                self._append(int(nid), pid, data)
        return nid

    def remove(self, path) -> None:
        node = self.resolve(path)
        if node["parent"] is None:
            raise FsError("cannot remove a project root")
        with self._db.tx("remove"):
            if moves.covered_by_open_move(self._db, int(node["id"])):
                raise MoveInProgress("node is part of an open move")
            node = self._db.one("SELECT * FROM nodes WHERE id = ?", (int(node["id"]),))
            if int(node["kind"]) == DIR:
                kids = self._db.one(
                    "SELECT COUNT(*) AS n FROM nodes WHERE parent = ?", (int(node["id"]),)
                )
                if int(kids["n"]):
                    raise FsError(
                        f"directory {self.path_of(int(node['id']))} is not empty"
                    )
                self._db.x("DELETE FROM quotas WHERE node = ?", (int(node["id"]),))
                self._db.x("DELETE FROM nodes WHERE id = ?", (int(node["id"]),))
            else:
                if self._db.one(
                    "SELECT 1 FROM claims WHERE node = ? AND state = 'live'",
                    (int(node["id"]),),
                ):
                    raise FsError(
                        f"{self.path_of(int(node['id']))} has a live write handle"
                    )
                self._db.x("DELETE FROM extents WHERE file = ?", (int(node["id"]),))
                self._db.x("DELETE FROM nodes WHERE id = ?", (int(node["id"]),))

    # -- pointwise writes ----------------------------------------------
    def _check_domains(self, node_id, extra, claim_id) -> None:
        for dom in account.quota_domains(self._db, int(node_id), exclude_claim=claim_id):
            if dom.used + dom.pend + int(extra) > dom.limit:
                raise QuotaExceeded(dom.label, dom.used + dom.pend + int(extra), dom.limit)

    def _check_new(self, parent_id, extra) -> None:
        pid = account.node_project(self._db, int(parent_id))
        if not account.project_accepting(self._db, int(pid)):
            raise QuotaClosed("project is shut down")
        for dom in account.quota_domains(self._db, int(parent_id), include_self=True):
            if dom.used + dom.pend + int(extra) > dom.limit:
                raise QuotaExceeded(dom.label, dom.used + dom.pend + int(extra), dom.limit)

    def _admit(self, claim_id, node_id, want) -> None:
        """Grow a live claim to ``want`` bytes against every live domain."""
        want = int(want)
        for _attempt in range(1_000_000):
            wait_unfrozen(self, node_id)
            try:
                self._admit_once(claim_id, node_id, want)
                return
            except _Frozen:
                continue

    def _admit_once(self, claim_id, node_id, want) -> None:
        with self._db.tx("admit"):
            claim = self._db.one("SELECT * FROM claims WHERE id = ?", (int(claim_id),))
            if claim is None or claim["state"] != "live":
                raise WriteFailed("claim was already resolved")
            node = self._db.one("SELECT * FROM nodes WHERE id = ?", (int(node_id),))
            if node is None or int(node["kind"]) != FILE:
                raise WriteFailed("target file disappeared")
            if moves.frozen_domain_for_node(self._db, int(node_id)):
                raise _Frozen(node_id)
            if want <= int(claim["nbytes"]):
                return
            if not account.project_accepting(self._db, int(node["proj"])):
                raise QuotaClosed(f"project {node['proj']} shut down")
            self._check_domains(int(node_id), want, int(claim_id))
            self._db.x(
                "UPDATE claims SET nbytes = ? WHERE id = ?", (want, int(claim_id))
            )

    def _commit(self, claim_id, node_id, data: bytes) -> int:
        """Book the confirmed write atomically; failure leaves nothing."""
        for _attempt in range(1_000_000):
            wait_unfrozen(self, node_id)
            try:
                return self._commit_once(claim_id, node_id, data)
            except _Frozen:
                continue
        raise Timeout("frozen subtree did not thaw")

    def _commit_once(self, claim_id, node_id, data: bytes) -> int:
        failure = None
        with self._db.tx("commit_write"):
            claim = self._db.one("SELECT * FROM claims WHERE id = ?", (int(claim_id),))
            if claim is None or claim["state"] != "live":
                failure = WriteFailed("claim was already resolved")
            else:
                node = self._db.one("SELECT * FROM nodes WHERE id = ?", (int(node_id),))
                if node is None or int(node["kind"]) != FILE:
                    failure = WriteFailed("target file disappeared")
                elif int(claim["nbytes"]) != len(data):
                    failure = WriteFailed(
                        f"{len(data)} bytes committed but {claim['nbytes']} were admitted"
                    )
                elif moves.frozen_domain_for_node(self._db, int(node_id)):
                    failure = _Frozen(node_id)
                elif not account.project_accepting(self._db, int(node["proj"])):
                    failure = QuotaClosed(
                        f"project {node['proj']} shut down before the write committed"
                    )
                else:
                    try:
                        self._check_domains(int(node_id), len(data), int(claim_id))
                    except QuotaExceeded as exc:
                        failure = exc
                if isinstance(failure, _Frozen):
                    pass  # claim stays live; the wrapper waits and retries
                elif failure is None:
                    if data:
                        self._append(int(node_id), int(node["proj"]), data)
                        self._db.x(
                            "UPDATE nodes SET size = size + ? WHERE id = ?",
                            (len(data), int(node_id)),
                        )
                    self._db.x(
                        "UPDATE claims SET state = 'committed', resolved = ? WHERE id = ?",
                        (time.time(), int(claim_id)),
                    )
                else:
                    self._db.x(
                        "UPDATE claims SET state = 'failed', resolved = ? WHERE id = ?",
                        (time.time(), int(claim_id)),
                    )
        if failure is not None:
            raise failure
        return len(data)

    def _resolve_claim(self, claim_id, state) -> None:
        with self._db.tx("resolve_claim"):
            self._db.x(
                "UPDATE claims SET state = ?, resolved = ? WHERE id = ? AND state = 'live'",
                (state, time.time(), int(claim_id)),
            )

    def _claim_nbytes(self, claim_id) -> int:
        row = self._db.one("SELECT nbytes FROM claims WHERE id = ?", (int(claim_id),))
        return 0 if row is None else int(row["nbytes"])

    def _append(self, file_id, project_id, data: bytes) -> int:
        sha = hashlib.sha256(data).hexdigest()
        block = self._db.one(
            "SELECT id FROM blocks WHERE sha = ? AND length = ?", (sha, len(data))
        )
        if block is None:
            bid = self._db.nextid("block")
            self._db.x(
                "INSERT INTO blocks(id, data, sha, length, origin) VALUES (?, ?, ?, ?, ?)",
                (bid, data, sha, len(data), int(project_id)),
            )
        else:
            bid = int(block["id"])
        pos = int(
            self._db.one(
                "SELECT COALESCE(MAX(position), -1) + 1 AS p FROM extents WHERE file = ?",
                (int(file_id),),
            )["p"]
        )
        self._db.x(
            "INSERT INTO extents(id, file, position, block) VALUES (?, ?, ?, ?)",
            (self._db.nextid("extent"), int(file_id), pos, bid),
        )
        return bid

    def _new_claim(self, node, nbytes) -> int:
        cid = self._db.nextid("claim")
        self._db.x(
            "INSERT INTO claims(id, node, nbytes, state, owner, created)"
            " VALUES (?, ?, ?, 'live', ?, ?)",
            (cid, int(node["id"]), int(nbytes), self.session, time.time()),
        )
        return cid

    def open(self, path) -> Handle:
        node = self.resolve(path)
        if int(node["kind"]) == DIR:
            raise IsADirectory(str(path))
        with self._db.tx("claim_open"):
            if self._db.one(
                "SELECT 1 FROM claims WHERE node = ? AND state = 'live'", (int(node["id"]),)
            ):
                raise FsError(f"{path} already has a live write handle")
            if not account.project_accepting(self._db, int(node["proj"])):
                raise QuotaClosed(f"project {node['proj']} shut down")
            cid = self._new_claim(node, 0)
        return Handle(
            self, cid, int(node["id"]), int(node["proj"]),
            account.path_of(self._db, int(node["id"])),
        )

    def reserve(self, path, nbytes) -> Claim:
        """Hold ``nbytes`` for a later pointwise write."""
        node = self.resolve(path)
        if int(node["kind"]) == DIR:
            raise IsADirectory(str(path))
        nbytes = int(nbytes)
        if nbytes < 0:
            raise FsError("negative reservation")
        with self._db.tx("reserve"):
            if self._db.one(
                "SELECT 1 FROM claims WHERE node = ? AND state = 'live'", (int(node["id"]),)
            ):
                raise FsError(f"{path} already has a live write handle")
            if not account.project_accepting(self._db, int(node["proj"])):
                raise QuotaClosed(f"project {node['proj']} shut down")
            self._check_domains(int(node["id"]), nbytes, None)
            cid = self._new_claim(node, nbytes)
        return Claim(
            self, cid, int(node["id"]), account.path_of(self._db, int(node["id"]))
        )

    def write(self, path, data, *, project=None) -> int:
        """Open, write, commit.  A failure leaves no bytes and no charge."""
        data = data.encode() if isinstance(data, str) else bytes(data)
        if project is not None:
            path = "/".join([self._project_row(project)["name"], *self.split(path)])
        handle = self.open(path)
        try:
            handle.write(data)
            handle.commit()
        except BaseException:
            handle.abort()
            raise
        return len(data)

    def claim(self, claim_id) -> dict | None:
        row = self._db.one("SELECT * FROM claims WHERE id = ?", (int(claim_id),))
        if row is None:
            return None
        return {
            "id": int(row["id"]),
            "node": int(row["node"]),
            "nbytes": int(row["nbytes"]),
            "state": row["state"],
            "owner": row["owner"],
            "created": float(row["created"]),
            "resolved": float(row["resolved"]) if row["resolved"] else None,
            "held_for": (float(row["resolved"]) if row["resolved"] else time.time())
            - float(row["created"]),
        }

    def claims(self, *, live_only=False, owner=None) -> list:
        sql = "SELECT id FROM claims"
        args: list = []
        clauses = []
        if live_only:
            clauses.append("state = 'live'")
        if owner is not None:
            clauses.append("owner = ?")
            args.append(owner)
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        return [self.claim(int(r["id"])) for r in self._db.all(sql + " ORDER BY id", args)]

    def reap_session(self, session: str) -> int:
        """Release every live claim a dead writer process left behind."""
        with self._db.tx("reap"):
            cur = self._db.x(
                "UPDATE claims SET state = 'cancelled', resolved = ?"
                " WHERE owner = ? AND state = 'live'",
                (time.time(), session),
            )
            return int(cur.rowcount)

    # -- moves ----------------------------------------------------------
    def move(
        self,
        src,
        dst,
        *,
        strategy=moves.INCREMENTAL,
        deadline=None,
        crash_after=None,
        pause_after=None,
    ) -> MoveHandle:
        """Plan a directory move; returns a handle the caller drives.

        ``strategy`` is ``incremental`` (default) or ``freeze``.  With
        ``crash_after``/``pause_after`` the move is driven immediately and
        may be left open for :meth:`recover`.
        """
        if strategy not in (moves.INCREMENTAL, moves.FREEZE):
            raise FsError(f"unknown strategy {strategy!r}")
        src_node = self.resolve(src)
        dst_node = self.resolve(dst)
        deadline_ts = None if deadline is None else time.time() + float(deadline)
        move_id = moves.plan(
            self._db, int(src_node["id"]), int(dst_node["id"]), strategy, deadline_ts
        )
        handle = MoveHandle(self, move_id)
        if strategy == moves.FREEZE:
            moves.freeze_started(self._db, move_id)
        if crash_after is not None or pause_after is not None:
            handle.run(crash_after=crash_after, pause_after=pause_after)
        return handle

    def move_status(self, move_id) -> dict:
        return moves.status(self._db, move_id)

    def resumable(self) -> list:
        return moves.open_moves(self._db)

    def recover(self) -> list:
        """Finish every move a previous process left open."""
        results = []
        for move_id in moves.open_moves(self._db):
            moves.finish(self._db, move_id)
            self._wake()
            results.append(moves.status(self._db, move_id))
        return results

    # -- integrity ------------------------------------------------------
    def verify(self) -> list:
        problems = []
        db = self._db
        nodes = {int(r["id"]): r for r in db.all("SELECT * FROM nodes")}
        for nid, row in nodes.items():
            if row["parent"] is not None:
                parent = nodes.get(int(row["parent"]))
                if parent is None:
                    problems.append(f"node {nid}: missing parent {row['parent']}")
                elif int(parent["kind"]) != DIR:
                    problems.append(f"node {nid}: parent is not a directory")
                elif int(parent["proj"]) != int(row["proj"]):
                    problems.append(f"node {nid}: crosses a project boundary")
            else:
                if not db.one("SELECT 1 FROM projects WHERE root = ?", (nid,)):
                    problems.append(f"rootless node {nid}")
            if int(row["kind"]) == DIR and db.all(
                "SELECT 1 FROM extents WHERE file = ?", (nid,)
            ):
                problems.append(f"directory {nid}: has extents")
            if int(row["kind"]) == FILE:
                size = int(
                    db.one(
                        "SELECT COALESCE(SUM(b.length), 0) AS u FROM extents e"
                        " JOIN blocks b ON b.id = e.block WHERE e.file = ?",
                        (nid,),
                    )["u"]
                )
                if size != int(row["size"]):
                    problems.append(f"file {nid}: size {row['size']} != blocks {size}")
                seq = [
                    int(r["position"])
                    for r in db.all(
                        "SELECT position FROM extents WHERE file = ? ORDER BY position", (nid,)
                    )
                ]
                if seq != list(range(len(seq))):
                    problems.append(f"file {nid}: extents are not contiguous")
        for nid in nodes:
            cur, seen = nid, set()
            while cur is not None:
                if cur in seen:
                    problems.append(f"cycle through node {nid}")
                    break
                seen.add(cur)
                parent = nodes.get(cur)
                cur = None if parent is None else parent["parent"]
                if cur is not None and cur not in nodes:
                    problems.append(f"node {nid}: dangling ancestor {cur}")
                    break
        for p in db.all("SELECT * FROM projects"):
            pid = int(p["id"])
            charged = account.project_charge(db, pid)
            pending = account.pending_project(db, pid)
            if charged + pending > int(p["capacity"]):
                problems.append(
                    f"project {pid}: charged+pending {charged + pending} > capacity {p['capacity']}"
                )
            roots = db.all("SELECT id FROM nodes WHERE proj = ? AND parent IS NULL", (pid,))
            if len(roots) != 1 or int(roots[0]["id"]) != int(p["root"]):
                problems.append(f"project {pid}: root mismatch")
            if db.all("SELECT 1 FROM nodes WHERE proj = ? AND parent IS NULL AND kind = 2", (pid,)):
                problems.append(f"project {pid}: file used as a root")
        for q in db.all("SELECT * FROM quotas"):
            if not db.one("SELECT 1 FROM nodes WHERE id = ? AND kind = 1", (int(q["node"]),)):
                problems.append(f"quota row points at non-directory {q['node']}")
        for mv in db.all("SELECT * FROM moves WHERE phase = 'open'"):
            for m in db.all(
                "SELECT node FROM move_items WHERE move = ? AND node NOT IN (SELECT id FROM nodes)",
                (int(mv["id"]),),
            ):
                problems.append(f"open move {mv['id']}: vanished node {m['node']}")
        return problems


def wait_unfrozen(fs: FileSystem, node_id, timeout=None) -> None:
    """Block outside any transaction while a freeze move covers the node."""
    started = time.monotonic()
    while moves.frozen_for_node(fs._db, int(node_id)):
        remaining = None if timeout is None else timeout - (time.monotonic() - started)
        if remaining is not None and remaining <= 0:
            raise Timeout("waited too long for a frozen subtree")
        with fs._cond:
            fs._cond.wait(0.002 if remaining is None else min(0.02, remaining))
