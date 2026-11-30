"""Usage accounting, derived from the live tree on every read.

Rules
-----
* ``charge(directory)`` is the total length of the distinct blocks reachable
  from any file below it.  A block reached by several files of one project is
  charged once there; two projects that both reach it each pay once, because
  each project is its own quota domain.
* ``charge(file)`` applies the same distinct-block rule to one file.
* A *claim* (pointwise write reservation) is charged against every domain on
  its file's **live** ancestor chain: the project limit and any per-directory
  limits.  Both are recomputed from the tree at admission and at commit, so a
  claim follows its file through a move with no bookkeeping at all.

Nothing is cached: a quoted cost is always what a reader walking the tree
right now would see.
"""

from __future__ import annotations

from .store import Db

DIR = 1
FILE = 2


def subtree(db: Db, node_id: int) -> list[int]:
    rows = db.all(
        """
        WITH RECURSIVE sub(id) AS (
            SELECT id FROM nodes WHERE id = ?
            UNION ALL
            SELECT n.id FROM nodes n JOIN sub ON n.parent = sub.id
        )
        SELECT id FROM sub
        """,
        (int(node_id),),
    )
    return [int(r["id"]) for r in rows]


def path_of(db: Db, node_id: int) -> str:
    names = []
    cur = int(node_id)
    guard = 0
    while cur is not None and guard < 100_000:
        guard += 1
        row = db.one("SELECT name, parent FROM nodes WHERE id = ?", (cur,))
        if row is None:
            break
        names.append(row["name"])
        cur = row["parent"]
    return "/" + "/".join(reversed(names))


def parent_of(db: Db, node_id: int):
    row = db.one("SELECT parent FROM nodes WHERE id = ?", (int(node_id),))
    return None if row is None else row["parent"]


def ancestors(db: Db, node_id: int, *, include_self: bool = False) -> list[int]:
    """Directory ids from the node's parent up to its project root."""
    out = []
    cur = int(node_id) if include_self else parent_of(db, node_id)
    guard = 0
    while cur is not None and guard < 100_000:
        guard += 1
        out.append(int(cur))
        cur = parent_of(db, cur)
    return out


def _block_lengths(db: Db, block_ids) -> int:
    ids = sorted({int(b) for b in block_ids})
    if not ids:
        return 0
    marks = ",".join("?" * len(ids))
    return int(
        db.one(
            f"SELECT COALESCE(SUM(length), 0) AS u FROM blocks WHERE id IN ({marks})",
            ids,
        )["u"]
    )


def files_charge(db: Db, file_ids) -> int:
    ids = [int(f) for f in file_ids]
    if not ids:
        return 0
    marks = ",".join("?" * len(ids))
    rows = db.all(f"SELECT e.block FROM extents e WHERE e.file IN ({marks})", ids)
    return _block_lengths(db, [r["block"] for r in rows])


def file_charge(db: Db, file_id: int) -> int:
    return files_charge(db, [file_id])


def dir_charge(db: Db, node_id: int) -> int:
    return files_charge(db, subtree(db, node_id))


def project_charge(db: Db, project_id: int) -> int:
    row = db.one("SELECT root FROM projects WHERE id = ?", (int(project_id),))
    if row is None or row["root"] is None:
        return 0
    return dir_charge(db, int(row["root"]))


def node_charge(db: Db, node_id: int) -> int:
    row = db.one("SELECT kind FROM nodes WHERE id = ?", (int(node_id),))
    if row is None:
        return 0
    return file_charge(db, node_id) if int(row["kind"]) == FILE else dir_charge(db, node_id)


def pending_project(db: Db, project_id: int, exclude: int | None = None) -> int:
    sql = (
        "SELECT COALESCE(SUM(c.nbytes), 0) AS u FROM claims c"
        " JOIN nodes n ON n.id = c.node WHERE n.proj = ? AND c.state = 'live'"
    )
    args: list = [int(project_id)]
    if exclude is not None:
        sql += " AND c.id != ?"
        args.append(int(exclude))
    return int(db.one(sql, args)["u"])


def pending_dir(db: Db, dir_id: int, exclude: int | None = None) -> int:
    ids = subtree(db, dir_id)
    if not ids:
        return 0
    marks = ",".join("?" * len(ids))
    sql = (
        f"SELECT COALESCE(SUM(nbytes), 0) AS u FROM claims"
        f" WHERE node IN ({marks}) AND state = 'live'"
    )
    args: list = list(ids)
    if exclude is not None:
        sql += " AND id != ?"
        args.append(int(exclude))
    return int(db.one(sql, args)["u"])


class Domain:
    __slots__ = ("kind", "ref", "label", "limit", "used", "pend")

    def __init__(self, kind, ref, label, limit, used, pend):
        self.kind, self.ref, self.label = kind, ref, label
        self.limit, self.used, self.pend = int(limit), int(used), int(pend)

    @property
    def would(self) -> int:
        return self.used + self.pend

    def __repr__(self):  # pragma: no cover
        return f"Domain({self.label}, used={self.used}, pend={self.pend}, limit={self.limit})"


def quota_domains(
    db: Db, node_id: int, exclude_claim: int | None = None, *, include_self: bool = False
) -> list[Domain]:
    """Every quota the node's charge is subject to, read live from the tree.

    For a file, callers pass the file (its own quota row is meaningless and
    never set); for a to-be-created child, pass the parent directory with
    ``include_self=True`` so the parent's own limit is enforced too.
    """
    node = db.one("SELECT * FROM nodes WHERE id = ?", (int(node_id),))
    if node is None:
        return []
    pid = int(node["proj"])
    prow = db.one("SELECT name, capacity FROM projects WHERE id = ?", (pid,))
    out = []
    if prow is not None:
        out.append(
            Domain(
                "project",
                pid,
                f"project {pid} ({prow['name']})",
                int(prow["capacity"]),
                project_charge(db, pid),
                pending_project(db, pid, exclude_claim),
            )
        )
    for anc in ancestors(db, node_id, include_self=include_self):
        q = db.one("SELECT capacity FROM quotas WHERE node = ?", (anc,))
        if q is None:
            continue
        out.append(
            Domain(
                "directory",
                anc,
                f"directory {path_of(db, anc)}",
                int(q["capacity"]),
                dir_charge(db, anc),
                pending_dir(db, anc, exclude_claim),
            )
        )
    return out


def project_accepting(db: Db, project_id: int) -> bool:
    row = db.one("SELECT accepting FROM projects WHERE id = ?", (int(project_id),))
    return row is not None and bool(row["accepting"])


def node_project(db: Db, node_id: int):
    row = db.one("SELECT proj FROM nodes WHERE id = ?", (int(node_id),))
    return None if row is None else int(row["proj"])
