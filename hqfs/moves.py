"""Journaled directory moves, item by item, with two strategies.

Incremental
    Every node under the source directory is one journalled item.  Files are
    re-parented into freshly created *shadow* directories in the destination
    and flipped to the destination project, one file per transaction.  The
    source keeps working throughout: files not yet transferred still accept
    writes charged to the source; files already transferred accept writes
    charged to the destination.  Because usage is derived from the live tree,
    each transfer re-attributes exactly the moved blocks -- no delta to get
    wrong.

Freeze
    The same journal, but the move is marked frozen for its whole duration.
    Writers targeting the moving subtree wait outside their transaction until
    the move commits or cancels.  This is the "freeze writes before moving"
    baseline: stronger isolation, but internal writes stall for the length of
    the move.

Crash safety
    Planning, each item, the final merge, and cancellation are each one
    transaction.  A process exit between steps therefore leaves a consistent
    partially moved tree; :func:`finish` replays the remaining items from the
    journal.  Nothing is copied, so cancellation just re-parents files back
    and drops the shadow directories.
"""

from __future__ import annotations

import time

from . import account
from .store import Db

DIR = 1
FILE = 2

OPEN = "open"
COMMITTED = "committed"
CANCELLED = "cancelled"

INCREMENTAL = "incremental"
FREEZE = "freeze"


class _Cancel(Exception):
    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(reason)


def plan(db: Db, src_id: int, dst_id: int, strategy: str, deadline_ts) -> int:
    """Validate and journal a move.  One transaction; no tree changes yet."""
    with db.tx("move"):
        src = db.one("SELECT * FROM nodes WHERE id = ?", (int(src_id),))
        dst = db.one("SELECT * FROM nodes WHERE id = ?", (int(dst_id),))
        if src is None or dst is None:
            from .errors import NotFound

            raise NotFound("move endpoint")
        if src["parent"] is None:
            from .errors import InvalidMove

            raise InvalidMove("cannot move a project root")
        if not account.project_accepting(db, int(dst["proj"])):
            from .errors import DestinationClosed

            raise DestinationClosed(f"project {dst['proj']} is not accepting moves")
        from .errors import AlreadyExists, MoveInProgress

        if db.one(
            "SELECT 1 FROM nodes WHERE parent = ? AND name = ?",
            (int(dst["id"]), src["name"]),
        ):
            raise AlreadyExists(f"{account.path_of(db, int(dst['id']))}/{src['name']}")

        subtree_ids = set(account.subtree(db, int(src_id)))
        if int(dst_id) in subtree_ids:
            from .errors import InvalidMove

            raise InvalidMove("cannot move a directory inside itself")

        for open_move in db.all(
            "SELECT * FROM moves WHERE phase = 'open'"
        ):
            for row in db.all(
                "SELECT node FROM move_items WHERE move = ?", (int(open_move["id"]),)
            ):
                node = int(row["node"])
                if node in subtree_ids or node == int(src_id):
                    raise MoveInProgress("source overlaps an open move")
                if node == int(dst_id):
                    raise MoveInProgress("destination is inside an open move")

        rows = db.all(
            """
            WITH RECURSIVE sub(id, parent, depth) AS (
                SELECT id, parent, 0 FROM nodes WHERE id = ?
                UNION ALL
                SELECT n.id, n.parent, sub.depth + 1
                FROM nodes n JOIN sub ON n.parent = sub.id
            )
            SELECT n.id, n.parent, sub.depth, n.name, n.kind
            FROM sub JOIN nodes n ON n.id = sub.id
            """,
            (int(src_id),),
        )
        dir_nodes = sorted(
            (int(r["id"]) for r in rows if int(r["kind"]) == DIR),
            key=lambda n: (int(next(r["depth"] for r in rows if int(r["id"]) == n)), n),
        )
        shadow = {}
        if dir_nodes:
            first = db.nextids("node", len(dir_nodes))
            for offset, node in enumerate(dir_nodes):
                shadow[node] = first + offset

        move_id = db.nextid("move")
        freeze = 1 if strategy == FREEZE else 0
        subtree_bytes = sum(
            int(r["bytes"]) for r in (
                {"bytes": account.file_charge(db, int(row["id"]))
                 if int(row["kind"]) == FILE else 0}
                for row in rows
            )
        )
        _check_destination_room(db, int(dst["proj"]), int(dst_id), subtree_bytes)
        db.x(
            "INSERT INTO moves(id, src, dst, src_proj, dst_proj, strategy, phase,"
            " freeze, deadline, total, created) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                move_id,
                int(src_id),
                int(dst_id),
                int(src["proj"]),
                int(dst["proj"]),
                strategy,
                OPEN,
                freeze,
                deadline_ts,
                len(rows),
                time.time(),
            ),
        )
        for row in rows:
            node = int(row["id"])
            depth = int(row["depth"])
            new_parent = int(dst_id) if depth == 0 else shadow[int(row["parent"])]
            bytes_ = (
                account.file_charge(db, node) if int(row["kind"]) == FILE else 0
            )
            db.x(
                "INSERT INTO move_items(move, node, shadow, old_parent, old_proj,"
                " new_parent, new_proj, name, kind, depth, bytes, done)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)",
                (
                    move_id,
                    node,
                    node if int(row["kind"]) == FILE else shadow[node],
                    row["parent"],
                    int(src["proj"]),
                    new_parent,
                    int(dst["proj"]),
                    row["name"],
                    int(row["kind"]),
                    depth,
                    bytes_,
                ),
            )
    return move_id


def _check_destination_room(db: Db, dst_proj: int, dst_id: int, subtree_bytes: int) -> None:
    """Refuse a move that cannot fit under the destination's quot.

    Runs at planning so an obviously-too-big move fails before any item
    moves.  The per-step check below catches growth that happens while the
    move is in flight (writes to not-yet-transferred files).
    """
    from .errors import QuotaExceeded

    row = db.one("SELECT capacity FROM projects WHERE id = ?", (int(dst_proj),))
    used = account.project_charge(db, int(dst_proj))
    pend = account.pending_project(db, int(dst_proj))
    if used + pend + subtree_bytes > int(row["capacity"]):
        raise QuotaExceeded(
            f"project {dst_proj} (move destination)",
            used + pend + subtree_bytes,
            int(row["capacity"]),
        )
    for anc in account.ancestors(db, int(dst_id), include_self=True):
        q = db.one("SELECT capacity FROM quotas WHERE node = ?", (int(anc),))
        if q is None:
            continue
        d_used = account.dir_charge(db, int(anc))
        d_pend = account.pending_dir(db, int(anc))
        if d_used + d_pend + subtree_bytes > int(q["capacity"]):
            raise QuotaExceeded(
                f"directory {account.path_of(db, int(anc))} (move destination)",
                d_used + d_pend + subtree_bytes,
                int(q["capacity"]),
            )


def step(db: Db, move_id: int) -> str:
    """Apply one item (or finalise/cancel).  Returns a short event name."""
    with db.tx("move_step"):
        move = db.one("SELECT * FROM moves WHERE id = ?", (int(move_id),))
        if move is None:
            from .errors import NotFound

            raise NotFound(f"move {move_id}")
        if move["phase"] != OPEN:
            return move["phase"]
        if move["deadline"] is not None and time.time() >= float(move["deadline"]):
            _cancel_locked(db, move, "deadline")
            return CANCELLED
        if not account.project_accepting(db, int(move["dst_proj"])):
            _cancel_locked(db, move, "destination shut down")
            return CANCELLED
        item = db.one(
            "SELECT * FROM move_items WHERE move = ? AND done = 0"
            " ORDER BY depth, node LIMIT 1",
            (int(move_id),),
        )
        if item is None:
            _commit_locked(db, move)
            return COMMITTED
        if int(item["kind"]) == FILE:
            problem = _destination_overflow(db, move, item)
            if problem is not None:
                _cancel_locked(db, move, problem)
                return CANCELLED
        _apply_locked(db, item)
        return "item"


def _destination_overflow(db: Db, move, item) -> str | None:
    """Would moving this item push the destination over a quota?

    The item still lives in the source project when this runs, so the
    destination's current charge does not include it; add it on top.  Files
    transferred earlier *are* counted, which is what makes two concurrent
    moves into the same tight project serialise correctly.
    """
    proj = int(move["dst_proj"])
    used = account.project_charge(db, proj)
    pend = account.pending_project(db, proj)
    extra = account.file_charge(db, int(item["node"]))
    row = db.one("SELECT capacity FROM projects WHERE id = ?", (proj,))
    if used + pend + extra > int(row["capacity"]):
        return f"destination quota: {used + pend + extra} > {row['capacity']}"
    for anc in account.ancestors(db, int(item["new_parent"]), include_self=True):
        q = db.one("SELECT capacity FROM quotas WHERE node = ?", (int(anc),))
        if q is None:
            continue
        d_used = account.dir_charge(db, int(anc))
        d_pend = account.pending_dir(db, int(anc))
        if d_used + d_pend + extra > int(q["capacity"]):
            return f"destination quota at {account.path_of(db, int(anc))}"
    return None


def _level_of(db: Db, node_id: int) -> int:
    row = db.one("SELECT level FROM nodes WHERE id = ?", (int(node_id),))
    return 0 if row is None else int(row["level"])


def _apply_locked(db: Db, item) -> None:
    if int(item["kind"]) == DIR:
        parent_level = _level_of(db, int(item["new_parent"]))
        db.x(
            "INSERT INTO nodes(id, proj, parent, name, kind, level, created)"
            " VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                int(item["shadow"]),
                int(item["new_proj"]),
                int(item["new_parent"]),
                item["name"],
                DIR,
                parent_level + 1,
                time.time_ns(),
            ),
        )
        # A per-directory quota follows its directory into the new project.
        db.x(
            "UPDATE quotas SET node = ? WHERE node = ?",
            (int(item["shadow"]), int(item["node"])),
        )
    else:
        parent_level = _level_of(db, int(item["new_parent"]))
        db.x(
            "UPDATE nodes SET parent = ?, proj = ?, level = ? WHERE id = ?",
            (
                int(item["new_parent"]),
                int(item["new_proj"]),
                parent_level + 1,
                int(item["node"]),
            ),
        )
    db.x(
        "UPDATE move_items SET done = 1 WHERE move = ? AND node = ?",
        (int(item["move"]), int(item["node"])),
    )


def _commit_locked(db: Db, move) -> None:
    old_dirs = db.all(
        "SELECT node FROM move_items WHERE move = ? AND kind = ? ORDER BY depth DESC, node DESC",
        (int(move["id"]), DIR),
    )
    for row in old_dirs:
        db.x("DELETE FROM nodes WHERE id = ?", (int(row["node"]),))
    db.x(
        "UPDATE moves SET phase = ?, freeze = 0, finished = ?, thawed_at = ? WHERE id = ?",
        (COMMITTED, time.time(), time.time(), int(move["id"])),
    )
    db.x(
        "UPDATE projects SET seq = seq + 1 WHERE id = ?",
        (int(move["dst_proj"]),),
    )


def _cancel_locked(db: Db, move, reason: str) -> None:
    items = db.all(
        "SELECT * FROM move_items WHERE move = ? AND done = 1 ORDER BY depth DESC, node DESC",
        (int(move["id"]),),
    )
    for item in items:
        if int(item["kind"]) == FILE:
            level = _level_of(db, int(item["old_parent"])) + 1
            db.x(
                "UPDATE nodes SET parent = ?, proj = ?, level = ? WHERE id = ?",
                (
                    int(item["old_parent"]),
                    int(item["old_proj"]),
                    level,
                    int(item["node"]),
                ),
            )
        else:
            db.x(
                "UPDATE quotas SET node = ? WHERE node = ?",
                (int(item["node"]), int(item["shadow"])),
            )
            db.x("DELETE FROM nodes WHERE id = ?", (int(item["shadow"]),))
    db.x(
        "UPDATE moves SET phase = ?, freeze = 0, reason = ?, finished = ?, thawed_at = ?"
        " WHERE id = ?",
        (CANCELLED, reason, time.time(), time.time(), int(move["id"])),
    )


def cancel(db: Db, move_id: int, reason: str = "cancelled") -> None:
    with db.tx("move_finalise"):
        move = db.one("SELECT * FROM moves WHERE id = ?", (int(move_id),))
        if move is None:
            from .errors import NotFound

            raise NotFound(f"move {move_id}")
        if move["phase"] == OPEN:
            _cancel_locked(db, move, reason)


def finish(db: Db, move_id: int, *, crash_after: int | None = None, pause_after: int | None = None):
    """Drive the move to a terminal phase.

    ``crash_after`` raises :class:`CrashInjected` after that many committed
    items -- the caller should then discard the connection: everything
    committed stays, the current item rolls back.  ``pause_after`` stops
    cleanly with the move left open, modelling a driver that went away.
    """
    from .errors import CrashInjected

    applied = 0
    while True:
        event = step(db, move_id)
        if event in (COMMITTED, CANCELLED):
            return event
        applied += 1
        if pause_after is not None and applied >= pause_after:
            return OPEN
        if crash_after is not None and applied >= crash_after:
            raise CrashInjected(f"process exit after {applied} items")


def status(db: Db, move_id: int) -> dict:
    move = db.one("SELECT * FROM moves WHERE id = ?", (int(move_id),))
    if move is None:
        from .errors import NotFound

        raise NotFound(f"move {move_id}")
    done, moved_bytes = 0, 0
    for row in db.all(
        "SELECT done, bytes FROM move_items WHERE move = ?", (int(move_id),)
    ):
        if int(row["done"]):
            done += 1
            moved_bytes += int(row["bytes"])
    now = time.time()
    frozen_for = None
    if move["frozen_at"] is not None:
        frozen_for = (float(move["thawed_at"]) if move["thawed_at"] else now) - float(
            move["frozen_at"]
        )
    return {
        "id": int(move["id"]),
        "phase": move["phase"],
        "strategy": move["strategy"],
        "src": int(move["src"]),
        "dst": int(move["dst"]),
        "src_project": int(move["src_proj"]),
        "dst_project": int(move["dst_proj"]),
        "done": done,
        "total": int(move["total"]),
        "pending": int(move["total"]) - done,
        "moved_bytes": moved_bytes,
        "frozen": bool(move["freeze"]),
        "frozen_for": frozen_for,
        "reason": move["reason"],
        "created": float(move["created"]),
        "finished": float(move["finished"]) if move["finished"] else None,
        "elapsed": (float(move["finished"]) if move["finished"] else now)
        - float(move["created"]),
    }


def open_moves(db: Db) -> list[int]:
    return [int(r["id"]) for r in db.all("SELECT id FROM moves WHERE phase = 'open' ORDER BY id")]


def frozen_for_node(db: Db, node_id: int) -> list[int]:
    """Open frozen moves whose journal covers the node."""
    rows = db.all(
        "SELECT DISTINCT m.id FROM moves m JOIN move_items mi ON mi.move = m.id"
        " WHERE m.phase = 'open' AND m.freeze = 1 AND mi.node = ?",
        (int(node_id),),
    )
    return [int(r["id"]) for r in rows]


def node_in_open_move(db: Db, node_id: int) -> bool:
    row = db.one(
        "SELECT 1 FROM moves m JOIN move_items mi ON mi.move = m.id"
        " WHERE m.phase = 'open' AND mi.node = ? LIMIT 1",
        (int(node_id),),
    )
    return row is not None


def covered_by_open_move(db: Db, node_id: int) -> bool:
    """Is the node itself, or any ancestor of it, in an open move's subtree?

    Structural changes under a moving directory are refused.  The journal is
    a snapshot of the subtree taken at planning time; a create or delete
    afterwards would either be dropped at commit (a silent data loss) or
    leave the journal describing nodes that no longer exist.  Writes to
    existing files remain allowed -- only the tree shape is pinned.
    """
    if node_in_open_move(db, int(node_id)):
        return True
    for anc in account.ancestors(db, int(node_id)):
        if node_in_open_move(db, anc):
            return True
    return False


def frozen_domain_for_node(db: Db, node_id: int) -> bool:
    """Is the node inside the subtree of any open freeze move?"""
    if frozen_for_node(db, int(node_id)):
        return True
    for anc in account.ancestors(db, int(node_id)):
        if frozen_for_node(db, anc):
            return True
    return False


def freeze_started(db: Db, move_id: int) -> None:
    with db.tx("move_freeze"):
        db.x(
            "UPDATE moves SET frozen_at = ? WHERE id = ? AND frozen_at IS NULL",
            (time.time(), int(move_id)),
        )
