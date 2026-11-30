"""Subprocess driver for a move whose caller may be killed mid-flight."""

from __future__ import annotations

import json
import os
import sys
import time

from .store import Db, connect

OPEN = "open"
COMMITTED = "committed"
CANCELLED = "cancelled"


class Journal:
    """Append-only JSONL of committed move events; fsynced per line."""

    def __init__(self, path: str) -> None:
        self.path = path

    def emit(self, record: dict) -> None:
        line = (json.dumps(record, sort_keys=True) + "\n").encode()
        fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
        try:
            os.write(fd, line)
            os.fsync(fd)
        finally:
            os.close(fd)

    def records(self) -> list:
        if not os.path.exists(self.path):
            return []
        out = []
        with open(self.path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    out.append(json.loads(line))
                except json.JSONDecodeError:
                    break  # a torn tail from a writer killed mid-fsync
        return out


def drive(db_path: str, move_id: int, journal_path: str | None = None,
          stop_after: int | None = None) -> None:
    """Run a planned move to completion inside this process.

    Called through ``python -m hqfs.driver`` by the harness.  Each item is a
    committed transaction, so killing this process leaves a consistent,
    resumable journal state.
    """
    from . import moves

    conn = connect(db_path)
    db = Db(conn, path=db_path)
    journal = Journal(journal_path) if journal_path else None
    try:
        move = db.one("SELECT * FROM moves WHERE id = ?", (int(move_id),))
        if move is None:
            raise SystemExit(f"no move {move_id}")
        applied = 0
        while True:
            phase_before = move["phase"]
            event = moves.step(db, int(move_id))
            move = db.one("SELECT * FROM moves WHERE id = ?", (int(move_id),))
            if journal is not None and event in ("item", COMMITTED, CANCELLED):
                progress = moves.status(db, int(move_id))
                journal.emit(
                    {
                        "event": event,
                        "move": int(move_id),
                        "done": progress["done"],
                        "total": progress["total"],
                        "at": time.time(),
                    }
                )
            if event in (COMMITTED, CANCELLED):
                return
            if phase_before == event:
                continue
            applied += 1
            if stop_after is not None and applied >= stop_after:
                return
    finally:
        conn.close()


def main(argv: list[str]) -> int:
    if len(argv) < 3:
        print("usage: python -m hqfs.driver DB MOVE [JOURNAL] [STOP_AFTER]", file=sys.stderr)
        return 2
    journal = argv[3] if len(argv) > 3 else None
    stop_after = int(argv[4]) if len(argv) > 4 else None
    drive(argv[1], int(argv[2]), journal, stop_after)
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main(sys.argv))
