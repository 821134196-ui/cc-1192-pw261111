"""Compare "freeze writes before moving" with "per-item incremental accounting".

Both strategies run the same deterministic workload (same bytes, same write
targets, the same process exit at the same item) and the report shows:

* what a reader sees when it walks the directory tree -- each strategy's
  tree reader takes an *atomic* snapshot, so a file mid-transfer either
  appears under its old path or its new one, never half-way;
* each project's actual charged usage before, during, and after the move;
* how long confirmed writes were held, and how long the source subtree was
  frozen;
* whether a process exit plus recovery lands on the same tree either way.

Run ``python -m hqfs.compare`` for the printed report.
"""

from __future__ import annotations

import json
import os
import threading
import time

from . import moves
from .fs import FileSystem

_DEFAULT_CONFIG = {
    "files": 24,          # per sub-directory, so 2 * files total
    "size": 4096,
    "writers": 3,
    "write_bytes": 64,
    "crash_after": 9,       # items committed before the mover's exit
    "settle_seconds": 6.0,  # writers keep retrying at most this long
    "seed": 1234,
}


def _blob(tag: str, size: int) -> bytes:
    return (tag.encode() * (size // max(1, len(tag)) + 1))[:size]


def _seed(fs: FileSystem, cfg: dict):
    alpha = fs.create_project("alpha", 100_000_000)
    beta = fs.create_project("beta", 100_000_000)
    alpha.mkdir("big")
    alpha.mkdir("big/sub")
    for i in range(cfg["files"]):
        alpha.create_file(f"big/f{i:02d}", _blob(f"F{i}", cfg["size"]))
        alpha.create_file(f"big/sub/s{i:02d}", _blob(f"S{i}", cfg["size"]))
    return alpha, beta


def _tree_view(fs: FileSystem) -> dict:
    return {
        path: (info["hash"], info["project"], info["size"])
        for path, info in sorted(fs.tree_atomic().items())
    }


def _usage_view(fs: FileSystem) -> dict:
    return {
        p["name"]: {
            "charged": p["charged"],
            "pending": p["pending"],
            "free": p["free"],
        }
        for p in fs.projects()
    }


def _write_targets(cfg: dict) -> list:
    """The same ordered set of (file-index, payload) for every strategy."""
    every = [i for i in range(cfg["files"]) if i % 2 == 0]
    return [(i, _blob(f"W{i}", cfg["write_bytes"])) for i in every]


def _writer_loop(fs, cfg, targets, stop, stats, settle):
    """Write each assigned target exactly once, wherever it resolves.

    A target may be blocked by a freeze (``write`` waits outside its
    transaction) or briefly unresolvable while its directory is mid-move;
    both are retried until ``settle`` expires, so a strategy difference in
    *when* a write lands does not become a difference in *whether* it lands.
    """
    held = []
    ok = 0
    missed = []
    for i, data in targets:
        if stop.is_set():
            break
        written = False
        while not written and time.monotonic() < settle:
            target = None
            for cand in (f"/alpha/big/f{i:02d}", f"/beta/big/f{i:02d}"):
                try:
                    if fs.exists(cand):
                        target = cand
                        break
                except Exception:  # noqa: BLE001
                    pass
            if target is None:
                time.sleep(0.001)
                continue
            start = time.monotonic()
            try:
                fs.write(target, data)
                held.append(time.monotonic() - start)
                ok += 1
                written = True
            except Exception as exc:  # noqa: BLE001
                if type(exc).__name__ == "Timeout":
                    held.append(time.monotonic() - start)
                time.sleep(0.001)
        if not written:
            missed.append(i)
        stats["writes_ok"] = ok
        stats["holds"] = held
        stats["missed"] = missed


class _TreeReader:
    """Atomically snapshots the tree in a loop, recording each view."""

    def __init__(self, fs):
        self.fs = fs
        self.views = []
        self.failures = 0
        self.bad_views = 0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def start(self):
        self._thread.start()
        return self

    def stop(self):
        self._stop.set()
        self._thread.join(timeout=10)
        return self

    def _run(self):
        while not self._stop.is_set():
            try:
                view = _tree_view(self.fs)
                names = [os.path.basename(p) for p in view]
                if len(names) != len(set(names)):
                    self.bad_views += 1
                self.views.append(view)
            except Exception:  # noqa: BLE001
                self.failures += 1
            time.sleep(0.001)


def _fresh(path: str) -> None:
    for suffix in ("", "-wal", "-shm"):
        if os.path.exists(path + suffix):
            os.unlink(path + suffix)


def _run_strategy(db_path: str, strategy: str, cfg: dict) -> dict:
    _fresh(db_path)
    fs = FileSystem(db_path)
    targets = _write_targets(cfg)
    try:
        _seed(fs, cfg)
        before_tree = _tree_view(fs)
        before_usage = _usage_view(fs)

        stop = threading.Event()
        settle = time.monotonic() + cfg["settle_seconds"]
        stats: dict = {}
        threads = [
            threading.Thread(
                target=_writer_loop, args=(fs, cfg, targets, stop, stats, settle)
            )
            for _ in range(cfg["writers"])
        ]
        for t in threads:
            t.start()
        reader = _TreeReader(fs).start()

        handle = fs.move("/alpha/big", "/beta", strategy=strategy)
        during_tree = _tree_view(fs)
        during_usage = _usage_view(fs)
        for _ in range(cfg["crash_after"]):
            if handle.status["phase"] != "open":
                break
            handle.step()
            during_tree = _tree_view(fs)
            during_usage = _usage_view(fs)
        exit_time = time.monotonic()
        # Simulated process exit of the mover.  The writers are separate
        # client processes and stay alive; recovery finishes the move.
        fs.crash()
        fs.recover()
        thaw = time.monotonic() - exit_time
        # Let writers drain up to the settle deadline (a frozen strategy
        # unblocks only after the move thaws, so this bounds its hold).
        for t in threads:
            t.join(timeout=max(0.0, settle - time.monotonic()) + 5)
        stop.set()
        for t in threads:
            t.join(timeout=5)
        reader.stop()

        after_tree = _tree_view(fs)
        after_usage = _usage_view(fs)
        status = fs.move_status(handle.id)
        holds = sorted(stats.get("holds", []))
        return {
            "strategy": strategy,
            "before": {"tree": before_tree, "usage": before_usage},
            "during": {"tree": during_tree, "usage": during_usage},
            "after": {"tree": after_tree, "usage": after_usage},
            "final_phase": status["phase"],
            "writes_ok": stats.get("writes_ok", 0),
            "writes_expected": len(targets),
            "writes_missed": sorted(stats.get("missed", [])),
            "hold_count": len(holds),
            "hold_total": sum(holds),
            "hold_max": holds[-1] if holds else 0.0,
            "hold_mean": (sum(holds) / len(holds)) if holds else 0.0,
            "frozen_seconds": status["frozen_for"] or 0.0,
            "thaw_after_exit": thaw,
            "reader_views": len(reader.views),
            "reader_failures": reader.failures,
            "reader_bad_views": reader.bad_views,
            "verify": fs.verify(),
        }
    finally:
        fs.close()


def compare(workdir: str, cfg: dict | None = None) -> dict:
    cfg = {**_DEFAULT_CONFIG, **(cfg or {})}
    os.makedirs(workdir, exist_ok=True)
    runs = {}
    for strategy in (moves.FREEZE, moves.INCREMENTAL):
        db = os.path.join(workdir, f"{strategy}.db")
        runs[strategy] = _run_strategy(db, strategy, cfg)
    return {"config": cfg, "runs": runs, "diff": _diff(runs)}


def _diff(runs):
    freeze = runs[moves.FREEZE]
    inc = runs[moves.INCREMENTAL]
    return {
        "same_initial_tree": freeze["before"]["tree"] == inc["before"]["tree"],
        "same_final_tree": freeze["after"]["tree"] == inc["after"]["tree"],
        "final_tree_missing": sorted(
            set(inc["after"]["tree"]) ^ set(freeze["after"]["tree"])
        ),
        "freeze_frozen_seconds": freeze["frozen_seconds"],
        "incremental_frozen_seconds": inc["frozen_seconds"],
        "freeze_max_hold": freeze["hold_max"],
        "incremental_max_hold": inc["hold_max"],
        "freeze_total_hold": freeze["hold_total"],
        "incremental_total_hold": inc["hold_total"],
        "freeze_alpha_after": freeze["after"]["usage"]["alpha"]["charged"],
        "incremental_alpha_after": inc["after"]["usage"]["alpha"]["charged"],
        "freeze_beta_after": freeze["after"]["usage"]["beta"]["charged"],
        "incremental_beta_after": inc["after"]["usage"]["beta"]["charged"],
        "freeze_reader_bad_views": freeze["reader_bad_views"],
        "incremental_reader_bad_views": inc["reader_bad_views"],
    }


def _report(result: dict) -> str:
    cfg = result["config"]
    lines = [
        "hierarchical-quota move comparison",
        f"  files: {cfg['files']*2} x {cfg['size']}B  writers: {cfg['writers']}"
        f"  crash after: {cfg['crash_after']} items  seed: {cfg['seed']}",
        "",
    ]
    for name in (moves.FREEZE, moves.INCREMENTAL):
        run = result["runs"][name]
        during = run["during"]["usage"]
        lines.append(f"[{name}]")
        lines.append(
            f"  writes              : {run['writes_ok']}/{run['writes_expected']}"
            f" missed={run['writes_missed']}"
            f"  hold total={run['hold_total']*1000:.1f}ms"
            f" max={run['hold_max']*1000:.1f}ms mean={run['hold_mean']*1000:.1f}ms"
        )
        lines.append(f"  frozen time         : {run['frozen_seconds']*1000:.1f}ms")
        lines.append(
            "  during move         : alpha charged="
            f"{during['alpha']['charged']} pending={during['alpha']['pending']}"
            f"  beta charged={during['beta']['charged']}"
            f" pending={during['beta']['pending']}"
        )
        lines.append(
            "  after move          : alpha charged="
            f"{run['after']['usage']['alpha']['charged']}"
            f"  beta charged={run['after']['usage']['beta']['charged']}"
        )
        lines.append(
            f"  tree reads          : views={run['reader_views']}"
            f" duplicate_views={run['reader_bad_views']}"
            f" failures={run['reader_failures']}"
        )
        lines.append(f"  recovered to        : {run['final_phase']}  thaw={run['thaw_after_exit']*1000:.1f}ms")
        lines.append(f"  tree files after    : {len(run['after']['tree'])}")
        lines.append(
            "  verify              : "
            + ("clean" if not run["verify"] else str(run["verify"]))
        )
        lines.append("")
    d = result["diff"]
    lines.append("[diff]")
    lines.append(f"  same initial tree   : {d['same_initial_tree']}")
    lines.append(f"  same final tree     : {d['same_final_tree']}")
    if not d["same_final_tree"]:
        lines.append(f"    differing paths   : {d['final_tree_missing'][:8]}")
    lines.append(
        f"  frozen time         : freeze={d['freeze_frozen_seconds']*1000:.0f}ms"
        f"  incremental={d['incremental_frozen_seconds']*1000:.0f}ms"
    )
    lines.append(
        f"  max write hold      : freeze={d['freeze_max_hold']*1000:.0f}ms"
        f"  incremental={d['incremental_max_hold']*1000:.0f}ms"
    )
    lines.append(
        f"  total write hold    : freeze={d['freeze_total_hold']*1000:.0f}ms"
        f"  incremental={d['incremental_total_hold']*1000:.0f}ms"
    )
    lines.append(
        f"  alpha/beta after    : freeze=({d['freeze_alpha_after']},"
        f"{d['freeze_beta_after']})  incremental=({d['incremental_alpha_after']},"
        f"{d['incremental_beta_after']})"
    )
    lines.append(
        f"  duplicate views     : freeze={d['freeze_reader_bad_views']}"
        f"  incremental={d['incremental_reader_bad_views']}"
    )
    return "\n".join(lines)


def main(argv=None) -> int:
    import argparse
    import tempfile

    parser = argparse.ArgumentParser(description="compare move strategies")
    parser.add_argument("--workdir", default=None)
    parser.add_argument("--files", type=int, default=_DEFAULT_CONFIG["files"])
    parser.add_argument("--size", type=int, default=_DEFAULT_CONFIG["size"])
    parser.add_argument("--crash-after", type=int, default=_DEFAULT_CONFIG["crash_after"])
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)
    workdir = args.workdir or tempfile.mkdtemp(prefix="hqfs-compare-")
    result = compare(
        workdir,
        {"files": args.files, "size": args.size, "crash_after": args.crash_after},
    )
    if args.json:
        print(json.dumps(result, indent=2, default=str))
    else:
        print(_report(result))
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
