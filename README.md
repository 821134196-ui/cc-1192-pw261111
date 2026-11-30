# hqfs — hierarchical-quota file-system model with crash-consistent moves

A small, dependency-free Python model of a file system whose directories
live in **projects** (quota domains).  It supports moving a large directory
from one project into another while the directory's files keep being
written, and it is built so that a process exit at any instant leaves the
tree consistent and resumable.

Everything is SQLite (WAL mode).  No third-party packages, Python 3.10+.

```
python3 -m hqfs.compare          # the freeze-vs-incremental comparison
python3 run_tests.py             # 70 tests; no pytest needed
```

## Model

| object | meaning |
|---|---|
| **project** | one directory tree plus a byte limit.  Every project owns exactly one root directory. |
| **node** | a file or directory; lives in exactly one project. |
| **block** | immutable bytes, content-addressed.  A file is an ordered list of *extents* that reference blocks. |
| **claim** | a byte reservation for one pointwise write, charged but not yet written. |
| **move** | a journal of one node per item; each item is re-parented by one transaction. |

### Hierarchical quota accounting

All usage is **derived from the live tree**, never from a mutable counter:

* a directory's charge is the total length of the **distinct blocks reachable
  from any file below it**;
* a project's charge is its root directory's charge;
* a block reached by several files *in one project* is charged once; two
  projects that both reach it each pay once (each project is its own domain);
* a claim is charged against **every** limit on its file's live ancestor
  chain — the project limit and any per-directory limit (`mkdir(path,
  quota=...)`, `set_dir_quota`).

Because charge is computed from the tree, a move cannot lose or double-book
bytes: the instant an item's parent pointer changes project, the charge
changes owner, and no delta has to be tracked.  This is the property that
makes "move a big directory, keep writing inside it" exact.

### Pointwise writes: claim, then commit

```python
h = proj.open("big/data.bin")   # claim placed (0 bytes yet)
h.write(b"...")                 # grows the claim; charged as pending
h.commit()                      # books the charge and appends bytes atomically
```

* A failed **admission** (quota, shutdown) rolls the claim back — no bytes,
  no charge.
* A failed **commit** (project shut down while the write was in flight, file
  moved away) marks the claim `failed`, appends nothing, charges nothing.
  Nothing of a failed write lingers.
* A write that was **confirmed before** a shutdown lands and stays charged.
* An abandoned claim never charges; `reap_session` releases the claims of a
  dead writer process.

### Moves

`fs.move(src, dst, strategy=...)` plans the move (one transaction, no tree
change) and returns a handle.  `handle.run()` drives it; `handle.step()`
advances one item for deterministic interleaving.  Two strategies:

* **`incremental`** (default) — each file is one journalled item.  The source
  stays mounted and writable throughout: a file not yet transferred accepts
  writes charged to the source; a file already transferred accepts writes
  charged to the destination.  Per-file destination-quota checks cancel the
  move cleanly rather than overrun.
* **`freeze`** — the same journal, but writers targeting the moving subtree
  wait outside their transaction until the move commits or cancels.  This is
  the "freeze writes before moving" baseline: stronger isolation, writers
  stall for the move's duration.

Structure commits atomically: directories are created as shadow nodes in the
destination and only become visible when the move finishes; files flip
parent and project one at a time.  A reader walking the tree therefore sees
each file under its old path or its new one, never both
(`fs.tree_atomic()` returns such a view).  Cancellation re-parents every
transferred file back and deletes the shadow directories — nothing is
copied, so nothing can be left behind.

### Process exit

Every mutation is one `BEGIN IMMEDIATE` transaction.  A simulated exit is
"raise before `COMMIT`": SQLite rolls that mutation back in full.
`fs.crash()` models a real restart (drops the connection, reaps the dead
session's claims, leaves open moves for `recover()`).  `fs.recover()`
finishes every move a previous process left open, idempotently.  The
`SIGKILL` test drives a move in a real child process and kills it mid-flight.

## The comparison

`python3 -m hqfs.compare` runs the same deterministic workload under both
strategies and prints, for *before / during / after*:

* the directory tree a reader walks (path → hash, project, size);
* each project's actual charged usage and pending claims;
* how long confirmed writes were held and how long the source was frozen;
* whether a process exit plus recovery lands on the same tree.

A representative run (`files=24`, 2×24 files of 4 KiB, 3 writers, exit after
9 items).  Wall-clock timings move from run to run; the accounting and tree
results do not:

```
[freeze]      frozen time=345ms  writes 12/12  max hold=42ms   alpha/beta after=(0, 197376)
[incremental] frozen time=0ms    writes 12/12  max hold=113ms  alpha/beta after=(0, 197376)
diff: same initial tree=True  same final tree=True  duplicate views=0 in both
```

Both strategies converge on the same tree and the same charged usage.
Freeze pays a visible frozen window; incremental transfers each item
live and never freezes the source.

## Module map

| file | role |
|---|---|
| `hqfs/store.py` | schema, SQLite connection, transaction wrapper |
| `hqfs/account.py` | tree-derived charges, claims, quota domains |
| `hqfs/moves.py` | journaled move planning, per-item step, commit/cancel |
| `hqfs/fs.py` | public `FileSystem` / `Project` / `Handle` / `Claim` |
| `hqfs/driver.py` | out-of-process move driver (`python -m hqfs.driver`) |
| `hqfs/compare.py` | strategy comparison and report |
| `tests/` | accounting, pointwise, moves, concurrency, crash, comparison |

## Known limits

* Usage is recomputed per operation (a recursive walk plus a block join).
  Exact and simple; not tuned for millions of nodes.
* A move pins the tree shape of its source: creating or deleting inside a
  moving subtree is refused (`MoveInProgress`) for the move's duration.
* Two projects that share a block each charge it in full.  Sharing saves
  *physical* space (`project["physical"]`), not charged space.
