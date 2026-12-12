"""rehearsal_assets — branched asset library for rehearsal venues.

Public entry point::

    store = rehearsal_assets.open_store("/path/to/library")
    store.apply("main", {"asset-1": b"..."})          # batch write
    store.get("main", "asset-1")                      # -> bytes or None
    store.fork("main", "venue-a")                      # O(metadata) branch
    h = store.open_branch("venue-a")                  # long-lived handle
    h.apply({"asset-1": b"new"})
    store.drop("venue-a")
    store.compact()
    store.close()

Deletion is carried by ``apply``: a value of ``None`` (or the module-level
sentinel :data:`DELETE`) removes the name.  An empty ``bytes`` value (``b""``)
is a real stored asset and is returned as ``b""``; a missing or deleted name
is returned as ``None``.

The on-disk format is a single SQLite database (WAL mode) plus an advisory
lock file.  Asset bytes are content-addressed by SHA-256 and shared by every
branch, so a fork only records a new branch anchor and never copies the
million-asset payload.  Branch views are resolved from a base full snapshot
plus ordered overlay layers and a mutable active layer.  Every mutating
operation is one atomic SQLite transaction and is additionally serialized
across processes with ``fcntl`` locks, which makes the store safe under
SIGKILL of the driving process and under concurrent access from several
independent processes.
"""

from __future__ import annotations

import fcntl
import hashlib
import os
import sqlite3
import threading
import time
import uuid
from collections.abc import Mapping
from contextlib import contextmanager
from typing import Any, Iterator

__all__ = [
    "open_store",
    "Store",
    "BranchHandle",
    "DELETE",
    "DELETE_MARKER",
    "MAIN_BRANCH",
    "FORMAT_VERSION",
]

MAIN_BRANCH = "main"
FORMAT_VERSION = "1"

#: Sentinel value accepted inside ``apply`` changes to delete a name.
class _DeleteMarker:  # pragma: no cover - trivial
    __slots__ = ()

    def __repr__(self) -> str:
        return "rehearsal_assets.DELETE"

    def __bool__(self) -> bool:
        return False


DELETE = _DeleteMarker()
DELETE_MARKER = DELETE

_DB_FILENAME = "rehearsal_assets.db"
_LOCK_FILENAME = ".rehearsal.lock"
_CHUNK_SIZE = 4096

_SCHEMA = """
PRAGMA journal_mode=WAL;

CREATE TABLE IF NOT EXISTS meta (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);

-- Content-addressed blob store: one row per unique SHA-256 content.
CREATE TABLE IF NOT EXISTS blob (
    hash  BLOB PRIMARY KEY,
    size  INTEGER NOT NULL,
    data  BLOB NOT NULL
) WITHOUT ROWID;

-- Overlay layers.  An entry with hash NULL is a deletion tombstone.
-- The active layer of a branch is mutable; sealed layers are immutable and
-- may be shared by several branch anchor chains.
CREATE TABLE IF NOT EXISTS layer (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    sealed     INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS entry (
    layer_id INTEGER NOT NULL REFERENCES layer(id),
    name     TEXT NOT NULL,
    hash     BLOB,
    PRIMARY KEY (layer_id, name)
) WITHOUT ROWID;

-- Full compacted base indexes (one per snapshot generation).
CREATE TABLE IF NOT EXISTS snapshot (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS snapshot_entry (
    snap_id INTEGER NOT NULL REFERENCES snapshot(id),
    name    TEXT NOT NULL,
    hash    BLOB NOT NULL,
    PRIMARY KEY (snap_id, name)
) WITHOUT ROWID;

-- A live branch.  Dropping deletes the row; name reuse therefore creates a
-- fresh id/uuid generation that stale handles can never bind to.
CREATE TABLE IF NOT EXISTS branch (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    uuid             TEXT NOT NULL UNIQUE,
    name             TEXT NOT NULL UNIQUE,
    snapshot_id      INTEGER REFERENCES snapshot(id),
    active_layer_id  INTEGER NOT NULL REFERENCES layer(id),
    created_seq      INTEGER NOT NULL,
    created_at       REAL NOT NULL
);

-- Ordered sealed overlay chain above snapshot_id, oldest first.  The primary
-- key columns are declared first/contiguous: in SQLite 3.40 an interleaved
-- non-key NOT NULL column otherwise makes integrity_check misread records.
CREATE TABLE IF NOT EXISTS branch_layer (
    branch_id INTEGER NOT NULL REFERENCES branch(id) ON DELETE CASCADE,
    pos       INTEGER NOT NULL,
    layer_id  INTEGER NOT NULL REFERENCES layer(id),
    PRIMARY KEY (branch_id, pos)
) WITHOUT ROWID;
"""

# Resolve one asset name for a branch: newest overlay (active layer has the
# highest precedence), then the ordered sealed chain, then the base snapshot.
_RESOLVE_SQL = """
SELECT hash FROM (
    SELECT e.hash AS hash, c.pos AS pos
    FROM (
        SELECT layer_id, pos FROM branch_layer WHERE branch_id = ?
        UNION ALL
        SELECT active_layer_id, 2147483647 FROM branch WHERE id = ?
    ) AS c
    JOIN entry AS e
      ON e.layer_id = c.layer_id AND e.name = ?
    UNION ALL
    SELECT se.hash AS hash, -1 AS pos
    FROM snapshot_entry AS se
    JOIN branch AS b ON b.id = ? AND b.snapshot_id = se.snap_id
    WHERE se.name = ?
)
ORDER BY pos DESC
LIMIT 1
"""


def open_store(path: "str | os.PathLike[str]") -> "Store":
    """Open (and if necessary create) the asset store rooted at *path*."""
    return Store(path)


def _as_pair_iter(changes: Any) -> Iterator[tuple[Any, Any]]:
    if changes is None:
        return iter(())
    if isinstance(changes, Mapping):
        return iter(changes.items())
    return iter(changes)


class BranchHandle:
    """A read/write handle bound to one generation of a branch.

    Handles may be retained across calls and across store operations.  Once the
    branch is dropped (or its name is reused by a new branch), every operation
    on this handle raises :class:`KeyError`.
    """

    __slots__ = ("_store", "_id", "_uuid", "_name", "_closed")

    def __init__(self, store: "Store", branch_id: int, branch_uuid: str,
                 name: str) -> None:
        self._store = store
        self._id = branch_id
        self._uuid = branch_uuid
        self._name = name
        self._closed = False

    @property
    def name(self) -> str:
        """Branch name this handle was created for."""
        return self._name

    @property
    def branch_id(self) -> int:
        """Stable internal branch row id of this generation."""
        return self._id

    def _validate(self, conn: sqlite3.Connection) -> sqlite3.Row:
        if self._closed:
            raise KeyError(self._name)
        row = conn.execute(
            """SELECT id, uuid, name, snapshot_id, active_layer_id
               FROM branch WHERE id = ?""",
            (self._id,),
        ).fetchone()
        if row is None or row["uuid"] != self._uuid:
            # The branch was dropped or its name was reused.
            self._closed = True
            raise KeyError(self._name)
        return row

    def get(self, name: str) -> "bytes | None":
        """Point query; returns ``None`` for missing/deleted names."""
        return self._store.get(self, name)

    def read(self, name: str) -> "bytes | None":
        """Alias for :meth:`get`."""
        return self.get(name)

    def apply(self, changes: Any) -> int:
        """Batch write/delete on this branch; atomic as one batch."""
        return self._store.apply(self, changes)

    def write(self, name: str, value: "bytes | bytearray | memoryview") -> int:
        """Write a single asset (convenience wrapper around :meth:`apply`)."""
        return self.apply({name: value})

    def delete(self, name: str) -> int:
        """Delete one asset name (distinguished from empty content)."""
        return self._store.apply(self, {name: DELETE})

    def __getitem__(self, name: str) -> "bytes | None":
        return self.get(name)

    def __setitem__(self, name: str, value: Any) -> None:
        self.apply({name: value})

    def __delitem__(self, name: str) -> None:
        self.delete(name)

    def close(self) -> None:
        """Invalidate this handle.  The underlying store stays open."""
        self._closed = True

    def __enter__(self) -> "BranchHandle":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self._closed = True

    def __repr__(self) -> str:
        state = "closed" if self._closed else "open"
        return f"<BranchHandle {self._name!r} {state}>"


class Store:
    """A rehearsal asset library rooted at one directory."""

    def __init__(self, path: "str | os.PathLike[str]") -> None:
        self._path = os.path.abspath(os.fspath(path))
        os.makedirs(self._path, exist_ok=True)
        self._db_path = os.path.join(self._path, _DB_FILENAME)
        self._lock_path = os.path.join(self._path, _LOCK_FILENAME)
        self._lock_fd = os.open(
            self._lock_path, os.O_RDWR | os.O_CREAT, 0o644
        )
        self._thread_lock = threading.RLock()
        self._closed = False

        self._conn = sqlite3.connect(
            self._db_path,
            timeout=120.0,
            isolation_level=None,  # explicit BEGIN/COMMIT
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA busy_timeout=120000")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.execute("PRAGMA journal_mode=WAL")
        # WAL + NORMAL is atomic against process death (the task's crash model
        # is SIGKILL followed by reopen): committed frames stay in the kernel
        # page cache and WAL recovery replays them.  Avoiding an fsync per
        # batch keeps million-asset bulk loading fast on shared filesystems.
        self._conn.execute("PRAGMA synchronous=NORMAL")
        # Cap the SQLite page cache at ~16 MiB to keep process RSS bounded.
        self._conn.execute("PRAGMA cache_size=-16384")
        self._conn.execute("PRAGMA temp_store=FILE")

        self._init_schema()
        self._ensure_main()

    # ------------------------------------------------------------------ core

    @property
    def path(self) -> str:
        """Root directory of this store."""
        return self._path

    def _check_open(self) -> None:
        if self._closed:
            raise RuntimeError("rehearsal_assets store is closed")

    @contextmanager
    def _process_lock(self) -> Iterator[None]:
        """Cross-process exclusive advisory lock for one compound operation."""
        fcntl.flock(self._lock_fd, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(self._lock_fd, fcntl.LOCK_UN)

    def _init_schema(self) -> None:
        # executescript issues its own commit; the database is fresh or stable.
        self._conn.executescript(_SCHEMA)
        self._conn.execute(
            "INSERT OR IGNORE INTO meta(k, v) VALUES('format_version', ?)",
            (FORMAT_VERSION,),
        )

    def _ensure_main(self) -> None:
        with self._thread_lock, self._process_lock():
            conn = self._conn
            conn.execute("BEGIN IMMEDIATE")
            try:
                row = conn.execute(
                    "SELECT id FROM branch WHERE name = ?", (MAIN_BRANCH,)
                ).fetchone()
                if row is None:
                    now = time.time()
                    layer_id = conn.execute(
                        "INSERT INTO layer(sealed, created_at) VALUES(0, ?)",
                        (now,),
                    ).lastrowid
                    conn.execute(
                        """INSERT INTO branch
                               (uuid, name, snapshot_id, active_layer_id,
                                created_seq, created_at)
                           VALUES (?, ?, NULL, ?, 0, ?)""",
                        (uuid.uuid4().hex, MAIN_BRANCH, layer_id, now),
                    )
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise

    def _resolve_branch(self, branch: Any) -> sqlite3.Row:
        """Return the live branch row for a name or a valid handle."""
        conn = self._conn
        if isinstance(branch, BranchHandle):
            return branch._validate(conn)
        if not isinstance(branch, str):
            raise KeyError(branch)
        row = conn.execute(
            """SELECT id, uuid, name, snapshot_id, active_layer_id
               FROM branch WHERE name = ?""",
            (branch,),
        ).fetchone()
        if row is None:
            raise KeyError(branch)
        return row

    # ------------------------------------------------------------- public API

    def apply(self, branch: Any, changes: Any) -> int:
        """Atomically apply a batch of name->content/delete changes.

        *changes* may be a mapping ``{name: bytes|bytearray|memoryview|None
        |DELETE}`` or an iterable of ``(name, value)`` pairs.  ``None`` and
        :data:`DELETE` delete the name; ``b""`` stores an empty asset.
        Returns the number of name entries written.
        """
        with self._thread_lock:
            self._check_open()
            with self._process_lock():
                return self._apply_locked(branch, changes)

    def _apply_locked(self, branch: Any, changes: Any) -> int:
        row = self._resolve_branch(branch)
        layer_id = row["active_layer_id"]
        conn = self._conn
        written = 0
        items = _as_pair_iter(changes)

        def flush(chunk: list[tuple[Any, Any]]) -> int:
            blobs: list[tuple[bytes, int, bytes]] = []
            entries: list[tuple[int, Any, "bytes | None"]] = []
            for name, value in chunk:
                if value is None or isinstance(value, _DeleteMarker):
                    entries.append((layer_id, name, None))
                    continue
                if not isinstance(value, (bytes, bytearray, memoryview)):
                    raise TypeError(
                        "asset content must be bytes, bytearray or "
                        f"memoryview (got {type(value).__name__}) for {name!r}"
                    )
                data = bytes(value)
                digest = hashlib.sha256(data).digest()
                blobs.append((digest, len(data), data))
                entries.append((layer_id, name, digest))
            if blobs:
                conn.executemany(
                    "INSERT OR IGNORE INTO blob(hash, size, data) "
                    "VALUES (?, ?, ?)",
                    blobs,
                )
            conn.executemany(
                """INSERT INTO entry(layer_id, name, hash)
                   VALUES (?, ?, ?)
                   ON CONFLICT(layer_id, name) DO UPDATE SET hash = excluded.hash""",
                entries,
            )
            return len(entries)

        try:
            conn.execute("BEGIN IMMEDIATE")
            chunk: list[tuple[Any, Any]] = []
            for item in items:
                try:
                    name, value = item
                except (TypeError, ValueError) as exc:
                    raise TypeError(
                        "changes must be a mapping or an iterable of "
                        "(name, value) pairs"
                    ) from exc
                chunk.append((name, value))
                if len(chunk) >= _CHUNK_SIZE:
                    written += flush(chunk)
                    chunk.clear()
            if chunk:
                written += flush(chunk)
            conn.execute("COMMIT")
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        return written

    def get(self, branch: Any, name: Any) -> "bytes | None":
        """Return the bytes of *name* in *branch*, or ``None`` if absent."""
        with self._thread_lock:
            self._check_open()
            row = self._resolve_branch(branch)
            return self._get_by_row(row, name)

    def _get_by_row(self, row: sqlite3.Row, name: Any) -> "bytes | None":
        conn = self._conn
        found = conn.execute(
            _RESOLVE_SQL,
            (row["id"], row["id"], name, row["id"], name),
        ).fetchone()
        if found is None or found["hash"] is None:
            return None
        blob = conn.execute(
            "SELECT data FROM blob WHERE hash = ?", (found["hash"],)
        ).fetchone()
        if blob is None:  # pragma: no cover - reachability invariant
            return None
        return bytes(blob["data"])

    def fork(self, parent: Any, name: str) -> BranchHandle:
        """Create *name* as a branch with the current content of *parent*.

        The fork is metadata-only: the parent's active overlay is sealed and
        shared immutably with the child's anchor chain; no asset bytes are
        copied.  An existing live *name* raises :class:`ValueError` and the
        whole call is rejected without side effects.  Returns a
        :class:`BranchHandle` for the new branch.
        """
        with self._thread_lock:
            self._check_open()
            if not isinstance(name, str) or not name:
                raise ValueError("branch name must be a non-empty string")
            with self._process_lock():
                return self._fork_locked(parent, name)

    def _fork_locked(self, parent: Any, name: str) -> BranchHandle:
        conn = self._conn
        now = time.time()
        child_id: int | None = None
        child_uuid = uuid.uuid4().hex
        try:
            conn.execute("BEGIN IMMEDIATE")
            parent_row = self._resolve_branch(parent)
            if conn.execute(
                "SELECT 1 FROM branch WHERE name = ?", (name,)
            ).fetchone() is not None:
                raise ValueError(f"branch {name!r} already exists")

            old_active = parent_row["active_layer_id"]
            chain = list(
                conn.execute(
                    "SELECT layer_id, pos FROM branch_layer "
                    "WHERE branch_id = ? ORDER BY pos",
                    (parent_row["id"],),
                ).fetchall()
            )

            # Freeze the parent's current mutable overlay into a sealed layer
            # that both the parent's own chain and the child's chain share.
            has_entries = conn.execute(
                "SELECT 1 FROM entry WHERE layer_id = ? LIMIT 1",
                (old_active,),
            ).fetchone()
            if has_entries is not None:
                max_pos = conn.execute(
                    "SELECT COALESCE(MAX(pos), 0) AS m FROM branch_layer "
                    "WHERE branch_id = ?",
                    (parent_row["id"],),
                ).fetchone()["m"]
                conn.execute(
                    "UPDATE layer SET sealed = 1 WHERE id = ?", (old_active,)
                )
                conn.execute(
                    "INSERT INTO branch_layer(branch_id, layer_id, pos) "
                    "VALUES (?, ?, ?)",
                    (parent_row["id"], old_active, max_pos + 1),
                )
                new_parent_layer = conn.execute(
                    "INSERT INTO layer(sealed, created_at) VALUES (0, ?)",
                    (now,),
                ).lastrowid
                conn.execute(
                    "UPDATE branch SET active_layer_id = ? WHERE id = ?",
                    (new_parent_layer, parent_row["id"]),
                )
                chain.append((old_active, max_pos + 1))

            child_layer = conn.execute(
                "INSERT INTO layer(sealed, created_at) VALUES (0, ?)", (now,)
            ).lastrowid
            next_seq = conn.execute(
                "SELECT COALESCE(MAX(created_seq), -1) + 1 AS s FROM branch"
            ).fetchone()["s"]
            cursor = conn.execute(
                """INSERT INTO branch
                       (uuid, name, snapshot_id, active_layer_id,
                        created_seq, created_at)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                (
                    child_uuid,
                    name,
                    parent_row["snapshot_id"],
                    child_layer,
                    next_seq,
                    now,
                ),
            )
            child_id = cursor.lastrowid
            conn.executemany(
                "INSERT INTO branch_layer(branch_id, layer_id, pos) "
                "VALUES (?, ?, ?)",
                [(child_id, layer_id, pos) for layer_id, pos in chain],
            )
            conn.execute("COMMIT")
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        assert child_id is not None
        return BranchHandle(self, child_id, child_uuid, name)

    def drop(self, branch: Any) -> None:
        """Delete a live branch and its private anchor rows.

        Shared sealed layers and content blobs remain reachable through other
        branches (for example a child forked from this branch) and are reclaimed
        by :meth:`compact` only when nothing references them.
        """
        with self._thread_lock:
            self._check_open()
            with self._process_lock():
                self._drop_locked(branch)

    def _drop_locked(self, branch: Any) -> None:
        conn = self._conn
        try:
            conn.execute("BEGIN IMMEDIATE")
            if isinstance(branch, BranchHandle):
                row = branch._validate(conn)
                branch_id = row["id"]
            else:
                row = conn.execute(
                    "SELECT id FROM branch WHERE name = ?", (branch,)
                ).fetchone()
                if row is None:
                    raise KeyError(branch)
                branch_id = row["id"]
            conn.execute("DELETE FROM branch WHERE id = ?", (branch_id,))
            conn.execute("COMMIT")
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise

    def branches(self) -> list[str]:
        """Return the names of all live branches in creation order."""
        with self._thread_lock:
            self._check_open()
            rows = self._conn.execute(
                "SELECT name FROM branch ORDER BY created_seq, id"
            ).fetchall()
            return [row["name"] for row in rows]

    def open_branch(self, name: str) -> BranchHandle:
        """Return a long-lived read/write handle for the named branch.

        Raises :class:`KeyError` if no live branch has that name.
        """
        with self._thread_lock:
            self._check_open()
            row = self._conn.execute(
                "SELECT id, uuid, name FROM branch WHERE name = ?", (name,)
            ).fetchone()
            if row is None:
                raise KeyError(name)
            return BranchHandle(self, row["id"], row["uuid"], row["name"])

    def compact(self) -> dict[str, int]:
        """Reclaim unreachable metadata and blob bytes and repack the database.

        Reachability is computed from every live branch's snapshot, sealed
        chain and active layer, so content still needed by any branch (including
        branches descended from a since-deleted intermediate branch) is kept.
        The garbage-collection step is one atomic transaction; the final
        ``VACUUM`` repacks the file.  Safe to call concurrently with readers
        and with other processes thanks to the process lock and SQLite locking.
        """
        with self._thread_lock:
            self._check_open()
            with self._process_lock():
                return self._compact_locked()

    def _compact_locked(self) -> dict[str, int]:
        conn = self._conn
        stats = {
            "entries_deleted": 0,
            "layers_deleted": 0,
            "snapshot_entries_deleted": 0,
            "snapshots_deleted": 0,
            "blobs_deleted": 0,
        }

        # Fold already-committed WAL frames into the main database first.
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")

        conn.execute("BEGIN IMMEDIATE")
        try:
            branch_rows = conn.execute(
                "SELECT id, snapshot_id, active_layer_id FROM branch"
            ).fetchall()
            reachable_layers: set[int] = {
                row["active_layer_id"] for row in branch_rows
            }
            reachable_snapshots: set[int] = {
                row["snapshot_id"]
                for row in branch_rows
                if row["snapshot_id"] is not None
            }
            for row in conn.execute("SELECT layer_id FROM branch_layer"):
                reachable_layers.add(row["layer_id"])

            if reachable_layers:
                marks = ",".join("?" for _ in reachable_layers)
                cur = conn.execute(
                    f"DELETE FROM entry WHERE layer_id NOT IN ({marks})",
                    list(reachable_layers),
                )
            else:
                cur = conn.execute("DELETE FROM entry")
            stats["entries_deleted"] = cur.rowcount if cur.rowcount > 0 else 0

            if reachable_layers:
                cur = conn.execute(
                    f"DELETE FROM layer WHERE id NOT IN ({marks})",
                    list(reachable_layers),
                )
            else:
                cur = conn.execute("DELETE FROM layer")
            stats["layers_deleted"] = cur.rowcount if cur.rowcount > 0 else 0

            if reachable_snapshots:
                marks_s = ",".join("?" for _ in reachable_snapshots)
                cur = conn.execute(
                    f"DELETE FROM snapshot_entry WHERE snap_id NOT IN ({marks_s})",
                    list(reachable_snapshots),
                )
                stats["snapshot_entries_deleted"] = (
                    cur.rowcount if cur.rowcount > 0 else 0
                )
                cur = conn.execute(
                    f"DELETE FROM snapshot WHERE id NOT IN ({marks_s})",
                    list(reachable_snapshots),
                )
                stats["snapshots_deleted"] = cur.rowcount if cur.rowcount > 0 else 0
            else:
                cur = conn.execute("DELETE FROM snapshot_entry")
                stats["snapshot_entries_deleted"] = (
                    cur.rowcount if cur.rowcount > 0 else 0
                )
                cur = conn.execute("DELETE FROM snapshot")
                stats["snapshots_deleted"] = cur.rowcount if cur.rowcount > 0 else 0

            cur = conn.execute(
                """DELETE FROM blob
                   WHERE hash NOT IN (
                       SELECT hash FROM snapshot_entry WHERE hash IS NOT NULL
                       UNION ALL
                       SELECT hash FROM entry WHERE hash IS NOT NULL
                   )"""
            )
            stats["blobs_deleted"] = cur.rowcount if cur.rowcount > 0 else 0
            conn.execute("COMMIT")
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise

        # Repack into a tight file.  VACUUM cannot run inside a transaction;
        # our lock excludes other writers through this package.
        last_error: "sqlite3.OperationalError | None" = None
        for attempt in range(8):
            try:
                conn.execute("VACUUM")
                last_error = None
                break
            except sqlite3.OperationalError as exc:  # pragma: no cover - timing
                last_error = exc
                if "locked" not in str(exc).lower() and "busy" not in str(exc).lower():
                    raise
                time.sleep(0.25 * (attempt + 1))
        if last_error is not None:  # pragma: no cover
            raise last_error

        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        return stats

    def integrity_check(self) -> bool:
        """Run SQLite's integrity check (diagnostic helper)."""
        with self._thread_lock:
            rows = self._conn.execute("PRAGMA integrity_check").fetchall()
        return len(rows) == 1 and rows[0][0] == "ok"

    def close(self) -> None:
        """Close the database connection and release the process lock."""
        with self._thread_lock:
            if self._closed:
                return
            self._closed = True
            try:
                self._conn.close()
            finally:
                try:
                    os.close(self._lock_fd)
                except OSError:
                    pass

    def __enter__(self) -> "Store":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def __repr__(self) -> str:
        return f"<Store path={self._path!r} closed={self._closed}>"
