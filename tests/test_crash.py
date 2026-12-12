"""SIGKILL during fork/drop/compact/batch-apply, then reopen from same dir."""

from __future__ import annotations

import os
import random
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

import rehearsal_assets as ra  # noqa: E402

WORKER = REPO_ROOT / "scripts" / "ra_worker.py"


def kill_after(cmd: list[str], delay: float) -> tuple[int, str, str]:
    """Start *cmd*, SIGKILL it after *delay* if still alive.

    Returns (returncode, stdout, stderr).  A returncode of 0 means the
    operation finished before the kill; -9 means it was killed.
    """
    proc = subprocess.Popen(
        [sys.executable, "-B", str(WORKER), *cmd],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True, cwd=str(REPO_ROOT),
    )
    time.sleep(delay)
    if proc.poll() is None:
        proc.kill()
    out, err = proc.communicate(timeout=60)
    return proc.returncode, out, err


def run_worker(cmd: list[str], timeout: float = 120) -> tuple[int, str, str]:
    p = subprocess.run(
        [sys.executable, "-B", str(WORKER), *cmd],
        capture_output=True, text=True, timeout=timeout, cwd=str(REPO_ROOT),
    )
    return p.returncode, p.stdout, p.stderr


class CrashTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="ra-crash-")
        self.path = Path(self._tmp.name) / "store"
        self.rng = random.Random(20261212)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def reopen(self) -> ra.Store:
        return ra.open_store(self.path)

    def test_kill_during_big_batch_is_atomic_and_markers_survive(self) -> None:
        setup = self.reopen()
        setup.apply("main", {f"marker_{r}": f"alive-{r}".encode()
                             for r in range(4)})
        # Permanent data that must survive every round.
        setup.apply("main", {f"perm_{i:05d}": bytes([i % 256]) * 128
                             for i in range(2000)})
        setup.close()

        count = 6000
        for r in range(4):
            prefix = f"cb{r}"
            delay = self.rng.uniform(0.01, 0.25)
            rc, out, err = kill_after(
                ["crash-apply", str(self.path), "main", prefix, str(count)],
                delay,
            )
            # rc in (0, -9): either the batch committed or the process died.
            store = self.reopen()
            try:
                self.assertTrue(store.integrity_check(), err)
                for m in range(4):
                    self.assertEqual(store.get("main", f"marker_{m}"),
                                     f"alive-{m}".encode())
                for i in range(2000):
                    self.assertEqual(store.get("main", f"perm_{i:05d}"),
                                     bytes([i % 256]) * 128)
                present = 0
                for i in range(count):
                    if store.get("main", f"{prefix}_{i:06d}") is not None:
                        present += 1
                # A single transaction: the whole batch is visible or none.
                self.assertIn(present, (0, count),
                              f"round {r}: partial batch visible {present}/{count} "
                              f"rc={rc} err={err[-500:]}")
            finally:
                store.close()

    def test_kill_during_fork_leaves_consistent_branches(self) -> None:
        setup = self.reopen()
        setup.apply("main", {f"base_{i:05d}": f"b{i}".encode() * 32
                             for i in range(1500)})
        setup.close()

        for r in range(8):
            name = f"cfork_{r}"
            rc, out, err = kill_after(
                ["crash-fork", str(self.path), "main", name],
                self.rng.uniform(0.0, 0.09),
            )
            store = self.reopen()
            try:
                self.assertTrue(store.integrity_check(), err)
                names = store.branches()
                self.assertIn("main", names)
                if name in names:
                    # Confirmed fork: the branch must serve parent content.
                    self.assertEqual(store.get(name, "base_00000"), b"b0" * 32)
                    self.assertEqual(store.get(name, "base_01499"),
                                     b"b1499" * 32)
                    h = store.open_branch(name)
                    h.apply({f"cfwrite_{r}": b"x"})
                    self.assertEqual(h.get(f"cfwrite_{r}"), b"x")
                    h.close()
                # All previously confirmed forks from earlier rounds work.
                for k in range(r):
                    old = f"cfork_{k}"
                    if old in names:
                        self.assertEqual(store.get(old, "base_00001"),
                                         b"b1" * 32)
            finally:
                store.close()

    def test_kill_during_drop(self) -> None:
        setup = self.reopen()
        setup.apply("main", {"keeper": b"keep-me", "shared": b"s"})
        for r in range(6):
            v = f"victim_{r}"
            setup.fork("main", v)
            setup.apply(v, {f"vdata_{r}": f"v{r}".encode()})
        setup.fork("main", "keeper-branch")
        setup.close()

        for r in range(6):
            name = f"victim_{r}"
            rc, out, err = kill_after(
                ["crash-drop", str(self.path), name],
                self.rng.uniform(0.0, 0.08),
            )
            store = self.reopen()
            try:
                self.assertTrue(store.integrity_check(), err)
                self.assertEqual(store.get("main", "keeper"), b"keep-me")
                self.assertEqual(store.get("keeper-branch", "keeper"),
                                 b"keep-me")
                if name in store.branches():
                    # Drop did not commit: branch and its data are intact.
                    self.assertEqual(store.get(name, f"vdata_{r}"),
                                     f"v{r}".encode())
                # Every other victim is still present with data.
                for k in range(6):
                    other = f"victim_{k}"
                    if other in store.branches():
                        self.assertEqual(store.get(other, f"vdata_{k}"),
                                         f"v{k}".encode())
            finally:
                store.close()

        # A clean drop of all victims afterwards works and the store remains
        # fully usable.
        store = self.reopen()
        try:
            for r in range(6):
                name = f"victim_{r}"
                if name in store.branches():
                    store.drop(name)
            self.assertEqual(set(store.branches()),
                             {"main", "keeper-branch"})
            store.compact()
            self.assertEqual(store.get("keeper-branch", "keeper"), b"keep-me")
        finally:
            store.close()

    def test_kill_during_compact(self) -> None:
        setup = self.reopen()
        # Lots of data that will become garbage after deletion, plus a
        # permanent branch and permanent keys.
        setup.apply("main", {f"garbage_{i:06d}": bytes([(i * 7) % 256]) * 512
                             for i in range(20000)})
        setup.apply("main", {f"keep_{i:05d}": f"k{i}".encode() * 16
                             for i in range(500)})
        setup.fork("main", "safe")
        setup.apply("safe", {"safe-key": b"safe-value"})
        # Delete the garbage so a later compact has real reclamation work.
        setup.apply("main", {f"garbage_{i:06d}": None for i in range(20000)})
        setup.close()

        for r in range(5):
            rc, out, err = kill_after(
                ["crash-compact", str(self.path)],
                self.rng.uniform(0.02, 0.22),
            )
            store = self.reopen()
            try:
                self.assertTrue(store.integrity_check(),
                                f"rc={rc} out={out} err={err}")
                self.assertEqual(store.get("main", "keep_00000"),
                                 b"k0" * 16)
                self.assertEqual(store.get("main", "keep_00499"),
                                 b"k499" * 16)
                self.assertIsNone(store.get("main", "garbage_000000"))
                self.assertEqual(store.get("safe", "safe-key"), b"safe-value")
                self.assertEqual(store.get("safe", "keep_00123"),
                                 b"k123" * 16)
                # A fresh compact after the crash must complete.
                stats = store.compact()
                self.assertIn("blobs_deleted", stats)
                self.assertTrue(store.integrity_check())
            finally:
                store.close()

    def test_clean_worker_operations_report_committed(self) -> None:
        setup = self.reopen()
        setup.apply("main", {"a": b"1"})
        setup.close()
        rc, out, err = run_worker(["crash-fork", str(self.path), "main", "clean"])
        self.assertEqual(rc, 0, err)
        self.assertIn("CRASH_FORK_COMMITTED", out)
        rc, out, err = run_worker(["crash-compact", str(self.path)])
        self.assertEqual(rc, 0, err)
        self.assertIn("CRASH_COMPACT_COMMITTED", out)
        store = self.reopen()
        try:
            self.assertIn("clean", store.branches())
            self.assertEqual(store.get("clean", "a"), b"1")
        finally:
            store.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
