"""Three independent processes concurrently modifying main and two branches."""

from __future__ import annotations

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

import rehearsal_assets as ra  # noqa: E402

WORKER = REPO_ROOT / "scripts" / "ra_worker.py"


def payload(seed: int) -> bytes:
    return (b"concurrency-payload-" + f"{seed:012d}".encode()) * 16


class ConcurrencyTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="ra-conc-")
        self.path = Path(self._tmp.name) / "store"
        store = ra.open_store(self.path)
        # Base official content, including names the main worker will delete.
        store.apply("main", {f"base_{i:06d}": payload(900_000 + i)
                             for i in range(1200)})
        store.fork("main", "venue-a")
        store.fork("main", "venue-b")
        store.apply("venue-a", {"a-seed": b"a-seed-value"})
        store.apply("venue-b", {"b-seed": b"b-seed-value"})
        store.close()

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _run_worker(self, branch: str, prefix: str, rounds: int,
                    batch: int, delete_names: list[str] | None = None
                    ) -> subprocess.CompletedProcess:
        cmd = [
            sys.executable, "-B", str(WORKER), "stress",
            str(self.path), branch, prefix, str(rounds), str(batch),
        ] + (delete_names or [])
        return subprocess.run(
            cmd, capture_output=True, text=True, timeout=240, cwd=str(REPO_ROOT)
        )

    def test_three_processes_concurrent_writers(self) -> None:
        rounds, batch = 8, 100
        deleted = [f"base_{i:06d}" for i in range(10)]
        procs = [
            subprocess.Popen(
                [sys.executable, "-B", str(WORKER), "stress",
                 str(self.path), "main", "mainw", str(rounds), str(batch),
                 *deleted],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                text=True, cwd=str(REPO_ROOT),
            ),
            subprocess.Popen(
                [sys.executable, "-B", str(WORKER), "stress",
                 str(self.path), "venue-a", "aw", str(rounds), str(batch)],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                text=True, cwd=str(REPO_ROOT),
            ),
            subprocess.Popen(
                [sys.executable, "-B", str(WORKER), "stress",
                 str(self.path), "venue-b", "bw", str(rounds), str(batch)],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                text=True, cwd=str(REPO_ROOT),
            ),
        ]
        outs = []
        for p in procs:
            try:
                out, err = p.communicate(timeout=240)
            except subprocess.TimeoutExpired:
                p.kill()
                out, err = p.communicate()
                self.fail(f"worker timed out\nstdout={out}\nstderr={err}")
            outs.append((p.returncode, out, err))
        for rc, out, err in outs:
            self.assertEqual(rc, 0, f"worker failed:\n{out}\n{err}")
            self.assertIn("STRESS_OK", out)

        store = ra.open_store(self.path)
        try:
            self.assertEqual(
                set(store.branches()), {"main", "venue-a", "venue-b"}
            )

            # Every batched write from every process is present and exact.
            for r in range(rounds):
                for j in range(batch):
                    idx = r * batch + j
                    key = f"mainw_{r:05d}_{j:04d}"
                    self.assertEqual(store.get("main", key),
                                     self._worker_payload(10_000_000 + idx),
                                     key)
                    for branch, prefix, base in (
                        ("venue-a", "aw", 10_000_000),
                        ("venue-b", "bw", 10_000_000),
                    ):
                        key = f"{prefix}_{r:05d}_{j:04d}"
                        self.assertEqual(
                            store.get(branch, key),
                            self._worker_payload(base + idx),
                            f"{branch}:{key}",
                        )

            # Main's original bulk content survives, except the ten deletes.
            for i in range(1200):
                name = f"base_{i:06d}"
                got = store.get("main", name)
                if i < 10:
                    self.assertIsNone(got, name)
                else:
                    self.assertEqual(got, payload(900_000 + i), name)

            # Branches forked before the deletes still serve the originals.
            for i in range(10):
                name = f"base_{i:06d}"
                self.assertEqual(store.get("venue-a", name),
                                  payload(900_000 + i), f"a retains {name}")
                self.assertEqual(store.get("venue-b", name),
                                  payload(900_000 + i), f"b retains {name}")

            # Branch-private seeds and isolation.
            self.assertEqual(store.get("venue-a", "a-seed"), b"a-seed-value")
            self.assertEqual(store.get("venue-b", "b-seed"), b"b-seed-value")
            self.assertIsNone(store.get("venue-a", "bw_00000_0000"))
            self.assertIsNone(store.get("venue-b", "aw_00000_0000"))
            self.assertIsNone(store.get("main", "aw_00000_0000"))

            # A compaction under the concurrent history keeps everything.
            store.compact()
            self.assertEqual(store.get("venue-a", "aw_00007_0099"),
                             self._worker_payload(10_000_000 + 7 * 100 + 99))
            self.assertEqual(store.get("venue-b", "bw_00007_0099"),
                             self._worker_payload(10_000_000 + 7 * 100 + 99))
            for i in range(10):
                self.assertEqual(store.get("venue-a", f"base_{i:06d}"),
                                 payload(900_000 + i))
            self.assertTrue(store.integrity_check())
        finally:
            store.close()

    @staticmethod
    def _worker_payload(seed: int) -> bytes:
        # Mirror scripts/ra_worker.py::_payload exactly (size=256 default).
        import struct
        block = b"ra-worker-" + struct.pack("<Q", seed & 0xFFFFFFFFFFFFFFFF) + b"-"
        return (block * (256 // len(block) + 1))[:256]


if __name__ == "__main__":
    unittest.main(verbosity=2)
