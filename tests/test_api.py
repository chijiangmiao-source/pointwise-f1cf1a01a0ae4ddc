"""Core semantics for rehearsal_assets."""

from __future__ import annotations

import os
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

import rehearsal_assets as ra  # noqa: E402


class ApiTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="ra-test-")
        self.path = Path(self._tmp.name) / "store"
        self.store = ra.open_store(self.path)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_main_exists_and_empty_missing_returns_none(self) -> None:
        self.assertEqual(self.store.branches(), ["main"])
        self.assertIsNone(self.store.get("main", "nope"))

    def test_batch_write_and_point_query_bytes(self) -> None:
        self.store.apply("main", {
            "a": b"hello",
            "b": bytearray(b"world"),
            "c": memoryview(b"view"),
        })
        self.assertEqual(self.store.get("main", "a"), b"hello")
        self.assertEqual(self.store.get("main", "b"), b"world")
        self.assertEqual(self.store.get("main", "c"), b"view")

    def test_empty_content_is_distinct_from_missing_and_deleted(self) -> None:
        self.store.apply("main", {"empty": b""})
        got = self.store.get("main", "empty")
        self.assertIsInstance(got, bytes)
        self.assertEqual(got, b"")
        self.assertIsNone(self.store.get("main", "missing"))

        # None value deletes.
        self.store.apply("main", {"empty": None})
        self.assertIsNone(self.store.get("main", "empty"))

        # The DELETE sentinel deletes too; empty bytes can be rewritten.
        self.store.apply("main", {"empty": b"x"})
        self.assertEqual(self.store.get("main", "empty"), b"x")
        self.store.apply("main", {"empty": ra.DELETE})
        self.assertIsNone(self.store.get("main", "empty"))
        self.store.apply("main", {"empty": b""})
        self.assertEqual(self.store.get("main", "empty"), b"")

    def test_changes_as_pairs_iterable(self) -> None:
        self.store.apply("main", [("k1", b"v1"), ("k2", None)])
        self.assertEqual(self.store.get("main", "k1"), b"v1")
        self.assertIsNone(self.store.get("main", "k2"))

    def test_batch_is_atomic_on_bad_value(self) -> None:
        self.store.apply("main", {"keep": b"yes"})
        with self.assertRaises(TypeError):
            self.store.apply("main", {"good": b"ok", "bad": 12345})
        self.assertIsNone(self.store.get("main", "good"))
        self.assertEqual(self.store.get("main", "keep"), b"yes")

    def test_unknown_branch_raises_keyerror(self) -> None:
        with self.assertRaises(KeyError):
            self.store.get("ghost", "x")
        with self.assertRaises(KeyError):
            self.store.apply("ghost", {"x": b"y"})
        with self.assertRaises(KeyError):
            self.store.fork("ghost", "child")
        with self.assertRaises(KeyError):
            self.store.drop("ghost")
        with self.assertRaises(KeyError):
            self.store.open_branch("ghost")

    def test_fork_isolates_parent_and_siblings(self) -> None:
        self.store.apply("main", {
            "shared": b"orig",
            "main-only": b"m",
        })
        self.store.fork("main", "a")
        self.store.fork("main", "b")

        # Forks see the parent's current content.
        self.assertEqual(self.store.get("a", "shared"), b"orig")
        self.assertEqual(self.store.get("b", "shared"), b"orig")

        # Parent write after fork does not reach branches.
        self.store.apply("main", {"shared": b"main-new", "main-only": b"m2"})
        self.assertEqual(self.store.get("main", "shared"), b"main-new")
        self.assertEqual(self.store.get("a", "shared"), b"orig")
        self.assertEqual(self.store.get("b", "shared"), b"orig")
        self.assertEqual(self.store.get("a", "main-only"), b"m")

        # Branch writes stay private; siblings do not see them.
        self.store.apply("a", {"shared": b"a-new", "a-secret": b"A"})
        self.store.apply("b", {"shared": b"b-new", "b-secret": b"B"})
        self.assertEqual(self.store.get("a", "shared"), b"a-new")
        self.assertEqual(self.store.get("b", "shared"), b"b-new")
        self.assertEqual(self.store.get("main", "shared"), b"main-new")
        self.assertIsNone(self.store.get("b", "a-secret"))
        self.assertIsNone(self.store.get("a", "b-secret"))
        self.assertIsNone(self.store.get("main", "a-secret"))

    def test_parent_delete_does_not_take_branch_original(self) -> None:
        self.store.apply("main", {"keep": b"original"})
        self.store.fork("main", "a")
        self.store.apply("main", {"keep": None})
        self.assertIsNone(self.store.get("main", "keep"))
        self.assertEqual(self.store.get("a", "keep"), b"original")
        self.store.compact()
        self.assertEqual(self.store.get("a", "keep"), b"original")

    def test_fork_duplicate_name_value_error_and_no_side_effects(self) -> None:
        self.store.fork("main", "dup")
        before = self.store.branches()
        with self.assertRaises(ValueError):
            self.store.fork("main", "dup")
        self.assertEqual(self.store.branches(), before)
        # The rejected fork must not have altered the parent anchor chain.
        self.store.apply("main", {"x": b"1"})
        h = self.store.open_branch("dup")
        self.assertIsNone(h.get("x"))
        # Forking an existing main name is also a duplicate rejection.
        with self.assertRaises(ValueError):
            self.store.fork("main", "main")

    def test_handle_cross_calls_and_invalidation_after_drop(self) -> None:
        self.store.fork("main", "a")
        h = self.store.open_branch("a")
        self.assertEqual(h.name, "a")
        h.apply({"k": b"v"})
        self.assertEqual(h.get("k"), b"v")
        # Handle keeps working across calls.
        h.apply({"k2": b"v2"})
        self.assertEqual(h.get("k2"), b"v2")

        self.store.drop("a")
        with self.assertRaises(KeyError):
            h.get("k")
        with self.assertRaises(KeyError):
            h.apply({"z": b"z"})
        with self.assertRaises(KeyError):
            self.store.open_branch("a")

    def test_name_reuse_generation_isolation(self) -> None:
        self.store.apply("main", {"seed": b"main-seed"})
        self.store.fork("main", "reuse")
        old = self.store.open_branch("reuse")
        old.apply({"old-only": b"old"})
        self.assertEqual(old.get("old-only"), b"old")
        old.close()

        self.store.drop("reuse")
        self.store.fork("main", "reuse")  # same name, new generation
        new = self.store.open_branch("reuse")
        # New branch starts from current main: no old branch private data.
        self.assertIsNone(new.get("old-only"))
        self.assertEqual(new.get("seed"), b"main-seed")
        new.apply({"new-only": b"new"})
        self.assertEqual(new.get("new-only"), b"new")

        # The stale instance from the first generation must never touch the
        # new branch, even though the name is identical.
        with self.assertRaises(KeyError):
            old.get("old-only")
        with self.assertRaises(KeyError):
            old.apply({"hijack": b"x"})
        self.assertIsNone(new.get("hijack"))

    def test_drop_intermediate_branch_keeps_child_working(self) -> None:
        self.store.apply("main", {"base": b"base-v1"})
        self.store.fork("main", "mid")
        mid = self.store.open_branch("mid")
        mid.apply({"mid-key": b"mid-value", "base": b"mid-base"})
        self.assertEqual(mid.get("base"), b"mid-base")

        self.store.fork("mid", "child")
        child = self.store.open_branch("child")
        # Child sees the intermediate branch's current state at fork time.
        self.assertEqual(child.get("base"), b"mid-base")
        self.assertEqual(child.get("mid-key"), b"mid-value")

        # Delete the intermediate branch; the child must remain fully usable.
        self.store.drop("mid")
        self.assertNotIn("mid", self.store.branches())
        self.assertEqual(child.get("base"), b"mid-base")
        self.assertEqual(child.get("mid-key"), b"mid-value")
        child.apply({"child-key": b"child-value"})
        self.assertEqual(child.get("child-key"), b"child-value")
        self.assertEqual(child.get("base"), b"mid-base")

        # Compaction must not collect layers still referenced by the child.
        stats = self.store.compact()
        self.assertGreaterEqual(stats["blobs_deleted"], 0)
        self.assertEqual(child.get("base"), b"mid-base")
        self.assertEqual(child.get("mid-key"), b"mid-value")
        self.assertEqual(child.get("child-key"), b"child-value")

        self.store.drop("child")
        with self.assertRaises(KeyError):
            child.get("child-key")

    def test_fork_returns_usable_handle(self) -> None:
        h = self.store.fork("main", "via-return")
        try:
            h.apply({"q": b"r"})
            self.assertEqual(h.get("q"), b"r")
        finally:
            h.close()
        self.assertIn("via-return", self.store.branches())

    def test_fork_from_handle_and_stale_handle_rejected(self) -> None:
        self.store.apply("main", {"seed": b"v"})
        parent_h = self.store.open_branch("main")
        child = self.store.fork(parent_h, "from-handle")
        self.assertEqual(child.get("seed"), b"v")
        child.close()
        parent_h.close()

        old = self.store.open_branch("from-handle")
        self.store.drop("from-handle")
        with self.assertRaises(KeyError):
            self.store.fork(old, "should-not-exist")
        self.assertNotIn("should-not-exist", self.store.branches())

    def test_persistence_reopen(self) -> None:
        self.store.apply("main", {
            "persist": b"bytes",
            "empty": b"",
        })
        self.store.fork("main", "p")
        self.store.apply("p", {"persist": b"branch-bytes"})
        self.store.close()
        self.store = ra.open_store(self.path)
        self.assertEqual(self.store.branches(), ["main", "p"])
        self.assertEqual(self.store.get("main", "persist"), b"bytes")
        self.assertEqual(self.store.get("main", "empty"), b"")
        self.assertEqual(self.store.get("p", "persist"), b"branch-bytes")
        h = self.store.open_branch("p")
        h.apply({"after-reopen": b"ok"})
        self.assertEqual(h.get("after-reopen"), b"ok")
        h.close()

    def test_compact_is_idempotent_and_keeps_everything(self) -> None:
        for i in range(500):
            self.store.apply("main", {f"k{i}": f"v{i}".encode()})
        self.store.fork("main", "a")
        self.store.apply("a", {f"k{i}": b"A" for i in range(0, 500, 2)})
        self.store.apply("main", {f"k{i}": None for i in range(0, 500, 3)})
        self.store.compact()
        self.store.compact()
        for i in range(500):
            mv = self.store.get("main", f"k{i}")
            if i % 3 == 0:
                self.assertIsNone(mv, i)
            else:
                self.assertEqual(mv, f"v{i}".encode(), i)
            av = self.store.get("a", f"k{i}")
            if i % 2 == 0:
                self.assertEqual(av, b"A", i)
            elif i % 3 == 0:
                # Fork happened before main deleted k{i}; branch keeps v{i}.
                self.assertEqual(av, f"v{i}".encode(), i)
            else:
                self.assertEqual(av, f"v{i}".encode(), i)

    def test_store_context_manager_closes(self) -> None:
        with ra.open_store(self.path / "sub") as s:
            s.apply("main", {"x": b"y"})
            self.assertEqual(s.get("main", "x"), b"y")
        with self.assertRaises(RuntimeError):
            s.branches()

    def test_open_store_accepts_path_string(self) -> None:
        p = str(self.path / "string-path")
        s = ra.open_store(p)
        try:
            self.assertEqual(s.branches(), ["main"])
            s.apply("main", {"a": b"b"})
            self.assertEqual(s.get("main", "a"), b"b")
        finally:
            s.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
