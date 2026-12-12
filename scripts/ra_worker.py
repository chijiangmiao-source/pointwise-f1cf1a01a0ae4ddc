#!/usr/bin/env python3
"""Standalone worker for rehearsal_assets multi-process and crash checks.

Modes:
  stress  <store> <branch> <prefix> <rounds> <batch> [delete-name ...]
  crash-apply   <store> <branch> <prefix> <count>
  crash-fork    <store> <parent> <name>
  crash-drop    <store> <name>
  crash-compact <store>

The script inserts the repository root on sys.path so it can be launched by
absolute path without PYTHONPATH.
"""

from __future__ import annotations

import os
import struct
import sys
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

import rehearsal_assets as ra  # noqa: E402


def _payload(seed: int, size: int = 256) -> bytes:
    # Deterministic, distinct payload of exactly *size* bytes.
    block = (
        b"ra-worker-"
        + struct.pack("<Q", seed & 0xFFFFFFFFFFFFFFFF)
        + b"-"
    )
    out = (block * (size // len(block) + 1))[:size]
    return out


def cmd_stress(argv: list[str]) -> int:
    store_path, branch, prefix = argv[0], argv[1], argv[2]
    rounds = int(argv[3])
    batch = int(argv[4])
    delete_names = argv[5:]

    store = ra.open_store(store_path)
    try:
        handle = store.open_branch(branch)
        for r in range(rounds):
            changes = {}
            for j in range(batch):
                idx = r * batch + j
                changes[f"{prefix}_{r:05d}_{j:04d}"] = _payload(
                    10_000_000 + idx
                )
            n = handle.apply(changes)
            assert n == batch, (n, batch)
            # Point-check the first and last entry of this batch.
            first = f"{prefix}_{r:05d}_0000"
            last = f"{prefix}_{r:05d}_{batch - 1:04d}"
            assert handle.get(first) == _payload(10_000_000 + r * batch), first
            assert handle.get(last) == _payload(
                10_000_000 + r * batch + batch - 1
            ), last
        for name in delete_names:
            store.apply("main", {name: ra.DELETE})
            assert store.get("main", name) is None
        print(f"STRESS_OK branch={branch} writes={rounds * batch}", flush=True)
        return 0
    finally:
        store.close()


def cmd_crash_apply(argv: list[str]) -> int:
    store_path, branch, prefix = argv[0], argv[1], argv[2]
    count = int(argv[3])
    store = ra.open_store(store_path)
    try:
        changes = {
            f"{prefix}_{i:06d}": _payload(20_000_000 + i, size=512)
            for i in range(count)
        }
        store.apply(branch, changes)
        print("CRASH_APPLY_COMMITTED", count, flush=True)
        return 0
    finally:
        store.close()


def cmd_crash_fork(argv: list[str]) -> int:
    store_path, parent, name = argv[0], argv[1], argv[2]
    store = ra.open_store(store_path)
    try:
        h = store.fork(parent, name)
        # Touch the handle so the call chain is visibly confirmed.
        assert h.name == name
        print("CRASH_FORK_COMMITTED", name, flush=True)
        return 0
    finally:
        store.close()


def cmd_crash_drop(argv: list[str]) -> int:
    store_path, name = argv[0], argv[1]
    store = ra.open_store(store_path)
    try:
        store.drop(name)
        print("CRASH_DROP_COMMITTED", name, flush=True)
        return 0
    finally:
        store.close()


def cmd_crash_compact(argv: list[str]) -> int:
    store_path = argv[0]
    store = ra.open_store(store_path)
    try:
        stats = store.compact()
        print("CRASH_COMPACT_COMMITTED", stats, flush=True)
        return 0
    finally:
        store.close()


def main(argv: list[str]) -> int:
    if not argv:
        print(__doc__, file=sys.stderr)
        return 2
    mode, rest = argv[0], argv[1:]
    handlers = {
        "stress": cmd_stress,
        "crash-apply": cmd_crash_apply,
        "crash-fork": cmd_crash_fork,
        "crash-drop": cmd_crash_drop,
        "crash-compact": cmd_crash_compact,
    }
    handler = handlers.get(mode)
    if handler is None:
        print(f"unknown mode {mode!r}", file=sys.stderr)
        return 2
    # Give a parent orchestrator a small scheduling window only when asked;
    # normally operations run immediately so external kill timing is honest.
    if os.environ.get("RA_WORKER_DELAY"):
        time.sleep(float(os.environ["RA_WORKER_DELAY"]))
    return handler(rest)


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
