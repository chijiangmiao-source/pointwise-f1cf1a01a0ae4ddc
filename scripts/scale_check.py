#!/usr/bin/env python3
"""Full-scale resource and size validation for rehearsal_assets.

Builds N independent ~512-byte assets in ``main``, compacts, forks two
rehearsal branches, changes M assets in each, compacts again and checks:

  * every fork's write(2) byte count (measured via /proc/self/io ``wchar``
    around the call) is <= 512 KiB;
  * peak RSS of this process is <= 128 MiB;
  * total store size after the second compact is <= 1.15x the size after the
    initial compact;
  * content semantics and parent-delete retention survive compaction.

Prints a human report and a machine-readable ``RA_REPORT {...}`` line.

Usage: python3 -B scripts/scale_check.py [--path DIR] [--assets N]
       [--branch-changes M] [--batch B]
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import resource
import shutil
import sys
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

import rehearsal_assets as ra  # noqa: E402

FORK_WRITE_LIMIT = 512 * 1024
RSS_LIMIT_KIB = 128 * 1024
SIZE_RATIO_LIMIT = 1.15


def payload(i: int, salt: bytes = b"main", size: int = 512) -> bytes:
    digest = hashlib.sha256(salt + i.to_bytes(16, "little")).digest()
    return (digest * ((size // len(digest)) + 1))[:size]


def dir_bytes(path: Path) -> tuple[int, int]:
    total = 0
    files = 0
    for root, _dirs, names in os.walk(path):
        for name in names:
            fp = os.path.join(root, name)
            try:
                st = os.lstat(fp)
            except FileNotFoundError:
                continue
            if os.path.isfile(fp):
                total += st.st_size
                files += 1
    return total, files


def read_wchar() -> int | None:
    try:
        for line in Path("/proc/self/io").read_text().splitlines():
            if line.startswith("wchar:"):
                return int(line.split(":", 1)[1].strip())
    except OSError:
        return None
    return None


def read_vmhwm_kib() -> int | None:
    """True process resident-set high-water mark (KiB).

    Unlike ``resource.getrusage(RUSAGE_SELF).ru_maxrss`` (whose value is
    copied across fork and can stick to a forked/exec'd child from a heavy
    parent), /proc VmHWM reflects this address space after exec.
    """
    try:
        for line in Path("/proc/self/status").read_text().splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1])
    except OSError:
        return None
    return None


def fork_measured(store: ra.Store, parent: str, name: str) -> dict:
    before_io = read_wchar()
    before_size, before_files = dir_bytes(Path(store.path))
    t0 = time.monotonic()
    handle = store.fork(parent, name)
    elapsed = time.monotonic() - t0
    after_io = read_wchar()
    after_size, after_files = dir_bytes(Path(store.path))
    handle.close()
    return {
        "branch": name,
        "elapsed_s": round(elapsed, 4),
        "write_syscall_bytes": (
            None if before_io is None or after_io is None
            else after_io - before_io
        ),
        "dir_size_delta_bytes": after_size - before_size,
        "file_count_delta": after_files - before_files,
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--path", default=None)
    ap.add_argument("--assets", type=int, default=1_000_000)
    ap.add_argument("--branch-changes", type=int, default=1000)
    ap.add_argument("--batch", type=int, default=4000)
    args = ap.parse_args()

    own_dir = args.path is None
    root = Path(args.path) if args.path else Path(
        tempfile_mkdir()
    )
    root.mkdir(parents=True, exist_ok=True)

    report: dict = {"args": vars(args), "checks": []}

    def check(name: str, ok: bool, detail: str) -> None:
        report["checks"].append({"name": name, "ok": bool(ok), "detail": detail})
        print(f"[{'PASS' if ok else 'FAIL'}] {name}: {detail}", flush=True)

    t_start = time.monotonic()
    store = ra.open_store(str(root))

    # ---- initial bulk load of N independent ~512-byte assets -------------
    n = args.assets
    b = args.batch
    t0 = time.monotonic()
    for start in range(0, n, b):
        end = min(n, start + b)
        changes = {f"asset_{i:08d}": payload(i) for i in range(start, end)}
        store.apply("main", changes)
    load_s = time.monotonic() - t0
    print(f"loaded {n} assets in {load_s:.1f}s", flush=True)

    # Sanity spot reads while uncompacted.
    assert store.get("main", "asset_00000000") == payload(0)
    assert store.get("main", f"asset_{n - 1:08d}") == payload(n - 1)
    assert store.get("main", "does-not-exist") is None
    assert store.get("main", "empty") is None
    store.apply("main", {"empty": b""})
    assert store.get("main", "empty") == b""

    t0 = time.monotonic()
    store.compact()
    compact1_s = time.monotonic() - t0
    s0, files0 = dir_bytes(root)
    report["initial_compact"] = {
        "size_bytes": s0, "size_mib": round(s0 / 1024 / 1024, 2),
        "files": files0, "compact_s": round(compact1_s, 2),
        "load_s": round(load_s, 2),
    }
    print(f"initial compact: {s0} bytes ({s0/1024/1024:.1f} MiB), "
          f"{files0} files, {compact1_s:.1f}s", flush=True)

    # ---- forks with write accounting -------------------------------------
    fork_reports = []
    for name in ("venue-a", "venue-b"):
        fr = fork_measured(store, ra.MAIN_BRANCH, name)
        fork_reports.append(fr)
        wb = fr["write_syscall_bytes"]
        ok = wb is not None and wb <= FORK_WRITE_LIMIT
        check(
            f"fork-write-limit:{name}",
            ok,
            f"write() bytes during fork={wb} limit={FORK_WRITE_LIMIT} "
            f"dir_delta={fr['dir_size_delta_bytes']} "
            f"elapsed={fr['elapsed_s']}s",
        )
    report["forks"] = fork_reports

    # ---- each branch changes M assets -----------------------------------
    m = args.branch_changes
    for branch, salt in (("venue-a", b"branch-a"), ("venue-b", b"branch-b")):
        changes = {
            f"asset_{i:08d}": payload(i, salt=salt) for i in range(m)
        }
        store.apply(branch, changes)
    print(f"each branch changed {m} assets", flush=True)

    t0 = time.monotonic()
    store.compact()
    compact2_s = time.monotonic() - t0
    s1, files1 = dir_bytes(root)
    ratio = s1 / s0 if s0 else float("inf")
    report["final_compact"] = {
        "size_bytes": s1, "size_mib": round(s1 / 1024 / 1024, 2),
        "files": files1, "compact_s": round(compact2_s, 2),
        "ratio_vs_initial": round(ratio, 5),
    }
    check("size-ratio<=1.15", ratio <= SIZE_RATIO_LIMIT,
          f"S1/S0={ratio:.4f} ({s1} / {s0})")

    # ---- semantic isolation / retention after compaction -------------------
    check("branch-a-overwrite",
          store.get("venue-a", "asset_00000000") == payload(0, b"branch-a"),
          "venue-a sees its own new content")
    check("branch-b-overwrite",
          store.get("venue-b", "asset_00000000") == payload(0, b"branch-b"),
          "venue-b sees its own new content")
    check("sibling-isolation",
          store.get("venue-a", "asset_00000000")
          != store.get("venue-b", "asset_00000000"),
          "siblings differ")
    check("branch-inherited-untouched",
          store.get("venue-a", f"asset_{m + 123:08d}") == payload(m + 123),
          "branch sees untouched main original")

    # Parent deletes an asset that neither branch modified; branches must
    # still serve the original, including after another compact + reopen.
    victim = 500_000 if n > 500_000 else max(m + 10, n - 10)
    vname = f"asset_{victim:08d}"
    original = payload(victim)
    store.apply("main", {vname: ra.DELETE})
    check("main-delete-visible", store.get("main", vname) is None,
          "main no longer has deleted asset")
    check("branch-retains-after-parent-delete",
          store.get("venue-a", vname) == original
          and store.get("venue-b", vname) == original,
          "both branches still serve the inherited original")
    store.compact()
    check("branch-retains-after-recompact",
          store.get("venue-a", vname) == original
          and store.get("venue-b", vname) == original,
          "retention survives GC/compaction")

    # Reopen from the same directory and re-verify everything.
    store.close()
    store = ra.open_store(str(root))
    check("reopen-branches",
          set(store.branches()) == {"main", "venue-a", "venue-b"},
          f"branches={store.branches()}")
    check("reopen-branch-content",
          store.get("venue-a", "asset_00000000") == payload(0, b"branch-a")
          and store.get("venue-b", vname) == original
          and store.get("main", f"asset_{n - 1:08d}") == payload(n - 1),
          "all committed content survives reopen")
    check("integrity", store.integrity_check(), "PRAGMA integrity_check ok")

    rss_ru_kib = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    rss_vmhwm_kib = read_vmhwm_kib()
    rss_kib = rss_vmhwm_kib if rss_vmhwm_kib is not None else rss_ru_kib
    report["rss_ru_maxrss_kib"] = rss_ru_kib
    report["rss_vmhwm_kib"] = rss_vmhwm_kib
    report["rss_peak_kib"] = rss_kib
    report["rss_peak_mib"] = round(rss_kib / 1024, 2)
    check("rss<=128MiB", rss_kib <= RSS_LIMIT_KIB,
          f"peak RSS {rss_kib} KiB ({rss_kib / 1024:.1f} MiB) "
          f"[VmHWM={rss_vmhwm_kib}, ru_maxrss={rss_ru_kib}]")

    store.close()
    report["total_elapsed_s"] = round(time.monotonic() - t_start, 2)
    print("RA_REPORT " + json.dumps(report, sort_keys=True), flush=True)

    failed = [c for c in report["checks"] if not c["ok"]]
    if own_dir:
        shutil.rmtree(root, ignore_errors=True)
    return 1 if failed else 0


def tempfile_mkdir() -> str:
    import tempfile
    return tempfile.mkdtemp(prefix="ra-scale-")


if __name__ == "__main__":
    raise SystemExit(main())
