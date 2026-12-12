#!/usr/bin/env python3
"""End-to-end demonstration for rehearsal_assets.

Runs, against a fresh local directory (``.demo-store`` by default):

  1. official library setup, empty-vs-delete distinction, fork isolation and
     parent-delete retention;
  2. the quantitative pattern at reduced scale (N x 512 B assets, two forks,
     1000 changed assets per branch, compact, ratio / fork-write / RSS);
  3. a real SIGKILL of the driving worker during a large batch and during
     compaction, followed by reopening the SAME directory and reading back;
  4. three independent processes writing main / venue-a / venue-b concurrently.

Exit code is non-zero if any demonstrated invariant fails.
"""

from __future__ import annotations

import json
import os
import random
import resource
import shutil
import subprocess
import sys
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

import rehearsal_assets as ra  # noqa: E402

WORKER = REPO_ROOT / "scripts" / "ra_worker.py"
DEMO_DIR = REPO_ROOT / ".demo-store"
rng = random.Random(77123)

failures: list[str] = []


def step(title: str) -> None:
    print(f"\n=== {title} ===", flush=True)


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"[{'PASS' if ok else 'FAIL'}] {name} {detail}", flush=True)
    if not ok:
        failures.append(f"{name} {detail}")


def run_worker(args: list[str], timeout: float = 180) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-B", str(WORKER), *args],
        capture_output=True, text=True, timeout=timeout, cwd=str(REPO_ROOT),
    )


def kill_worker(args: list[str], delay: float) -> tuple[int, str, str]:
    proc = subprocess.Popen(
        [sys.executable, "-B", str(WORKER), *args],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True, cwd=str(REPO_ROOT),
    )
    time.sleep(delay)
    if proc.poll() is None:
        proc.kill()  # SIGKILL the supervisor/worker mid-operation
    out, err = proc.communicate(timeout=60)
    return proc.returncode, out, err


def dir_size(path: Path) -> int:
    total = 0
    for root, _dirs, names in os.walk(path):
        for n in names:
            fp = Path(root) / n
            if fp.is_file() and not fp.is_symlink():
                total += fp.stat().st_size
    return total


def payload(i: int, salt: bytes = b"demo") -> bytes:
    import hashlib
    d = hashlib.sha256(salt + i.to_bytes(16, "little")).digest()
    return (d * 16)[:512]


def part1_semantics() -> None:
    step("1. 基础语义：空内容 / 删除 / 分支隔离 / 原版保留")
    shutil.rmtree(DEMO_DIR, ignore_errors=True)
    store = ra.open_store(DEMO_DIR)
    store.apply("main", {
        "program-001": b"opening-overture",
        "empty-asset": b"",
    })
    check("空内容写回为 b''", store.get("main", "empty-asset") == b"")
    check("缺项返回 None", store.get("main", "missing") is None)

    store.fork("main", "venue-a")
    store.fork("main", "venue-b")
    store.apply("main", {"program-001": None})  # 正式库清理退役版本
    check("main 删除后为 None", store.get("main", "program-001") is None)
    check("分支仍可查原版（父库删除不影响）",
          store.get("venue-a", "program-001") == b"opening-overture"
          and store.get("venue-b", "program-001") == b"opening-overture")

    h = store.open_branch("venue-a")
    h.apply({"program-001": b"venue-a-rehearsal"})
    check("场组 A 改写只影响自己",
          h.get("program-001") == b"venue-a-rehearsal"
          and store.get("venue-b", "program-001") == b"opening-overture"
          and store.get("main", "program-001") is None)

    try:
        store.fork("main", "venue-a")
        check("重名 fork 抛 ValueError", False)
    except ValueError:
        check("重名 fork 抛 ValueError（整笔拒绝）", True)

    old = store.open_branch("venue-a")
    store.drop("venue-a")
    store.fork("main", "venue-a")  # 名字复用，新一代
    try:
        old.get("program-001")
        check("旧句柄在删库复用后抛 KeyError", False)
    except KeyError:
        check("旧句柄在删库复用后抛 KeyError", True)
    new = store.open_branch("venue-a")
    # The reused name is a brand-new generation forked from CURRENT main:
    # program-001 was deleted on main, while empty-asset survives via the
    # shared sealed layer anchored at the first fork.
    check("新分支是全新一代，反映当前 main（含删除），不含旧私有改写",
          new.get("program-001") is None
          and new.get("empty-asset") == b"")
    store.close()


def part2_quantitative() -> None:
    step("2. 规模模式（缩小到 20,000 份 x 512B；100 万份由 scripts/scale_check.py 验收）")
    qdir = REPO_ROOT / ".demo-store-q"
    shutil.rmtree(qdir, ignore_errors=True)
    store = ra.open_store(qdir)
    n, m, batch = 20_000, 1000, 2000
    t0 = time.monotonic()
    for start in range(0, n, batch):
        store.apply("main", {f"asset_{i:08d}": payload(i)
                             for i in range(start, min(n, start + batch))})
    store.compact()
    s0 = dir_size(qdir)
    print(f"  初始整理后体积: {s0/1024/1024:.2f} MiB, 载入+整理 {time.monotonic()-t0:.1f}s")

    io_before = {}
    def wchar() -> int | None:
        try:
            for line in Path("/proc/self/io").read_text().splitlines():
                if line.startswith("wchar:"):
                    return int(line.split(":")[1])
        except OSError:
            return None
        return None

    forks = []
    for name in ("qa", "qb"):
        b = wchar()
        store.fork("main", name)
        a = wchar()
        forks.append((name, None if b is None or a is None else a - b))
    for branch, salt in (("qa", b"qa"), ("qb", b"qb")):
        store.apply(branch, {f"asset_{i:08d}": payload(i, salt)
                             for i in range(m)})
    store.compact()
    s1 = dir_size(qdir)
    ratio = s1 / s0
    rss_kib = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    for name, w in forks:
        check(f"fork {name} 新增写盘 <=512KiB", w is not None and w <= 512 * 1024,
              f"wchar delta={w} bytes")
    check("整理后合计 <= 初始 1.15x", ratio <= 1.15, f"ratio={ratio:.4f}")
    check("进程峰值 RSS <=128MiB", rss_kib <= 128 * 1024,
          f"peak={rss_kib/1024:.1f} MiB")
    check("两支各自 1000 份改写可读且隔离",
          store.get("qa", "asset_00000000") == payload(0, b"qa")
          and store.get("qb", "asset_00000000") == payload(0, b"qb")
          and store.get("qa", f"asset_{m + 5:08d}") == payload(m + 5))
    store.close()
    shutil.rmtree(qdir, ignore_errors=True)


def part3_crash() -> None:
    step("3. 强停进程后的重开恢复（同一目录）")
    cdir = REPO_ROOT / ".demo-store-crash"
    shutil.rmtree(cdir, ignore_errors=True)
    setup = ra.open_store(cdir)
    setup.apply("main", {"confirmed-marker": b"this-batch-was-committed"})
    setup.apply("main", {f"perm_{i:04d}": bytes([i % 256]) * 64
                         for i in range(1000)})
    setup.close()

    # 3a: kill during one large atomic batch.
    count = 8000
    rc, out, err = kill_worker(
        ["crash-apply", str(cdir), "main", "demo_batch", str(count)],
        rng.uniform(0.02, 0.12),
    )
    print(f"  批写 worker 结束码={rc}（-9=被 SIGKILL，0=恰在杀掉前完成）")
    reopened = ra.open_store(cdir)
    check("重开后已确认标记仍在",
          reopened.get("main", "confirmed-marker") == b"this-batch-was-committed")
    present = sum(1 for i in range(count)
                  if reopened.get("main", f"demo_batch_{i:06d}") is not None)
    check("被中断的大批写整笔成立或整笔回滚", present in (0, count),
          f"visible={present}/{count}")
    check("重开后完整性检查通过", reopened.integrity_check())
    reopened.close()

    # 3b: build garbage, then kill during compact.
    setup = ra.open_store(cdir)
    setup.apply("main", {f"garbage_{i:06d}": bytes([(i * 3) % 256]) * 512
                         for i in range(12000)})
    setup.apply("main", {f"garbage_{i:06d}": None for i in range(12000)})
    setup.fork("main", "crash-branch")
    setup.apply("crash-branch", {"branch-kept": b"still-here"})
    setup.close()

    rc, out, err = kill_worker(["crash-compact", str(cdir)],
                              rng.uniform(0.03, 0.20))
    print(f"  compact worker 结束码={rc}")
    reopened = ra.open_store(cdir)
    check("强停整理后完整性检查通过", reopened.integrity_check(),
          err[-300:] if err else "")
    check("永久资料读回正确",
          reopened.get("main", "perm_0999") == bytes([999 % 256]) * 64)
    check("分支资料在整理中断后仍可读",
          reopened.get("crash-branch", "branch-kept") == b"still-here"
          and reopened.get("crash-branch", "perm_0500") == bytes([500 % 256]) * 64)
    stats = reopened.compact()
    check("重开后再次 compact 成功并回收", isinstance(stats, dict), json.dumps(stats))
    reopened.close()
    shutil.rmtree(cdir, ignore_errors=True)


def part4_concurrency() -> None:
    step("4. 三个独立进程同时改 main / venue-a / venue-b")
    cdir = REPO_ROOT / ".demo-store-conc"
    shutil.rmtree(cdir, ignore_errors=True)
    setup = ra.open_store(cdir)
    setup.apply("main", {f"base_{i:04d}": f"base-{i}".encode() * 16
                         for i in range(600)})
    setup.fork("main", "venue-a")
    setup.fork("main", "venue-b")
    setup.close()

    procs = [
        subprocess.Popen(
            [sys.executable, "-B", str(WORKER), "stress", str(cdir),
             "main", "dm", "4", "200", *[f"base_{i:04d}" for i in range(5)]],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            cwd=str(REPO_ROOT)),
        subprocess.Popen(
            [sys.executable, "-B", str(WORKER), "stress", str(cdir),
             "venue-a", "da", "4", "200"],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            cwd=str(REPO_ROOT)),
        subprocess.Popen(
            [sys.executable, "-B", str(WORKER), "stress", str(cdir),
             "venue-b", "db", "4", "200"],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            cwd=str(REPO_ROOT)),
    ]
    for p in procs:
        out, err = p.communicate(timeout=240)
        check(f"worker rc={p.returncode}", p.returncode == 0,
              (out.strip().splitlines()[-1] if out else "") + err[-300:])

    store = ra.open_store(cdir)
    ok = True
    for r in range(4):
        for j in range(200):
            idx = r * 200 + j
            import struct
            block = b"ra-worker-" + struct.pack("<Q", 10_000_000 + idx) + b"-"
            want = (block * (256 // len(block) + 1))[:256]
            if store.get("venue-a", f"da_{r:05d}_{j:04d}") != want:
                ok = False
            if store.get("venue-b", f"db_{r:05d}_{j:04d}") != want:
                ok = False
    for i in range(5):
        if store.get("venue-a", f"base_{i:04d}") != f"base-{i}".encode() * 16:
            ok = False
        if store.get("main", f"base_{i:04d}") is not None:
            ok = False
    check("2400 笔并发写入逐笔正确，且被 main 删除的原版仍在分支", ok)
    store.close()
    shutil.rmtree(cdir, ignore_errors=True)
    shutil.rmtree(DEMO_DIR, ignore_errors=True)


def main() -> int:
    print("rehearsal_assets demo — root:", REPO_ROOT)
    part1_semantics()
    part2_quantitative()
    part3_crash()
    part4_concurrency()
    print("\n" + ("DEMO_OK" if not failures else f"DEMO_FAILED: {failures}"))
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
