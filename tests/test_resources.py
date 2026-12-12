"""Quantitative invariant checks via scripts/scale_check.py (small profile).

The full 1,000,000-asset acceptance run is scripts/scale_check.py; this test runs
the same measurement harness at a reduced size so ``verify`` stays fast while
still asserting the 512 KiB fork-write, 128 MiB RSS and 1.15x ratio gates
against the real implementation.
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
SCALE = REPO_ROOT / "scripts" / "scale_check.py"


class ResourceTest(unittest.TestCase):
    def test_small_scale_resource_gates(self) -> None:
        with tempfile.TemporaryDirectory(prefix="ra-res-") as tmp:
            store_dir = Path(tmp) / "scale"
            proc = subprocess.run(
                [
                    sys.executable, "-B", str(SCALE),
                    "--path", str(store_dir),
                    "--assets", "20000",
                    "--branch-changes", "200",
                    "--batch", "2000",
                ],
                capture_output=True, text=True, timeout=420, cwd=str(REPO_ROOT),
            )
            self.assertEqual(
                proc.returncode, 0,
                f"scale check failed\nSTDOUT:\n{proc.stdout[-4000:]}\n"
                f"STDERR:\n{proc.stderr[-4000:]}",
            )
            report_line = next(
                (line for line in proc.stdout.splitlines()
                 if line.startswith("RA_REPORT ")),
                None,
            )
            self.assertIsNotNone(report_line, proc.stdout[-2000:])
            report = json.loads(report_line[len("RA_REPORT "):])

            for check in report["checks"]:
                self.assertTrue(check["ok"], f"{check['name']}: {check['detail']}")

            for fork in report["forks"]:
                self.assertIsNotNone(fork["write_syscall_bytes"])
                self.assertLessEqual(
                    fork["write_syscall_bytes"], 512 * 1024,
                    f"fork {fork['branch']} wrote "
                    f"{fork['write_syscall_bytes']} bytes",
                )
            # VmHWM is the reliable post-exec peak RSS of the subprocess;
            # fall back to the ru_maxrss field when /proc is unavailable.
            rss_kib = report.get("rss_vmhwm_kib") or report["rss_peak_kib"]
            self.assertLessEqual(rss_kib, 128 * 1024)
            self.assertLessEqual(report["final_compact"]["ratio_vs_initial"], 1.15)


if __name__ == "__main__":
    unittest.main(verbosity=2)
