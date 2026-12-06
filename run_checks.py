#!/usr/bin/env python3
"""One-command automated verification entry point.

Runs the whole snapsnap test-suite with the local, self-contained fixtures
under ``tests/`` and prints a readable summary plus the wall-clock time.
No third-party packages and no network access are required::

    python3 run_checks.py            # all tests
    python3 run_checks.py -v         # verbose
    python3 run_checks.py tests.test_core   # a single module

Exit status is non-zero when any test fails.  The target budget is 80
seconds excluding dependency installation (there are no dependencies).
"""

from __future__ import annotations

import sys
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def main() -> int:
    args = sys.argv[1:]
    verbosity = 2 if "-v" in args else 1
    modules = [a for a in args if not a.startswith("-")] or [
        "tests.test_core",
        "tests.test_gc",
        "tests.test_read_views",
        "tests.test_rebuild",
        "tests.test_rebuild_linearity",
        "tests.test_concurrency",
        "tests.test_read_concurrency",
        "tests.test_cli",
    ]

    print("=" * 72)
    print("snapsnap automated verification")
    print(f"python: {sys.version.split()[0]}  root: {ROOT}")
    print("=" * 72)
    started = time.perf_counter()
    suite = unittest.defaultTestLoader.loadTestsFromNames(modules)
    result = unittest.TextTestRunner(verbosity=verbosity, buffer=True).run(suite)
    elapsed = time.perf_counter() - started

    print("-" * 72)
    print(
        f"ran {result.testsRun} tests in {elapsed:.1f}s | "
        f"failures={len(result.failures)} errors={len(result.errors)} "
        f"skipped={len(result.skipped)}"
    )
    if result.wasSuccessful():
        print("RESULT: PASS - all checks succeeded")
        return 0
    print("RESULT: FAIL")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
