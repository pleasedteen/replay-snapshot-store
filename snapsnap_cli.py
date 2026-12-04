#!/usr/bin/env python3
"""Isolated CLI launcher used by the test-suite.

``python -I`` intentionally ignores ``PYTHONPATH``, so tests drive the CLI
through this thin wrapper, which inserts the repository root before
importing.  It passes through every argument unchanged.
"""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from snapsnap.cli import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
