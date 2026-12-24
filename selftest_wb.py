# -*- coding: utf-8 -*-
"""Backward-compatibility test runner shim delegating to tests.runner."""
import sys
from tests.runner import TESTS, main  # noqa: F401

if __name__ == "__main__":
    sys.exit(main())
