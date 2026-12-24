# -*- coding: utf-8 -*-
"""Backward-compatibility entrypoint shim for workbench.server.gateway."""
import sys
from workbench.server.gateway import *  # noqa: F401,F403
from workbench.server.gateway import main

if __name__ == "__main__":
    sys.exit(main())
