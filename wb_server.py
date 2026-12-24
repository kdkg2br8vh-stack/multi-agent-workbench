# -*- coding: utf-8 -*-
"""Backward-compatibility entrypoint shim for workbench.server.http_server."""
import sys
from workbench.server.http_server import *  # noqa: F401,F403
from workbench.server.http_server import main

if __name__ == "__main__":
    sys.exit(main())
