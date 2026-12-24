# -*- coding: utf-8 -*-
"""Backward-compatibility shim for workbench.adapters.dsh_transcript."""
from workbench.adapters.dsh_transcript import *  # noqa: F401,F403
if __name__ == "__main__":
    import sys
    sys.exit(main())
