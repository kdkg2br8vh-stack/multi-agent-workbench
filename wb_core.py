# -*- coding: utf-8 -*-
"""Backward-compatibility shim for workbench.core & workbench.models."""
from workbench.config import *  # noqa: F401,F403
from workbench.core import Core  # noqa: F401
from workbench.models import *  # noqa: F401,F403
from workbench.adapters import now_iso, parse_receipt  # noqa: F401
