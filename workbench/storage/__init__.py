# -*- coding: utf-8 -*-
"""workbench.storage —— Modern embedded storage stack (SQLite + FTS5 + LTX/Litestream + S3 + DuckDB)."""
from __future__ import annotations

from workbench.storage.analytics import DuckDbAnalytics
from workbench.storage.fts import FtsIndex
from workbench.storage.ltx import LtxManager, resolve_litestream_exe
from workbench.storage.s3_client import S3Client, S3Error

__all__ = [
    "DuckDbAnalytics",
    "FtsIndex",
    "LtxManager",
    "S3Client",
    "S3Error",
    "resolve_litestream_exe",
]
