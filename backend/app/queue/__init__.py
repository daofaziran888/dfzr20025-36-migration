"""版本化队列存储：v1 单表原存储版本 + v2 历史领取版本。

公共入口：
- :func:`get_queue` 按环境选择存储版本并返回统一队列门面；
- :class:`LegacyQueue` / :class:`HistoryQueue` 两个具体后端；
- :mod:`app.queue.migration` 提供迁移、对账、校验与回滚。
"""
from __future__ import annotations

from app.queue.facade import QueueFacade, get_queue
from app.queue.history import HistoryQueue
from app.queue.legacy import LegacyQueue
from app.queue import migration
from app.queue.versions import (
    ENV_DB,
    ENV_QUEUE_VERSION,
    ENV_STORE_VERSION,
    LEASE_TTL_SECONDS,
    VERSION_AUTO,
    VERSION_HISTORY,
    VERSION_LEGACY,
    configured_version,
    detect_version,
    dispatch_db_path,
    handover_db_path,
    legacy_db_path,
    normalize_version,
    resolve_version,
)

__all__ = [
    "QueueFacade",
    "get_queue",
    "HistoryQueue",
    "LegacyQueue",
    "migration",
    "VERSION_AUTO",
    "VERSION_HISTORY",
    "VERSION_LEGACY",
    "LEASE_TTL_SECONDS",
    "ENV_DB",
    "ENV_QUEUE_VERSION",
    "ENV_STORE_VERSION",
    "configured_version",
    "detect_version",
    "dispatch_db_path",
    "handover_db_path",
    "legacy_db_path",
    "normalize_version",
    "resolve_version",
]
