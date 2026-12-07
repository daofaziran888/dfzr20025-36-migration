"""派发队列迁移接缝：等价于 :mod:`app.migration`，命名更贴近业务。"""
from __future__ import annotations

from app.migration import (  # noqa: F401
    VERSION_AUTO,
    VERSION_HISTORY,
    VERSION_LEGACY,
    backup_database,
    configured_version,
    detect_version,
    list_backups,
    migrate_database,
    migration_status,
    resolve_version,
    rollback_database,
    sync_from_legacy,
    verify_migration,
    main,
)

__all__ = [
    "migrate_database",
    "sync_from_legacy",
    "rollback_database",
    "migration_status",
    "verify_migration",
    "backup_database",
    "list_backups",
    "VERSION_LEGACY",
    "VERSION_HISTORY",
    "VERSION_AUTO",
    "configured_version",
    "detect_version",
    "resolve_version",
    "main",
]
