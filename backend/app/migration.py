"""迁移能力的便捷导入接缝。

核心实现位于 :mod:`app.queue.migration` 与 :mod:`app.queue_migration`（CLI）。
本模块仅做重导出，方便以 ``app.migration`` 名称导入的调用方/测试。
"""
from __future__ import annotations

from app.queue.migration import (
    backup_database,
    list_backups,
    migrate_database,
    migration_status,
    rollback_database,
    sync_from_legacy,
    verify_migration,
)
from app.queue.versions import (
    VERSION_AUTO,
    VERSION_HISTORY,
    VERSION_LEGACY,
    configured_version,
    detect_version,
    resolve_version,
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
]


def main(argv=None) -> int:  # 允许 ``python -m app.migration`` 风格调用
    from app.queue_migration import main as _cli_main

    return _cli_main(argv)


if __name__ == "__main__":
    import sys

    raise SystemExit(main(sys.argv[1:]))
