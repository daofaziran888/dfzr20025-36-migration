"""队列存储迁移命令行入口。

用法（在 backend/ 目录下，使用项目虚拟环境）：

    # 核对当前环境库的版本、计数与备份（每个运行环境分别执行）
    .venv/bin/python -m app.queue_migration status --env production

    # 迁移 v1 deliveries 单表 -> v2 历史领取版本（自动备份，幂等可重跑）
    .venv/bin/python -m app.queue_migration migrate --env staging

    # 把旧库切换窗口内迟到的回执对账进 v2
    .venv/bin/python -m app.queue_migration reconcile --source runtime/dispatch.sqlite3

    # 出错时用迁移前备份恢复原存储版本
    .venv/bin/python -m app.queue_migration rollback

所有参数也可用环境变量 ``DISPATCH_DB`` / ``DISPATCH_QUEUE_VERSION`` 代替；
输出为 JSON，便于部署脚本与各环境核对。
"""
from __future__ import annotations

import argparse
import json
import sys
from typing import Any

from app.queue import migration


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m app.queue_migration",
        description="派发队列 v1 单表 -> v2 历史领取存储迁移工具",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--db", help="队列数据库路径（默认取 DISPATCH_DB 或 runtime/dispatch.sqlite3）")
    common.add_argument("--env", choices=["local", "staging", "production"], help="运行环境标签，分开核对")

    p_status = sub.add_parser("status", parents=[common], help="查看版本/计数/备份/迁移记录")
    p_status.set_defaults(func=lambda a: migration.migration_status(a.db, env=a.env))

    p_migrate = sub.add_parser("migrate", parents=[common], help="执行迁移（默认就地、自动备份）")
    p_migrate.add_argument("--source", help="v1 源库路径（默认同 --db/DISPATCH_DB）")
    p_migrate.add_argument("--target", help="v2 目标库路径（默认与源同库就地升级）")
    p_migrate.add_argument("--no-backup", action="store_true", help="跳过迁移前备份（不建议）")
    p_migrate.set_defaults(
        func=lambda a: migration.migrate_database(
            source=a.source or a.db,
            target=a.target,
            backup=not a.no_backup,
            env=a.env,
        )
    )

    p_reconcile = sub.add_parser("reconcile", parents=[common], help="把旧表最新状态对账进 v2")
    p_reconcile.add_argument("--source", help="v1 源库路径")
    p_reconcile.add_argument("--target", help="v2 目标库路径")
    p_reconcile.set_defaults(
        func=lambda a: migration.sync_from_legacy(
            source=a.source or a.db, target=a.target, env=a.env
        )
    )

    p_verify = sub.add_parser("verify", parents=[common], help="核对 v1/v2 任务、完成态与原 token 完整性")
    p_verify.add_argument("--source", help="v1 源库路径（默认同目标库）")
    p_verify.set_defaults(
        func=lambda a: migration.verify_migration(a.db, source=a.source)
    )

    p_rollback = sub.add_parser("rollback", parents=[common], help="用迁移前备份恢复原存储版本")
    p_rollback.add_argument("--backup", help="指定备份文件（默认 <db>.bak-v1 稳定备份）")
    p_rollback.set_defaults(
        func=lambda a: migration.rollback_database(db_path=a.db, backup_path=a.backup)
    )

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        result: dict[str, Any] = args.func(args)
    except Exception as exc:  # 命令行统一失败输出，便于部署阶段核对
        print(
            json.dumps(
                {"ok": False, "command": args.command, "error": f"{type(exc).__name__}: {exc}"},
                ensure_ascii=False,
                indent=2,
            )
        )
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2, default=str))
    if result.get("ok") is False:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
