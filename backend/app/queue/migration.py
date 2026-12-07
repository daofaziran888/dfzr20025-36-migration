"""队列存储迁移工具：v1 单表 -> v2 历史领取版本，含备份、对账与回滚。

典型部署阶段（每个运行环境分别执行并核对）：

1. ``status``   核对当前库版本、行数与已有备份；
2. ``migrate``  自动备份旧库（``<db>.bak-v1`` 与带时间戳副本），
                在同一库内创建 v2 表并幂等导入全部任务与原租约；
3. 服务以 ``DISPATCH_QUEUE_VERSION`` 自动探测（或显式 ``v2``）上线；
4. 切换窗口内旧接收端的迟到回执可随时用 ``reconcile`` 把旧表结果对账进 v2，
   派发登记交接（app.dispatch_handover）也会跨版本核验；
5. 出错回退：
   - 配置回退（首选，零丢失）：设置 ``DISPATCH_QUEUE_VERSION=v1`` 重启，
     继续使用从未被迁移修改的 ``deliveries`` 表；
   - 文件恢复：``rollback`` 用迁移前备份覆盖当前库（覆盖前再存安全副本）。

迁移与对账均幂等、可中断重跑：导入以保留的任务 id 和原 token 去重。
"""
from __future__ import annotations

import os
import shutil
import time
from pathlib import Path
from typing import Any

from app.queue.history import HistoryQueue
from app.queue.legacy import LegacyQueue
from app.queue.versions import (
    VERSION_HISTORY,
    VERSION_LEGACY,
    configured_version,
    detect_version,
    dispatch_db_path,
    resolve_version,
)

BACKUP_SUFFIX = ".bak-v1"


def _stamp() -> str:
    return time.strftime("%Y%m%d%H%M%S")


def backup_database(db_path: str | Path) -> dict[str, str]:
    """复制旧库到稳定备份与时间戳备份；返回备份路径。"""
    db = Path(db_path)
    if not db.exists():
        raise FileNotFoundError(f"队列数据库不存在，无法备份：{db}")
    stable = db.with_name(db.name + BACKUP_SUFFIX)
    stamped = db.with_name(f"{db.name}.bak-v1-{_stamp()}")
    shutil.copy2(db, stable)
    shutil.copy2(db, stamped)
    return {"stable": str(stable), "stamped": str(stamped)}


def list_backups(db_path: str | Path) -> list[dict[str, Any]]:
    db = Path(db_path)
    backups: list[dict[str, Any]] = []
    stable = db.with_name(db.name + BACKUP_SUFFIX)
    if stable.exists():
        backups.append(
            {"path": str(stable), "kind": "stable", "mtime": stable.stat().st_mtime}
        )
    for path in sorted(db.parent.glob(f"{db.name}.bak-v1-*")):
        if path.is_file():
            backups.append(
                {"path": str(path), "kind": "timestamped", "mtime": path.stat().st_mtime}
            )
    return backups


def migration_status(
    db_path: str | Path | None = None, env: str | None = None
) -> dict[str, Any]:
    """汇总库的版本探测、v1/v2 行数、迁移运行记录与备份。"""
    db = Path(db_path) if db_path else dispatch_db_path()
    result: dict[str, Any] = {
        "ok": True,
        "env": env or os.environ.get("DEPLOY_ENV") or os.environ.get("APP_ENV"),
        "db_path": str(db),
        "db_exists": db.exists(),
        "configured_version": configured_version(),
        "detected_version": detect_version(db) if db.exists() else VERSION_HISTORY,
        "active_version": resolve_version(None, db),
        "backups": list_backups(db),
    }
    if db.exists():
        legacy = LegacyQueue(db)
        if legacy.has_table():
            rows = legacy.read_all_deliveries()
            result["legacy"] = {
                "table": "deliveries",
                "rows": len(rows),
                "completed": sum(1 for r in rows if r.get("done")),
                "active_leases": sum(
                    1
                    for r in rows
                    if not r.get("done")
                    and r.get("token")
                    and (r.get("expires") or 0) > time.time()
                ),
            }
        history = HistoryQueue(db)
        meta_version = history.get_meta("schema_version")
        if meta_version == VERSION_HISTORY or (db.exists() and _has_v2_tables(db)):
            result["history"] = history.counts()
            result["meta"] = {
                key: history.get_meta(key)
                for key in (
                    "schema_version",
                    "migrated_at",
                    "source_path",
                    "last_migration_mode",
                    "last_migration_summary",
                )
            }
            result["migration_runs"] = _recent_runs(db)
    return result


def _has_v2_tables(db: Path) -> bool:
    import sqlite3

    conn = sqlite3.connect(str(db), timeout=10)
    try:
        tables = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        return {"jobs", "claims"}.issubset(tables)
    finally:
        conn.close()


def _recent_runs(db: Path, limit: int = 10) -> list[dict[str, Any]]:
    import sqlite3

    conn = sqlite3.connect(str(db), timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        if not _has_table(conn, "migration_runs"):
            return []
        rows = conn.execute(
            "SELECT id, started_at, finished_at, mode, env, source, target, status, detail "
            "FROM migration_runs ORDER BY id DESC LIMIT ?",
            (limit,),
        ).fetchall()
        return [dict(row) for row in rows]
    finally:
        conn.close()


def _has_table(conn, name: str) -> bool:
    return conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
    ).fetchone() is not None


def migrate_database(
    source: str | Path | None = None,
    target: str | Path | None = None,
    *,
    backup: bool = True,
    env: str | None = None,
) -> dict[str, Any]:
    """执行 v1 -> v2 迁移（默认就地升级 ``DISPATCH_DB`` 指向的库）。

    - 保留所有任务 id、业务编号唯一性与原租约 token/到期时间；
    - 已完成任务与完成标记原样进入 v2；
    - 生效中的旧租约以 ``active`` 领取行保留，可凭原 id+token 继续回执；
    - 迁移可重复执行（幂等），中断后重跑不产生重复数据。
    """
    src = Path(source) if source else dispatch_db_path()
    dst = Path(target) if target else src
    if not src.exists():
        raise FileNotFoundError(f"旧队列数据库不存在：{src}")
    legacy = LegacyQueue(src)
    if not legacy.has_table():
        raise RuntimeError(
            f"源库 {src} 中没有 v1 deliveries 表，无法按原存储版本迁移"
        )
    rows = legacy.read_all_deliveries()

    backups: dict[str, str] = {}
    if backup:
        # 就地迁移备份源库；迁移到独立目标库时备份已存在的目标库。
        backup_target = src if src.resolve() == dst.resolve() else dst
        if backup_target.exists():
            backups = backup_database(backup_target)

    history = HistoryQueue(dst)
    counts = history.import_legacy_deliveries(
        rows, source_path=str(src), mode="migrate", env=env
    )
    result = {
        "ok": True,
        "action": "migrated",
        "version": VERSION_HISTORY,
        "env": env,
        "source": str(src),
        "target": str(dst),
        "in_place": src.resolve() == dst.resolve(),
        "backups": backups,
        "counts": counts,
        "next_steps": [
            "用 GET /api/dispatch/storage-version 或 `python -m app.queue_migration status` 核对 v2 计数",
            "以 DISPATCH_QUEUE_VERSION=v2（或 auto 探测）重启服务并验证原 id+token 回执",
            "切换窗口内对旧库迟到回执执行 reconcile 或由派发登记交接自动跨版本核验",
            "异常时执行 `python -m app.queue_migration rollback` 或设置 DISPATCH_QUEUE_VERSION=v1 回退",
        ],
    }
    return result


def sync_from_legacy(
    source: str | Path | None = None,
    target: str | Path | None = None,
    *,
    env: str | None = None,
) -> dict[str, Any]:
    """把旧表最新状态（含迁移后迟到的完成回执）对账进 v2；不做备份。"""
    src = Path(source) if source else dispatch_db_path()
    dst = Path(target) if target else src
    if not src.exists():
        raise FileNotFoundError(f"旧队列数据库不存在：{src}")
    legacy = LegacyQueue(src)
    if not legacy.has_table():
        raise RuntimeError(f"源库 {src} 中没有 v1 deliveries 表")
    rows = legacy.read_all_deliveries()
    counts = HistoryQueue(dst).import_legacy_deliveries(
        rows, source_path=str(src), mode="reconcile", env=env
    )
    return {
        "ok": True,
        "action": "reconciled",
        "version": VERSION_HISTORY,
        "env": env,
        "source": str(src),
        "target": str(dst),
        "counts": counts,
    }


def verify_migration(
    db_path: str | Path | None = None,
    *,
    source: str | Path | None = None,
) -> dict[str, Any]:
    """核对迁移完整性：v1 与 v2 的任务/完成数一致，原 token 均已保留。"""
    db = Path(db_path) if db_path else dispatch_db_path()
    src = Path(source) if source else db
    legacy_rows = LegacyQueue(src).read_all_deliveries()
    history = HistoryQueue(db)
    problems: list[str] = []
    missing_tokens: list[str] = []
    for row in legacy_rows:
        info = history.inspect_reference(row["reference"])
        if info is None:
            problems.append(f"业务编号 {row['reference']} 在 v2 缺失")
            continue
        if bool(row.get("done")) and not info["done"]:
            problems.append(f"业务编号 {row['reference']} 的完成状态未迁移")
        token = row.get("token")
        if token and not any(c.get("token") == token for c in info["claims"]):
            missing_tokens.append(row["reference"])
    if missing_tokens:
        problems.append(f"原租约 token 未保留：{', '.join(missing_tokens)}")
    return {
        "ok": not problems,
        "db_path": str(db),
        "source": str(src),
        "legacy_rows": len(legacy_rows),
        "history": history.counts(),
        "problems": problems,
    }


def rollback_database(
    db_path: str | Path | None = None,
    backup_path: str | Path | None = None,
) -> dict[str, Any]:
    """文件级回滚：用迁移前备份覆盖当前库。

    覆盖前会把当前库另存为 ``<db>.pre-rollback-<时间戳>``，保证回滚本身可撤销。
    若只是版本切换报错，优先使用配置回退（``DISPATCH_QUEUE_VERSION=v1``），
    因为就地迁移保留了未被修改的 ``deliveries`` 表，配置回退不丢切换窗口数据。
    """
    db = Path(db_path) if db_path else dispatch_db_path()
    if backup_path is not None:
        backup = Path(backup_path)
    else:
        stable = db.with_name(db.name + BACKUP_SUFFIX)
        if stable.exists():
            backup = stable
        else:
            stamped = sorted(db.parent.glob(f"{db.name}.bak-v1-*"))
            backup = stamped[-1] if stamped else stable
    if not backup.exists():
        raise FileNotFoundError(
            f"找不到回滚备份：{backup}；请先确认 migrate 生成的 .bak-v1 备份"
        )
    safety_copy: str | None = None
    if db.exists():
        safety = db.with_name(f"{db.name}.pre-rollback-{_stamp()}")
        shutil.copy2(db, safety)
        safety_copy = str(safety)
    shutil.copy2(backup, db)
    return {
        "ok": True,
        "action": "rollback",
        "version": VERSION_LEGACY,
        "db_path": str(db),
        "restored_from": str(backup),
        "safety_copy": safety_copy,
        "next": (
            "设置环境变量 DISPATCH_QUEUE_VERSION=v1 并重启服务，"
            "即可继续使用原 deliveries 存储版本；已完成任务的 done 标记随备份恢复，"
            "不会被再次领取发出。"
        ),
    }
