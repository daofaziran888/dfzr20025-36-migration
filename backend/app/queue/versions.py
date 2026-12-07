"""队列存储版本与运行路径解析。

存储版本：
- ``v1``（原存储版本）：任务、有效租约、完成标记同存于 ``deliveries`` 单表，
  每次领取直接覆盖 worker/token/expires，历史领取不可追溯。
- ``v2``（历史领取存储版本）：``jobs`` 保存业务任务与完成标记，
  ``claims`` 每一次领取追加一行并永久保留原 token/到期时间，``receipts`` 记录回执。

对外协议（/api/dispatch/jobs、/claim、/jobs/{id}/ack）在两个版本上保持一致。
"""
from __future__ import annotations

import os
import sqlite3
from pathlib import Path

VERSION_LEGACY = "v1"
VERSION_HISTORY = "v2"
VERSION_AUTO = "auto"

# 运维/测试可能使用的各种写法，统一归一化到内部版本号。
VERSION_ALIASES: dict[str, str] = {
    "v1": VERSION_LEGACY,
    "1": VERSION_LEGACY,
    "legacy": VERSION_LEGACY,
    "old": VERSION_LEGACY,
    "original": VERSION_LEGACY,
    "single": VERSION_LEGACY,
    "single-table": VERSION_LEGACY,
    "monolithic": VERSION_LEGACY,
    "原存储版本": VERSION_LEGACY,
    "旧版本": VERSION_LEGACY,
    "v2": VERSION_HISTORY,
    "2": VERSION_HISTORY,
    "history": VERSION_HISTORY,
    "historical": VERSION_HISTORY,
    "claims": VERSION_HISTORY,
    "versioned": VERSION_HISTORY,
    "new": VERSION_HISTORY,
    "new-version": VERSION_HISTORY,
    "历史领取": VERSION_HISTORY,
    "新版本": VERSION_HISTORY,
    "auto": VERSION_AUTO,
    "default": VERSION_AUTO,
    "detect": VERSION_AUTO,
    "自动": VERSION_AUTO,
}

DEFAULT_DB_PATH = "runtime/dispatch.sqlite3"
LEASE_TTL_SECONDS = 60

ENV_QUEUE_VERSION = "DISPATCH_QUEUE_VERSION"
ENV_STORE_VERSION = "DISPATCH_STORE_VERSION"
ENV_DB = "DISPATCH_DB"
ENV_LEGACY_DB = "DISPATCH_LEGACY_DB"
ENV_HANDOVER_DB = "DISPATCH_HANDOVER_DB"


def dispatch_db_path() -> Path:
    """当前队列数据库路径（与旧实现一致，按次读取环境变量）。"""
    return Path(os.environ.get(ENV_DB, DEFAULT_DB_PATH))


def handover_db_path() -> Path:
    """派发登记交接台账路径；默认与队列库同目录、同名前缀，便于随库隔离。"""
    custom = os.environ.get(ENV_HANDOVER_DB)
    if custom and custom.strip():
        return Path(custom)
    db = dispatch_db_path()
    return db.parent / f"{db.name}.handover.sqlite3"


def legacy_db_path() -> Path | None:
    custom = os.environ.get(ENV_LEGACY_DB)
    return Path(custom) if custom and custom.strip() else None


def normalize_version(value: str | None) -> str:
    if value is None:
        return VERSION_AUTO
    key = str(value).strip().lower()
    if not key:
        return VERSION_AUTO
    return VERSION_ALIASES.get(key, key if key in (VERSION_LEGACY, VERSION_HISTORY, VERSION_AUTO) else VERSION_AUTO)


def configured_version() -> str:
    """环境变量指定的版本；未指定时为 auto（按库结构探测）。"""
    return normalize_version(
        os.environ.get(ENV_QUEUE_VERSION) or os.environ.get(ENV_STORE_VERSION)
    )


def detect_version(path: str | Path) -> str:
    """根据数据库内已落地的表结构判断存储版本。

    全新库（文件不存在）直接使用 v2，使新部署默认获得历史领取能力；
    仅有 ``deliveries`` 的旧库判定为 v1，迁移后出现 ``queue_meta``/``jobs``/``claims``
    则判定为 v2。
    """
    db = Path(path)
    if not db.exists():
        return VERSION_HISTORY
    try:
        conn = sqlite3.connect(str(db), timeout=10)
    except sqlite3.Error:
        return VERSION_HISTORY
    try:
        tables = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        if "queue_meta" in tables:
            row = conn.execute(
                "SELECT value FROM queue_meta WHERE key='schema_version'"
            ).fetchone()
            if row and str(row[0]) == VERSION_HISTORY:
                return VERSION_HISTORY
        if {"jobs", "claims"}.issubset(tables):
            return VERSION_HISTORY
        if "deliveries" in tables:
            return VERSION_LEGACY
        return VERSION_HISTORY
    except sqlite3.Error:
        return VERSION_HISTORY
    finally:
        conn.close()


def resolve_version(override: str | None = None, path: str | Path | None = None) -> str:
    """解析本次操作实际使用的版本：显式参数 > 环境变量 > 按库探测。"""
    version = normalize_version(override) if override is not None else configured_version()
    if version != VERSION_AUTO:
        return version
    return detect_version(path if path is not None else dispatch_db_path())
