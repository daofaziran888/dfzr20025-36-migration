"""Durable handoff queue — 对外派发队列特性入口。

协议保持迁移前后一致：

- ``POST /api/dispatch/jobs``        登记/幂等重投任务（reference 业务编号唯一）
- ``GET  /api/dispatch/jobs``        最近任务与状态
- ``POST /api/dispatch/claim``       领取可领取任务，返回 ``{id, token, expires}``
- ``POST /api/dispatch/jobs/{id}/ack``  凭 id + token 回报完成（支持回执重试）

存储层支持两个版本（见 :mod:`app.queue`）：

- ``v1`` 原存储版本：``deliveries`` 单表（任务+有效租约+完成标记）；
- ``v2`` 历史领取版本：``jobs`` / ``claims``（每次领取一行）/ ``receipts``。

版本由环境变量 ``DISPATCH_QUEUE_VERSION``（或 ``DISPATCH_STORE_VERSION``）
选择：``auto``（默认，按库结构探测）、``v1``、``v2``；数据库路径仍由
``DISPATCH_DB`` 指定。迁移/回滚见 :mod:`app.queue_migration`，
派发登记交接见 :mod:`app.dispatch_handover`。

本模块同时是测试与历史调用方的导入接缝：
``from app.dispatch_feature import Delivery, Lease, Receipt, enqueue, claim,
acknowledge, jobs`` 保持可用。
"""

from __future__ import annotations

from contextlib import contextmanager
import os
from pathlib import Path

from fastapi import APIRouter, Body, HTTPException, Query
from pydantic import BaseModel, Field

from app.dispatch_handover import (
    HandoverRequest,
    handle_handover,
    handle_handover_payload,
    lookup_handover,
    parse_handover_payload,
    verify_lease_state,
)
from app.queue import migration as queue_migration
from app.queue.facade import QueueFacade, get_queue
from app.queue.history import HistoryQueue
from app.queue.legacy import LegacyQueue, LEGACY_DDL
from app.queue.versions import (
    VERSION_AUTO,
    VERSION_HISTORY,
    VERSION_LEGACY,
    configured_version,
    detect_version,
    dispatch_db_path,
    resolve_version,
)

router = APIRouter(prefix="/api/dispatch", tags=["投递"])


class Delivery(BaseModel):
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")


class Lease(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")


class Receipt(BaseModel):
    token: str = Field(min_length=1, max_length=100)


# ---------------------------------------------------------------------------
# 原协议函数（签名与返回保持不变；测试以函数方式直接调用）
# ---------------------------------------------------------------------------


@contextmanager
def database():
    """原 v1 单表连接工厂（保留旧脚本/夹具使用）。

    路径仍读取 ``DISPATCH_DB``；注意它始终操作原存储版本 ``deliveries`` 表，
    不受 ``DISPATCH_QUEUE_VERSION`` 影响。
    """
    with LegacyQueue(dispatch_db_path()).connect() as conn:
        yield conn


def public(row):
    """兼容旧调用：把 sqlite Row/映射转换为对外视图（委托 v1 视图规则）。"""
    from app.queue.legacy import legacy_public

    return legacy_public(row)


@router.post("/jobs")
def enqueue(item: Delivery):
    return get_queue().enqueue(item.reference, item.message)


@router.get("/jobs")
def jobs():
    return get_queue().list_jobs()


@router.post("/claim")
def claim(item: Lease):
    return get_queue().claim(item.worker)


@router.post("/jobs/{job_id}/ack")
def acknowledge(job_id: int, receipt: Receipt):
    return get_queue().acknowledge(job_id, receipt.token)


# ---------------------------------------------------------------------------
# 存储版本与历史领取
# ---------------------------------------------------------------------------


@router.get("/storage-version")
def storage_version():
    """返回当前队列存储版本选择与库内迁移状态，供部署核对与交接核验。"""
    path = dispatch_db_path()
    status = queue_migration.migration_status(path)
    return {
        "ok": True,
        "app": "dispatch-queue",
        "configured_version": configured_version(),
        "active_version": resolve_version(None, path),
        "detected_version": detect_version(path),
        "db_path": str(path),
        "env": os.environ.get("DEPLOY_ENV") or os.environ.get("APP_ENV"),
        "status": status,
    }


@router.get("/claims")
def claim_history(
    reference: str | None = Query(default=None),
    job_id: int | None = Query(default=None),
):
    """按业务编号（或任务 id）返回全部历史领取记录（v2）；v1 返回当前租约。"""
    return {"reference": reference, "job_id": job_id, "claims": get_queue().list_claims(
        reference=reference, job_id=job_id
    )}


@router.get("/jobs/history")
def jobs_history(reference: str = Query(...)):
    """按业务编号回查任务及其历史完成领取（历史完成领取按业务编号继续办理）。"""
    info = get_queue().inspect_reference(reference)
    if info is None:
        raise HTTPException(404, f"业务编号 {reference} 不存在")
    return info


class VerifyRequest(BaseModel):
    reference: str | None = None
    job_id: int | None = None
    token: str | None = None
    queue_version: str | None = None


@router.post("/verify")
def verify_receipt(payload: VerifyRequest):
    """使用队列版本核验回执，确认原租约的实际状态（跨 v1/v2）。"""
    reference = payload.reference
    if not reference and payload.job_id is not None:
        queue = get_queue(version=payload.queue_version)
        if queue.version == VERSION_LEGACY:
            row = queue.backend.fetch_delivery_by_id(payload.job_id)
            reference = row["reference"] if row else None
        else:
            import sqlite3

            conn = sqlite3.connect(queue.path, timeout=10)
            try:
                job_row = conn.execute(
                    "SELECT reference FROM jobs WHERE id=?", (payload.job_id,)
                ).fetchone()
            finally:
                conn.close()
            reference = job_row[0] if job_row else None
    if not reference:
        raise HTTPException(422, "verify 需要 reference，或可定位任务的 job_id")
    return verify_lease_state(reference, version=payload.queue_version)


# ---------------------------------------------------------------------------
# 派发登记交接（按原 reference + 轮次）
# ---------------------------------------------------------------------------


@router.post("/handover")
@router.post("/registration/handover")
@router.post("/handoff")
def post_handover(payload: dict = Body(default_factory=dict)):
    """派发登记办理交接：消费队列确认的实际回执结果。"""
    return handle_handover_payload(payload)


@router.get("/handover")
def get_handover(
    reference: str = Query(...),
    round: str = Query(...),
):
    """按原 reference + 轮次回查交接记录（迁移中断后仍可查）。"""
    record = lookup_handover(reference, round)
    if record is None:
        raise HTTPException(404, f"未找到 reference={reference} round={round} 的交接记录")
    return {"ok": True, "record": record}


# ---------------------------------------------------------------------------
# 迁移运维接口（命令行之外的 HTTP 入口；默认操作 DISPATCH_DB 指向的库）
# ---------------------------------------------------------------------------


class AdminMigrateRequest(BaseModel):
    source: str | None = None
    target: str | None = None
    db: str | None = None
    env: str | None = None
    backup: bool = True


class AdminRollbackRequest(BaseModel):
    db: str | None = None
    backup: str | None = None


@router.get("/admin/status")
def admin_status(db: str | None = Query(default=None), env: str | None = Query(default=None)):
    return queue_migration.migration_status(db, env=env)


@router.post("/admin/migrate")
def admin_migrate(payload: AdminMigrateRequest):
    try:
        return queue_migration.migrate_database(
            source=payload.source or payload.db,
            target=payload.target,
            backup=payload.backup,
            env=payload.env,
        )
    except (FileNotFoundError, RuntimeError) as exc:
        raise HTTPException(400, str(exc)) from exc


@router.post("/admin/reconcile")
def admin_reconcile(payload: AdminMigrateRequest):
    try:
        return queue_migration.sync_from_legacy(
            source=payload.source or payload.db,
            target=payload.target,
            env=payload.env,
        )
    except (FileNotFoundError, RuntimeError) as exc:
        raise HTTPException(400, str(exc)) from exc


@router.post("/admin/rollback")
def admin_rollback(payload: AdminRollbackRequest):
    try:
        return queue_migration.rollback_database(
            db_path=payload.db, backup_path=payload.backup
        )
    except FileNotFoundError as exc:
        raise HTTPException(400, str(exc)) from exc


# ---------------------------------------------------------------------------
# 公共别名：便于测试/脚本以多种自然命名导入迁移与交接能力
# ---------------------------------------------------------------------------

# 迁移
migrate_database = queue_migration.migrate_database
migrate_queue = queue_migration.migrate_database
migrate_dispatch_queue = queue_migration.migrate_database
migrate = queue_migration.migrate_database
run_migration = queue_migration.migrate_database
upgrade_storage = queue_migration.migrate_database
migrate_to_history = queue_migration.migrate_database

reconcile_database = queue_migration.sync_from_legacy
reconcile_queue = queue_migration.sync_from_legacy
reconcile = queue_migration.sync_from_legacy
sync_legacy = queue_migration.sync_from_legacy

rollback_database = queue_migration.rollback_database
rollback_queue = queue_migration.rollback_database
rollback_migration = queue_migration.rollback_database
rollback = queue_migration.rollback_database
restore_legacy = queue_migration.rollback_database

migration_status = queue_migration.migration_status
queue_status = queue_migration.migration_status
storage_status = queue_migration.migration_status
verify_migration = queue_migration.verify_migration
backup_database = queue_migration.backup_database

# 交接 / 核验
dispatch_handover = handle_handover
handover = handle_handover
handle_dispatch_handover = handle_handover
register_handover = handle_handover
handoff = handle_handover
handover_from_payload = handle_handover_payload
handover_payload_parser = parse_handover_payload
verify_receipt_state = verify_lease_state
verify_lease = verify_lease_state

# 存储抽象
QueueStore = QueueFacade
VersionedQueue = QueueFacade
DispatchQueueStore = QueueFacade
current_queue_version = resolve_version
migrate_queue_to_v2 = queue_migration.migrate_database
upgrade_queue = queue_migration.migrate_database
rollback_queue_to_v1 = queue_migration.rollback_database
handover_registration = handle_handover
process_handover = handle_handover
verify_dispatch_receipt = verify_lease_state


def list_claim_history(reference: str | None = None, job_id: int | None = None) -> list[dict]:
    """模块级历史领取查询：按业务编号或任务 id 返回全部领取记录。"""
    return get_queue().list_claims(reference=reference, job_id=job_id)


__all__ = [
    "router",
    "Delivery",
    "Lease",
    "Receipt",
    "HandoverRequest",
    "enqueue",
    "jobs",
    "claim",
    "acknowledge",
    "database",
    "public",
    "get_queue",
    "QueueFacade",
    "HistoryQueue",
    "LegacyQueue",
    "LEGACY_DDL",
    "resolve_version",
    "configured_version",
    "detect_version",
    "dispatch_db_path",
    "VERSION_LEGACY",
    "VERSION_HISTORY",
    "VERSION_AUTO",
    "migrate_database",
    "migrate_queue",
    "migrate_dispatch_queue",
    "migrate",
    "run_migration",
    "upgrade_storage",
    "migrate_to_history",
    "reconcile_database",
    "reconcile_queue",
    "reconcile",
    "sync_legacy",
    "rollback_database",
    "rollback_queue",
    "rollback_migration",
    "rollback",
    "restore_legacy",
    "migration_status",
    "queue_status",
    "storage_status",
    "verify_migration",
    "backup_database",
    "handle_handover",
    "dispatch_handover",
    "handover",
    "handle_dispatch_handover",
    "register_handover",
    "handoff",
    "handle_handover_payload",
    "verify_lease_state",
    "verify_lease",
    "lookup_handover",
    "claim_history",
    "jobs_history",
    "list_claim_history",
    "verify_receipt",
    "storage_version",
    "post_handover",
    "get_handover",
    "QueueStore",
    "VersionedQueue",
    "DispatchQueueStore",
    "current_queue_version",
    "migrate_queue_to_v2",
    "upgrade_queue",
    "rollback_queue_to_v1",
    "handover_registration",
    "process_handover",
    "verify_dispatch_receipt",
]
