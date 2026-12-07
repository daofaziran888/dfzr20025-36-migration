"""队列门面：按环境/参数选择 v1 或 v2 后端，对外暴露统一操作。

每次操作都重新解析版本与路径，因此测试中通过 ``patch.dict(os.environ, ...)``
切换 ``DISPATCH_DB`` / ``DISPATCH_QUEUE_VERSION`` 后立即生效，与旧实现
``database()`` 按次读取环境变量的行为一致。
"""
from __future__ import annotations

import time
from pathlib import Path
from typing import Any

from app.queue.history import HistoryQueue
from app.queue.legacy import LegacyQueue
from app.queue.versions import (
    VERSION_HISTORY,
    VERSION_LEGACY,
    dispatch_db_path,
    resolve_version,
)


class QueueFacade:
    """统一队列操作；``version`` 为本次实际生效的存储版本。"""

    def __init__(self, version: str | None = None, path: str | Path | None = None):
        self.path = Path(path) if path is not None else dispatch_db_path()
        self.version = resolve_version(version, self.path)
        if self.version == VERSION_LEGACY:
            self.backend: Any = LegacyQueue(self.path)
        else:
            self.version = VERSION_HISTORY
            self.backend = HistoryQueue(self.path)

    # ---- 原对外协议 ----

    def enqueue(self, reference: str, message: str) -> dict:
        return self.backend.enqueue(reference, message)

    def list_jobs(self) -> list[dict]:
        return self.backend.list_jobs()

    def claim(self, worker: str, now: float | None = None) -> dict:
        return self.backend.claim(worker, now)

    def acknowledge(
        self, job_id: int, token: str, now: float | None = None
    ) -> dict:
        return self.backend.acknowledge(job_id, token, now)

    # ---- 核验 / 历史 ----

    def inspect_reference(self, reference: str, now: float | None = None) -> dict | None:
        return self.backend.inspect_reference(reference, now)

    def list_claims(
        self, reference: str | None = None, job_id: int | None = None
    ) -> list[dict]:
        if isinstance(self.backend, HistoryQueue):
            return self.backend.list_claims(reference=reference, job_id=job_id)
        # v1 没有领取历史表：用 deliveries 行构造单条当前租约视图。
        info = self.backend.inspect_reference(reference) if reference else None
        if info is None and job_id is not None:
            row = self.backend.fetch_delivery_by_id(job_id)
            if row is None:
                return []
            info = self.backend.inspect_reference(row["reference"])
        if not info:
            return []
        claim = info.get("latest_claim")
        return [claim] if claim else []

    def storage_counts(self) -> dict:
        if isinstance(self.backend, HistoryQueue):
            return self.backend.counts()
        rows = self.backend.read_all_deliveries()
        return {
            "jobs": len(rows),
            "claims": sum(1 for r in rows if r.get("token")),
            "completed_jobs": sum(1 for r in rows if r.get("done")),
            "active_claims": sum(
                1
                for r in rows
                if not r.get("done") and (r.get("expires") or 0) > time.time()
            ),
        }


def get_queue(version: str | None = None, path: str | Path | None = None) -> QueueFacade:
    """构造本次调用使用的队列门面（连接按操作开关，无需复用实例）。"""
    return QueueFacade(version=version, path=path)
