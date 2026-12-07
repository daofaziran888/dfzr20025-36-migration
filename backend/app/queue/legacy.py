"""v1 原存储版本后端。

严格保留迁移前的 ``deliveries`` 单表结构与协议语义：任务、当前有效租约
（worker/token/expires）和完成标记（done）在同一行；领取即覆盖租约字段。

该后端用于：
- 读取旧库执行迁移；
- 切换失败时把运行版本改回原存储版本继续服务；
- 交接时跨版本核验旧接收端实际回执。
"""
from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

from fastapi import HTTPException

from app.queue.versions import LEASE_TTL_SECONDS, VERSION_LEGACY

LEGACY_DDL = """
CREATE TABLE IF NOT EXISTS deliveries (
    id INTEGER PRIMARY KEY,
    reference TEXT UNIQUE NOT NULL,
    message TEXT NOT NULL,
    worker TEXT,
    token TEXT,
    expires REAL,
    done INTEGER NOT NULL DEFAULT 0
)
"""


def legacy_public(row: sqlite3.Row | dict) -> dict:
    """与原 ``dispatch_feature.public`` 完全一致的对外视图。"""
    done = row["done"]
    expires = row["expires"] if "expires" in row.keys() else row.get("expires")
    if done:
        state = "已完成"
    elif (expires or 0) > time.time():
        state = "执行中"
    else:
        state = "待领取"
    return dict(
        id=row["id"],
        reference=row["reference"],
        message=row["message"],
        state=state,
        worker=row["worker"],
    )


class LegacyQueue:
    """原单表队列；每个操作一个事务，行为与迁移前实现逐行对齐。"""

    version = VERSION_LEGACY

    def __init__(self, path: str | Path):
        self.path = Path(path)

    @contextmanager
    def connect(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self.path, timeout=10)
        conn.row_factory = sqlite3.Row
        try:
            with conn:
                conn.execute(LEGACY_DDL)
                conn.execute("BEGIN IMMEDIATE")
                yield conn
        finally:
            conn.close()

    def enqueue(self, reference: str, message: str) -> dict:
        with self.connect() as conn:
            conn.execute(
                "INSERT INTO deliveries(reference,message) VALUES (?,?) "
                "ON CONFLICT(reference) DO NOTHING",
                (reference, message),
            )
            row = conn.execute(
                "SELECT * FROM deliveries WHERE reference=?", (reference,)
            ).fetchone()
            if row["message"] != message:
                raise HTTPException(409, "该业务编号已用于另一条消息")
            return legacy_public(row)

    def list_jobs(self, limit: int = 100) -> list[dict]:
        with self.connect() as conn:
            return [
                legacy_public(row)
                for row in conn.execute(
                    "SELECT * FROM deliveries ORDER BY id DESC LIMIT ?", (limit,)
                )
            ]

    def claim(self, worker: str, now: float | None = None) -> dict:
        now = time.time() if now is None else now
        with self.connect() as conn:
            row = conn.execute(
                "SELECT id FROM deliveries WHERE done=0 AND COALESCE(expires,0)<=? "
                "ORDER BY id LIMIT 1",
                (now,),
            ).fetchone()
            if row is None:
                raise HTTPException(409, "暂时没有可领取的投递")
            token = uuid4().hex
            conn.execute(
                "UPDATE deliveries SET worker=?,token=?,expires=? WHERE id=?",
                (worker, token, now + LEASE_TTL_SECONDS, row["id"]),
            )
            return dict(id=row["id"], token=token, expires=now + LEASE_TTL_SECONDS)

    def acknowledge(self, job_id: int, token: str, now: float | None = None) -> dict:
        now = time.time() if now is None else now
        with self.connect() as conn:
            row = conn.execute(
                "SELECT * FROM deliveries WHERE id=?", (job_id,)
            ).fetchone()
            if row is None:
                raise HTTPException(404, "投递不存在")
            if row["token"] != token or (
                not row["done"] and row["expires"] <= now
            ):
                raise HTTPException(409, "租约已失效，重新领取后确认")
            conn.execute("UPDATE deliveries SET done=1 WHERE id=?", (job_id,))
            return dict(id=job_id, state="已完成")

    # ---- 迁移 / 交接核验用的只读访问（不建表、不写库） ----

    def _read_conn(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, timeout=10)
        conn.row_factory = sqlite3.Row
        return conn

    def has_table(self, name: str = "deliveries") -> bool:
        if not self.path.exists():
            return False
        conn = self._read_conn()
        try:
            row = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
            ).fetchone()
            return row is not None
        finally:
            conn.close()

    def read_all_deliveries(self) -> list[dict]:
        """迁移源读取：返回旧表全部行（含已完成与生效租约）。"""
        if not self.has_table():
            return []
        conn = self._read_conn()
        try:
            return [
                dict(row)
                for row in conn.execute("SELECT * FROM deliveries ORDER BY id")
            ]
        finally:
            conn.close()

    def fetch_delivery_by_reference(self, reference: str) -> dict | None:
        if not self.has_table():
            return None
        conn = self._read_conn()
        try:
            row = conn.execute(
                "SELECT * FROM deliveries WHERE reference=?", (reference,)
            ).fetchone()
            return dict(row) if row else None
        finally:
            conn.close()

    def fetch_delivery_by_id(self, job_id: int) -> dict | None:
        if not self.has_table():
            return None
        conn = self._read_conn()
        try:
            row = conn.execute(
                "SELECT * FROM deliveries WHERE id=?", (job_id,)
            ).fetchone()
            return dict(row) if row else None
        finally:
            conn.close()

    def inspect_reference(self, reference: str, now: float | None = None) -> dict | None:
        """归一化的队列现状，供交接核验使用。"""
        now = time.time() if now is None else now
        row = self.fetch_delivery_by_reference(reference)
        if row is None:
            return None
        done = bool(row["done"])
        expires = row["expires"]
        if done:
            lease_state = "completed"
        elif expires is not None and expires > now:
            lease_state = "active"
        else:
            lease_state = "expired"
        latest_claim = (
            {
                "claim_id": None,
                "job_id": row["id"],
                "worker": row["worker"],
                "token": row["token"],
                "expires_at": expires,
                "state": lease_state,
                "origin": "legacy-v1",
            }
            if row["token"] is not None
            else None
        )
        return {
            "version": self.version,
            "path": str(self.path),
            "job_id": row["id"],
            "reference": row["reference"],
            "message": row["message"],
            "done": int(row["done"]),
            "state": legacy_public(row)["state"],
            "latest_claim": latest_claim,
            "claims": [latest_claim] if latest_claim else [],
        }
