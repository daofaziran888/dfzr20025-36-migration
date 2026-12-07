"""v2 历史领取存储版本后端。

表结构：
- ``queue_meta``   存储版本与迁移元数据；
- ``jobs``         业务任务（保留旧表 id 与 reference 唯一约束）与完成标记；
- ``claims``       每次领取追加一行，保留原 worker/token/到期时间与领取状态，
                   旧租约被新领取取代后历史行仍在；
- ``receipts``     回执确认/重试留痕；
- ``migration_runs`` 迁移与对账运行记录（支持中断后重跑与回查）。

对外返回结构与 v1 完全一致（id 始终是业务任务 id，而非 claim 主键）。
"""
from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
import json
import sqlite3
import time
from uuid import uuid4

from fastapi import HTTPException

from app.queue.versions import LEASE_TTL_SECONDS, VERSION_HISTORY

SCHEMA_STATEMENTS = [
    """
    CREATE TABLE IF NOT EXISTS queue_meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS jobs (
        id INTEGER PRIMARY KEY,
        reference TEXT UNIQUE NOT NULL,
        message TEXT NOT NULL,
        done INTEGER NOT NULL DEFAULT 0,
        created_at REAL NOT NULL DEFAULT 0,
        completed_at REAL,
        migrated_from TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS claims (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        job_id INTEGER NOT NULL REFERENCES jobs(id),
        worker TEXT NOT NULL,
        token TEXT NOT NULL UNIQUE,
        claimed_at REAL NOT NULL,
        expires_at REAL NOT NULL,
        finished_at REAL,
        state TEXT NOT NULL DEFAULT 'active',
        origin TEXT NOT NULL DEFAULT 'native'
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_claims_job ON claims(job_id, id)",
    "CREATE INDEX IF NOT EXISTS idx_claims_state ON claims(state, expires_at)",
    """
    CREATE TABLE IF NOT EXISTS receipts (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        job_id INTEGER NOT NULL,
        claim_id INTEGER,
        token TEXT NOT NULL,
        accepted_at REAL NOT NULL,
        result TEXT NOT NULL,
        detail TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS migration_runs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        started_at REAL NOT NULL,
        finished_at REAL,
        mode TEXT NOT NULL,
        env TEXT,
        source TEXT,
        target TEXT,
        status TEXT NOT NULL,
        detail TEXT
    )
    """,
]


def _job_public(row: sqlite3.Row, now: float) -> dict:
    """把 jobs + 最新 claim 的联表行映射为原对外视图。"""
    done = row["done"]
    expires = row["expires_at"] if "expires_at" in row.keys() else None
    if done:
        state = "已完成"
    elif (expires or 0) > now:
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


class HistoryQueue:
    """历史领取版本队列；协议语义与 v1 对齐，领取历史只追加不覆盖。"""

    version = VERSION_HISTORY

    def __init__(self, path: str | Path):
        self.path = Path(path)

    @contextmanager
    def connect(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self.path, timeout=10)
        conn.row_factory = sqlite3.Row
        try:
            with conn:
                for statement in SCHEMA_STATEMENTS:
                    conn.execute(statement)
                conn.execute("BEGIN IMMEDIATE")
                yield conn
        finally:
            conn.close()

    # ---------- 元数据 ----------

    def get_meta(self, key: str) -> str | None:
        if not self.path.exists():
            return None
        conn = sqlite3.connect(self.path, timeout=10)
        try:
            row = conn.execute(
                "SELECT value FROM queue_meta WHERE key=?", (key,)
            ).fetchone()
            return row[0] if row else None
        except sqlite3.Error:
            return None
        finally:
            conn.close()

    def set_meta(self, conn: sqlite3.Connection, key: str, value: str) -> None:
        conn.execute(
            "INSERT INTO queue_meta(key,value) VALUES(?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, value),
        )

    def counts(self) -> dict:
        if not self.path.exists():
            return {"jobs": 0, "claims": 0, "completed_jobs": 0, "active_claims": 0}
        conn = sqlite3.connect(self.path, timeout=10)
        try:
            return {
                "jobs": conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0],
                "claims": conn.execute("SELECT COUNT(*) FROM claims").fetchone()[0],
                "completed_jobs": conn.execute(
                    "SELECT COUNT(*) FROM jobs WHERE done=1"
                ).fetchone()[0],
                "active_claims": conn.execute(
                    "SELECT COUNT(*) FROM claims WHERE state='active'"
                ).fetchone()[0],
            }
        except sqlite3.Error:
            return {"jobs": 0, "claims": 0, "completed_jobs": 0, "active_claims": 0}
        finally:
            conn.close()

    # ---------- 原协议操作 ----------

    def enqueue(self, reference: str, message: str, now: float | None = None) -> dict:
        now = time.time() if now is None else now
        with self.connect() as conn:
            conn.execute(
                "INSERT INTO jobs(reference,message,created_at) VALUES(?,?,?) "
                "ON CONFLICT(reference) DO NOTHING",
                (reference, message, now),
            )
            row = self._fetch_public_row(conn, reference=reference)
            if row["message"] != message:
                raise HTTPException(409, "该业务编号已用于另一条消息")
            return _job_public(row, now)

    def list_jobs(self, limit: int = 100, now: float | None = None) -> list[dict]:
        now = time.time() if now is None else now
        with self.connect() as conn:
            rows = conn.execute(
                """
                SELECT j.id, j.reference, j.message, j.done,
                       c.worker AS worker, c.expires_at AS expires_at
                FROM jobs j
                LEFT JOIN claims c ON c.id = (
                    SELECT MAX(id) FROM claims WHERE job_id = j.id
                )
                ORDER BY j.id DESC LIMIT ?
                """,
                (limit,),
            ).fetchall()
            return [_job_public(row, now) for row in rows]

    def claim(self, worker: str, now: float | None = None) -> dict:
        now = time.time() if now is None else now
        with self.connect() as conn:
            row = conn.execute(
                """
                SELECT j.id AS id
                FROM jobs j
                LEFT JOIN claims c ON c.id = (
                    SELECT MAX(id) FROM claims WHERE job_id = j.id
                )
                WHERE j.done = 0 AND COALESCE(c.expires_at, 0) <= ?
                ORDER BY j.id LIMIT 1
                """,
                (now,),
            ).fetchone()
            if row is None:
                raise HTTPException(409, "暂时没有可领取的投递")
            job_id = row["id"]
            token = uuid4().hex
            # 历史行保留；仅把仍标记 active 的旧租约归档为 expired。
            conn.execute(
                "UPDATE claims SET state='expired' "
                "WHERE job_id=? AND state='active'",
                (job_id,),
            )
            conn.execute(
                """
                INSERT INTO claims
                    (job_id, worker, token, claimed_at, expires_at, state, origin)
                VALUES (?, ?, ?, ?, ?, 'active', 'native')
                """,
                (job_id, worker, token, now, now + LEASE_TTL_SECONDS),
            )
            return dict(id=job_id, token=token, expires=now + LEASE_TTL_SECONDS)

    def acknowledge(
        self, job_id: int, token: str, now: float | None = None
    ) -> dict:
        now = time.time() if now is None else now
        with self.connect() as conn:
            job = conn.execute(
                "SELECT * FROM jobs WHERE id=?", (job_id,)
            ).fetchone()
            if job is None:
                raise HTTPException(404, "投递不存在")
            claim = conn.execute(
                "SELECT * FROM claims WHERE job_id=? ORDER BY id DESC LIMIT 1",
                (job_id,),
            ).fetchone()
            token_ok = claim is not None and claim["token"] == token
            expired = not bool(job["done"]) and (
                claim is None or claim["expires_at"] <= now
            )
            if not token_ok or expired:
                raise HTTPException(409, "租约已失效，重新领取后确认")
            if bool(job["done"]):
                # 回执重试：原 token 仍匹配最近一次领取，幂等返回已完成。
                conn.execute(
                    "INSERT INTO receipts(job_id, claim_id, token, accepted_at, result, detail) "
                    "VALUES (?, ?, ?, ?, 'replay', '完成回执重试，幂等确认')",
                    (job_id, claim["id"] if claim else None, token, now),
                )
                return dict(id=job_id, state="已完成")
            conn.execute(
                "UPDATE jobs SET done=1, completed_at=? WHERE id=?",
                (now, job_id),
            )
            conn.execute(
                "UPDATE claims SET state='completed', finished_at=? WHERE id=?",
                (now, claim["id"]),
            )
            conn.execute(
                "INSERT INTO receipts(job_id, claim_id, token, accepted_at, result, detail) "
                "VALUES (?, ?, ?, ?, 'accepted', '首次完成回执')",
                (job_id, claim["id"], token, now),
            )
            return dict(id=job_id, state="已完成")

    # ---------- 历史领取 / 核验 ----------

    def _fetch_public_row(self, conn: sqlite3.Connection, reference: str) -> sqlite3.Row | None:
        return conn.execute(
            """
            SELECT j.id, j.reference, j.message, j.done,
                   c.worker AS worker, c.expires_at AS expires_at
            FROM jobs j
            LEFT JOIN claims c ON c.id = (
                SELECT MAX(id) FROM claims WHERE job_id = j.id
            )
            WHERE j.reference=?
            """,
            (reference,),
        ).fetchone()

    def inspect_reference(self, reference: str, now: float | None = None) -> dict | None:
        """返回任务及其全部历史领取（按领取顺序）与当前有效领取。"""
        now = time.time() if now is None else now
        with self.connect() as conn:
            job = conn.execute(
                "SELECT * FROM jobs WHERE reference=?", (reference,)
            ).fetchone()
            if job is None:
                return None
            claims = [
                dict(row)
                for row in conn.execute(
                    "SELECT * FROM claims WHERE job_id=? ORDER BY id", (job["id"],)
                )
            ]
            latest = claims[-1] if claims else None
            if bool(job["done"]):
                state = "completed"
            elif latest and latest["expires_at"] > now:
                state = "active"
            else:
                state = "expired"
            return {
                "version": self.version,
                "path": str(self.path),
                "job_id": job["id"],
                "reference": job["reference"],
                "message": job["message"],
                "done": int(job["done"]),
                "state": state,
                "latest_claim": latest,
                "claims": claims,
            }

    def list_claims(
        self, reference: str | None = None, job_id: int | None = None
    ) -> list[dict]:
        sql = (
            "SELECT c.id AS claim_id, c.job_id, j.reference, j.message, "
            "c.worker, c.token, c.claimed_at, c.expires_at, c.finished_at, "
            "c.state, c.origin FROM claims c JOIN jobs j ON j.id=c.job_id "
        )
        clauses: list[str] = []
        params: list[object] = []
        if reference is not None:
            clauses.append("j.reference=?")
            params.append(reference)
        if job_id is not None:
            clauses.append("c.job_id=?")
            params.append(job_id)
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY c.id"
        conn = sqlite3.connect(self.path, timeout=10)
        conn.row_factory = sqlite3.Row
        try:
            return [dict(row) for row in conn.execute(sql, params)]
        finally:
            conn.close()

    def get_claim(self, claim_id: int) -> dict | None:
        conn = sqlite3.connect(self.path, timeout=10)
        conn.row_factory = sqlite3.Row
        try:
            row = conn.execute(
                "SELECT * FROM claims WHERE id=?", (claim_id,)
            ).fetchone()
            return dict(row) if row else None
        except sqlite3.Error:
            return None
        finally:
            conn.close()

    def get_claim_by_token(self, token: str) -> dict | None:
        conn = sqlite3.connect(self.path, timeout=10)
        conn.row_factory = sqlite3.Row
        try:
            row = conn.execute(
                "SELECT * FROM claims WHERE token=?", (token,)
            ).fetchone()
            return dict(row) if row else None
        except sqlite3.Error:
            return None
        finally:
            conn.close()

    # ---------- 迁移写入 ----------

    def import_legacy_deliveries(
        self,
        rows: list[dict],
        *,
        source_path: str,
        mode: str = "migrate",
        env: str | None = None,
        now: float | None = None,
    ) -> dict:
        """把 v1 ``deliveries`` 行幂等导入 v2 表，保留任务 id 与原 token。

        可重复执行：迁移中断后重跑不会产生重复领取，且会把旧库中迟到的
        完成回执（done 0→1）对账进新版本。
        """
        now = time.time() if now is None else now
        counts = {
            "source_rows": len(rows),
            "jobs_inserted": 0,
            "jobs_updated": 0,
            "claims_inserted": 0,
            "claims_updated": 0,
            "completed": 0,
            "active": 0,
            "expired": 0,
        }
        with self.connect() as conn:
            run_cursor = conn.execute(
                "INSERT INTO migration_runs(started_at, mode, env, source, target, status) "
                "VALUES (?,?,?,?,?, 'running')",
                (now, mode, env, source_path, str(self.path)),
            )
            run_id = run_cursor.lastrowid
            for row in rows:
                job_id = int(row["id"])
                legacy_done = int(row.get("done") or 0)
                expires = row.get("expires")
                token = row.get("token")
                worker = row.get("worker") or ""

                existing_job = conn.execute(
                    "SELECT id, done FROM jobs WHERE id=?", (job_id,)
                ).fetchone()
                if existing_job is None:
                    conn.execute(
                        """
                        INSERT INTO jobs
                            (id, reference, message, done, created_at, completed_at, migrated_from)
                        VALUES (?, ?, ?, ?, ?, ?, 'legacy-v1')
                        """,
                        (
                            job_id,
                            row["reference"],
                            row["message"],
                            legacy_done,
                            now,
                            now if legacy_done else None,
                        ),
                    )
                    counts["jobs_inserted"] += 1
                else:
                    counts["jobs_updated"] += 1
                    # 完成状态单调推进：旧库迟到的完成回执必须被消费。
                    if legacy_done:
                        conn.execute(
                            "UPDATE jobs SET done=1, completed_at=COALESCE(completed_at,?) "
                            "WHERE id=?",
                            (now, job_id),
                        )
                    conn.execute(
                        "UPDATE jobs SET message=? WHERE id=? AND message IS NOT ?",
                        (row["message"], job_id, row["message"]),
                    )

                if token:
                    if legacy_done:
                        claim_state = "completed"
                        finished_at = now
                        counts["completed"] += 1
                    elif expires is not None and float(expires) > now:
                        claim_state = "active"
                        finished_at = None
                        counts["active"] += 1
                    else:
                        claim_state = "expired"
                        finished_at = None
                        counts["expired"] += 1
                    claimed_at = (
                        float(expires) - LEASE_TTL_SECONDS
                        if expires is not None
                        else now
                    )
                    existing_claim = conn.execute(
                        "SELECT id, state FROM claims WHERE token=?", (token,)
                    ).fetchone()
                    if existing_claim is None:
                        conn.execute(
                            """
                            INSERT INTO claims
                                (job_id, worker, token, claimed_at, expires_at,
                                 finished_at, state, origin)
                            VALUES (?, ?, ?, ?, ?, ?, ?, 'legacy-migrated')
                            """,
                            (
                                job_id,
                                worker,
                                token,
                                claimed_at,
                                float(expires) if expires is not None else now,
                                finished_at,
                                claim_state,
                            ),
                        )
                        counts["claims_inserted"] += 1
                    else:
                        # 完成状态单调推进：v2 中已经确认完成的领取行不能被
                        # 旧表快照的重放/重跑降级回 active/expired。
                        effective_state = claim_state
                        effective_finished = finished_at
                        if existing_claim["state"] == "completed" and claim_state != "completed":
                            effective_state = "completed"
                            effective_finished = now
                        conn.execute(
                            "UPDATE claims SET state=?, worker=?, expires_at=?, "
                            "finished_at=COALESCE(finished_at, ?) WHERE id=?",
                            (
                                effective_state,
                                worker,
                                float(expires) if expires is not None else now,
                                effective_finished,
                                existing_claim["id"],
                            ),
                        )
                        counts["claims_updated"] += 1

            self.set_meta(conn, "schema_version", VERSION_HISTORY)
            self.set_meta(conn, "migrated_at", str(now))
            self.set_meta(conn, "source_path", source_path)
            self.set_meta(conn, "last_migration_mode", mode)
            self.set_meta(
                conn,
                "last_migration_summary",
                json.dumps(counts, ensure_ascii=False),
            )
            conn.execute(
                "UPDATE migration_runs SET finished_at=?, status='completed', detail=? "
                "WHERE id=?",
                (
                    time.time(),
                    json.dumps(counts, ensure_ascii=False),
                    run_id,
                ),
            )
        counts["run_id"] = run_id
        return counts
