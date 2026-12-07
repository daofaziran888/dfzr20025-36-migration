"""派发登记交接：按原 reference + 派发轮次，用队列版本核验回执实际状态。

业务规则（对应迁移切换场景）：

1. 登记端按**原派发轮次**办理交接，回查键为 ``(reference, round)``；
2. 必须消费队列确认的实际结果（v2 历史版本与 v1 原存储版本交叉核验，
   迁移窗口内旧接收端的迟到回执可能只落在旧库）；
3. 队列确认已完成的 A：登记为「已完成」，**禁止重新登记为待派**；
4. 尚未完成且原租约仍生效的：返回可继续办理的记录（原任务 id + 原 token），
   旧接收端可凭原 id/token 完成回执；
5. 每个 ``(reference, round)`` 的交接凭据**固定绑定当时的原租约**，
   后续新领取产生的新凭据不会合并进同一交接记录；迁移中断后可按
   reference + 轮次回查同一条台账。
"""
from __future__ import annotations

import json
import sqlite3
import time
from pathlib import Path
from typing import Any

from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict

from app.queue.facade import get_queue
from app.queue.history import HistoryQueue
from app.queue.legacy import LegacyQueue
from app.queue.versions import (
    VERSION_HISTORY,
    VERSION_LEGACY,
    handover_db_path,
    legacy_db_path,
)

REFERENCE_ALIASES = ("reference", "业务编号", "任务编号", "业务单号", "job_reference", "ref")
ROUND_ALIASES = ("round", "轮次", "派发轮次", "交接轮次", "dispatch_round", "round_no", "roundNo")
VERSION_ALIASES = ("queue_version", "store_version", "storage_version", "队列版本", "存储版本")
OPERATOR_ALIASES = ("operator", "记录员", "登记人", "办理人", "clerk")
NOTE_ALIASES = ("note", "remark", "备注", "说明")
ENTRY_ID_ALIASES = ("entry_id", "registration_id", "登记记录id")

RESULT_COMPLETED = "completed"
RESULT_CONTINUABLE = "continuable"
RESULT_PENDING = "pending"

RESULT_MESSAGES = {
    RESULT_COMPLETED: "队列确认原租约已完成，派发登记按实际结果记为已完成，不再重新派发",
    RESULT_CONTINUABLE: "原租约仍在有效期内，已给出可继续办理的原 id 与 token，旧接收端可补报完成回执",
    RESULT_PENDING: "原租约未完成且已失效，登记为待接收，需按新轮次领取后办理",
}

LEDGER_DDL = """
CREATE TABLE IF NOT EXISTS handover_records (
    handover_key TEXT PRIMARY KEY,
    reference TEXT NOT NULL,
    round TEXT NOT NULL,
    queue_version TEXT,
    job_id INTEGER,
    claim_id INTEGER,
    worker TEXT,
    token TEXT,
    pinned_expires REAL,
    binding_origin TEXT,
    last_state TEXT,
    result TEXT,
    message TEXT,
    operator TEXT,
    note TEXT,
    registration_id INTEGER,
    detail TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
)
"""


class HandoverRequest(BaseModel):
    """交接请求；同时接受英文协议字段与中文登记字段（多余字段保留）。"""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    reference: str | None = None
    round: str | int | None = None
    queue_version: str | None = None
    db_path: str | None = None
    legacy_path: str | None = None
    operator: str | None = None
    note: str | None = None
    entry_id: int | None = None


def make_handover_key(reference: str, round_value: str | int) -> str:
    return f"{str(reference).strip()}\u001f{str(round_value).strip()}"


def _pick(data: dict[str, Any], aliases: tuple[str, ...]) -> Any:
    for alias in aliases:
        if alias in data and data[alias] not in (None, ""):
            return data[alias]
    return None


def parse_handover_payload(data: Any) -> dict[str, Any]:
    """把 dict / pydantic 模型 / 关键字参数归一化为交接参数。"""
    if isinstance(data, BaseModel):
        data = data.model_dump()
    if data is None:
        data = {}
    if not isinstance(data, dict):
        raise HTTPException(422, "交接请求体必须是 JSON 对象")
    reference = _pick(data, REFERENCE_ALIASES)
    round_value = _pick(data, ROUND_ALIASES)
    if reference is not None:
        reference = str(reference).strip()
    if round_value is not None and not isinstance(round_value, (str, int)):
        round_value = str(round_value)
    return {
        "reference": reference,
        "round": round_value,
        "queue_version": _pick(data, VERSION_ALIASES),
        "db_path": data.get("db_path") or data.get("db") or data.get("database"),
        "legacy_path": data.get("legacy_path") or data.get("legacy_db"),
        "operator": _pick(data, OPERATOR_ALIASES),
        "note": _pick(data, NOTE_ALIASES),
        "entry_id": _pick(data, ENTRY_ID_ALIASES),
    }


# ---------------------------------------------------------------------------
# 队列版本核验
# ---------------------------------------------------------------------------

def _source_completed(source: dict[str, Any]) -> bool:
    if int(source.get("done") or 0) == 1:
        return True
    latest = source.get("latest_claim") or {}
    return latest.get("state") == "completed"


def verify_lease_state(
    reference: str,
    *,
    version: str | None = None,
    db_path: str | Path | None = None,
    legacy_path: str | Path | None = None,
    now: float | None = None,
) -> dict[str, Any]:
    """使用队列版本核验某业务编号下原租约的实际状态。

    同时读取当前生效版本与可能仍持有旧回执的 v1 库（同一库的 deliveries 表、
    ``DISPATCH_LEGACY_DB`` 或迁移元数据记录的源库）。任一队列版本确认完成，
    即视为队列确认的实际完成结果。
    """
    now = time.time() if now is None else now
    primary = get_queue(version=version, path=db_path)
    sources: list[dict[str, Any]] = []
    primary_info = primary.inspect_reference(reference, now=now)
    if primary_info is not None:
        sources.append(primary_info)

    candidates: list[Path] = []
    explicit_legacy = Path(legacy_path) if legacy_path else legacy_db_path()
    if explicit_legacy is not None:
        candidates.append(explicit_legacy)
    candidates.append(primary.path)
    if isinstance(primary.backend, HistoryQueue):
        source_path = primary.backend.get_meta("source_path")
        if source_path:
            candidates.append(Path(source_path))

    seen: set[str] = set()
    for candidate in candidates:
        try:
            key = str(candidate.resolve())
        except OSError:
            key = str(candidate)
        if key in seen:
            continue
        seen.add(key)
        if not candidate.exists():
            continue
        info = LegacyQueue(candidate).inspect_reference(reference, now=now)
        if info is not None:
            sources.append(info)

    # 同一版本/路径的同一任务可能被主后端与交叉读取重复收集，按来源去重。
    deduped: list[dict[str, Any]] = []
    source_keys: set[tuple[Any, ...]] = set()
    for source in sources:
        dedup_key = (source.get("version"), source.get("path"), source.get("job_id"))
        if dedup_key in source_keys:
            continue
        source_keys.add(dedup_key)
        deduped.append(source)
    sources = deduped

    completed = any(_source_completed(source) for source in sources)
    if completed:
        merged_state = "已完成"
    elif any((source.get("latest_claim") or {}).get("state") == "active" for source in sources):
        merged_state = "执行中"
    else:
        merged_state = "待领取"

    return {
        "ok": True,
        "reference": reference,
        "now": now,
        "primary_version": primary.version,
        "primary_path": str(primary.path),
        "requested_version": version or "auto",
        "sources": sources,
        "completed": completed,
        "state": merged_state,
    }


def _candidate_credentials(verification: dict[str, Any]) -> list[dict[str, Any]]:
    """汇总各队列版本中可用于绑定原轮次的租约凭据，按来源顺序返回。

    ``sources`` 以当前主版本（服务实际切换到的队列版本）开头，交叉核验的
    v1 原存储版本在后；调用方优先选择主版本凭据——迁移已把原 token 原样
    导入 v2 的 legacy-migrated 领取行。跨版本来源主要用于确认迟到回执的
    完成事实，而不是把别的版本/轮次的凭据拿来合并。
    """
    candidates: list[dict[str, Any]] = []
    for source in verification["sources"]:
        claim = source.get("latest_claim")
        if not claim or not claim.get("token"):
            continue
        candidates.append(
            {
                "source_version": source.get("version"),
                "source_path": source.get("path"),
                "job_id": source.get("job_id") or claim.get("job_id"),
                # v2 claims 行主键为 id；v1 归一化视图使用 claim_id（常为 None）。
                "claim_id": claim.get("claim_id") or claim.get("id"),
                "worker": claim.get("worker"),
                "token": claim.get("token"),
                "expires_at": claim.get("expires_at"),
                "claim_state": claim.get("state"),
                "done": int(source.get("done") or 0),
                "origin": claim.get("origin"),
            }
        )
    return candidates


def _choose_binding_candidate(
    verification: dict[str, Any], candidates: list[dict[str, Any]]
) -> dict[str, Any] | None:
    if not candidates:
        return None
    primary = [c for c in candidates if c["source_version"] == verification["primary_version"]]
    return primary[0] if primary else candidates[0]


def _refresh_pinned(
    binding: dict[str, Any], *, db_path: str | Path | None, now: float
) -> dict[str, Any]:
    """按已固定的凭据回查原租约当前实际状态（不切换到新领取凭据）。"""
    job_id = binding.get("job_id")
    token = binding.get("token")
    claim_id = binding.get("claim_id")
    state = binding.get("last_state") or "unknown"
    completed = bool(binding.get("pinned_completed"))
    expires = binding.get("pinned_expires")

    # 交接台账记录了绑定时的队列库路径；原租约可能落在 v2 claims 或 v1 deliveries。
    queue_db = binding.get("queue_db_path")
    if queue_db:
        hist = HistoryQueue(Path(queue_db))
        claim = None
        if claim_id is not None:
            claim = hist.get_claim(int(claim_id))
        if claim is None and token:
            claim = hist.get_claim_by_token(token)
        if claim is not None:
            expires = claim["expires_at"]
            if claim["state"] == "completed":
                completed = True
                state = "completed"
            elif claim["expires_at"] > now:
                state = "active"
            else:
                state = "expired"
        leg = LegacyQueue(Path(queue_db))
        delivery = None
        if job_id is not None:
            delivery = leg.fetch_delivery_by_id(int(job_id))
        if delivery is None and token:
            for row in leg.read_all_deliveries():
                if row.get("token") == token:
                    delivery = row
                    break
        if delivery is not None:
            expires = delivery.get("expires")
            if delivery.get("done"):
                completed = True
                state = "completed"
            elif expires is not None and expires > now and not completed:
                state = "active"
            elif not completed:
                state = "expired"
    return {
        "state": state,
        "completed": completed,
        "expires_at": expires,
        "active": (not completed and expires is not None and float(expires) > now),
    }


# ---------------------------------------------------------------------------
# 交接台账（按 reference + round 固定凭据）
# ---------------------------------------------------------------------------

def _ledger_connect() -> sqlite3.Connection:
    path = handover_db_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute(LEDGER_DDL)
    return conn


def _row_to_binding(row: sqlite3.Row) -> dict[str, Any]:
    data = dict(row)
    detail = data.pop("detail", None)
    parsed_detail = json.loads(detail) if detail else None
    data["detail"] = parsed_detail
    data["pinned_completed"] = data.get("last_state") == "completed" or data.get("result") == RESULT_COMPLETED
    verification_detail = (parsed_detail or {}).get("verification") or {}
    data["queue_db_path"] = verification_detail.get("primary_path")
    return data


def lookup_handover(reference: str, round_value: str | int) -> dict[str, Any] | None:
    """按原 reference + 轮次回查交接台账（迁移中断后仍可查）。"""
    key = make_handover_key(reference, round_value)
    conn = _ledger_connect()
    try:
        row = conn.execute(
            "SELECT * FROM handover_records WHERE handover_key=?", (key,)
        ).fetchone()
        if row is not None:
            return _row_to_binding(row)
    finally:
        conn.close()
    # 台账尚未落库时，回退到派发登记模块中的中文记录。
    return _lookup_registration(reference, round_value)


def _lookup_registration(reference: str, round_value: str | int) -> dict[str, Any] | None:
    try:
        from app.store import store

        rows = store.rows("dispatch")
    except Exception:
        return None
    round_str = str(round_value).strip()
    for row in rows:
        if str(row.get("任务编号", "")) == str(reference).strip() and str(
            row.get("轮次", "")
        ).strip() == round_str:
            return {
                "handover_key": make_handover_key(reference, round_value),
                "reference": reference,
                "round": str(round_value),
                "registration": row,
                "source": "dispatch-module",
            }
    return None


def _upsert_ledger(record: dict[str, Any]) -> dict[str, Any]:
    key = record["handover_key"]
    now = time.time()
    conn = _ledger_connect()
    try:
        existing = conn.execute(
            "SELECT * FROM handover_records WHERE handover_key=?", (key,)
        ).fetchone()
        detail_json = json.dumps(record.get("detail") or {}, ensure_ascii=False, default=str)
        if existing is None:
            conn.execute(
                """
                INSERT INTO handover_records(
                    handover_key, reference, round, queue_version, job_id, claim_id,
                    worker, token, pinned_expires, binding_origin, last_state, result,
                    message, operator, note, registration_id, detail,
                    created_at, updated_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    key, record["reference"], str(record["round"]),
                    record.get("queue_version"), record.get("job_id"),
                    record.get("claim_id"), record.get("worker"), record.get("token"),
                    record.get("pinned_expires"), record.get("binding_origin"),
                    record.get("last_state"), record.get("result"), record.get("message"),
                    record.get("operator"), record.get("note"), record.get("registration_id"),
                    detail_json, now, now,
                ),
            )
        else:
            # 凭据列（job/claim/token/worker/到期/来源版本）一旦绑定绝不覆盖，
            # 杜绝把旧承办与新领取的凭据合并；只刷新核验状态与办理信息。
            conn.execute(
                """
                UPDATE handover_records SET
                    last_state=?, result=?, message=?, operator=COALESCE(?, operator),
                    note=COALESCE(?, note), registration_id=COALESCE(?, registration_id),
                    detail=?, updated_at=?
                WHERE handover_key=?
                """,
                (
                    record.get("last_state"), record.get("result"), record.get("message"),
                    record.get("operator"), record.get("note"), record.get("registration_id"),
                    detail_json, now, key,
                ),
            )
        conn.commit()
        row = conn.execute(
            "SELECT * FROM handover_records WHERE handover_key=?", (key,)
        ).fetchone()
        return _row_to_binding(row)
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# 派发登记（workbench dispatch 模块）写入
# ---------------------------------------------------------------------------

def _format_expires(expires: Any) -> str:
    if expires is None:
        return ""
    try:
        return time.strftime("%Y-%m-%d %H:%M", time.localtime(float(expires)))
    except (TypeError, ValueError):
        return str(expires)


def _upsert_dispatch_registration(
    *,
    reference: str,
    round_value: str | int,
    outcome: str,
    binding: dict[str, Any],
    operator: str | None,
    entry_id_hint: int | None = None,
) -> dict[str, Any]:
    """在既有派发登记模块（app.store 的 dispatch JSON 表）中 upsert 交接记录。"""
    from app.store import store

    if outcome == RESULT_COMPLETED:
        receipt_status, reg_status, pending, abnormal = "已完成", "已确认", False, False
    elif outcome == RESULT_CONTINUABLE:
        receipt_status, reg_status, pending, abnormal = "待回执", "待确认", True, False
    else:
        receipt_status, reg_status, pending, abnormal = "待接收", "草稿", True, False

    now_str = time.strftime("%Y-%m-%d %H:%M")
    with store.edit("dispatch"):
        rows = store.rows("dispatch")
        round_str = str(round_value).strip()
        target = None
        if entry_id_hint is not None:
            target = next((r for r in rows if int(r.get("id", -1)) == int(entry_id_hint)), None)
        if target is None:
            target = next(
                (
                    r
                    for r in rows
                    if str(r.get("任务编号", "")) == reference
                    and str(r.get("轮次", "")).strip() == round_str
                ),
                None,
            )
        credential_fields = {
            "轮次": round_value,
            "回执状态": receipt_status,
            "status": reg_status,
            "pending": pending,
            "abnormal": abnormal,
            "交接结果": outcome,
            "队列版本": binding.get("queue_version"),
            "队列任务id": binding.get("job_id"),
            "领取记录id": binding.get("claim_id"),
            "租约token": binding.get("token"),
            "租约到期": _format_expires(binding.get("pinned_expires")) or binding.get("pinned_expires"),
            "接收端": binding.get("worker") or "旧接收端",
            "记录员": operator or "派发登记",
        }
        if target is not None:
            target.setdefault("任务编号", reference)
            target.update({k: v for k, v in credential_fields.items() if v is not None or k in ("轮次",)})
            action = "updated"
            entry_id = target["id"]
        else:
            entry_id = max((int(r.get("id", 0)) for r in rows), default=0) + 1
            row = {
                "id": entry_id,
                "派发时间": now_str,
                "任务类型": "队列迁移交接",
                "任务编号": reference,
                **credential_fields,
            }
            rows.append(row)
            action = "created"
    return {"id": entry_id, "action": action, "回执状态": receipt_status, "status": reg_status}


# ---------------------------------------------------------------------------
# 交接主流程
# ---------------------------------------------------------------------------

def handle_handover(
    reference: str,
    round_value: str | int,
    *,
    queue_version: str | None = None,
    db_path: str | Path | None = None,
    legacy_path: str | Path | None = None,
    operator: str | None = None,
    note: str | None = None,
    entry_id: int | None = None,
    now: float | None = None,
) -> dict[str, Any]:
    """按原 reference + 轮次办理派发登记交接，返回队列核验结果与办理记录。"""
    now = time.time() if now is None else now
    reference = str(reference or "").strip()
    if not reference:
        raise HTTPException(422, "缺少业务编号 reference（任务编号）")
    if round_value is None or str(round_value).strip() == "":
        raise HTTPException(422, "缺少原派发轮次 round（轮次）")
    key = make_handover_key(reference, round_value)

    verification = verify_lease_state(
        reference,
        version=queue_version,
        db_path=db_path,
        legacy_path=legacy_path,
        now=now,
    )
    if not verification["sources"]:
        raise HTTPException(404, f"队列各版本均查无业务编号 {reference}，无法办理交接")

    existing = lookup_handover(reference, round_value)
    # lookup 可能命中 dispatch 模块回退记录（无台账）；仅当台账行带 handover_key 且
    # 来自 handover_records 时才作为已绑定凭据。
    existing_ledger = existing if existing and existing.get("handover_key") == key and "binding_origin" in existing else None

    if existing_ledger is not None:
        binding = {
            "queue_version": existing_ledger.get("queue_version"),
            "job_id": existing_ledger.get("job_id"),
            "claim_id": existing_ledger.get("claim_id"),
            "worker": existing_ledger.get("worker"),
            "token": existing_ledger.get("token"),
            "pinned_expires": existing_ledger.get("pinned_expires"),
            "binding_origin": existing_ledger.get("binding_origin") or "existing-binding",
            "last_state": existing_ledger.get("last_state"),
            "queue_db_path": verification["primary_path"],
        }
        refreshed = _refresh_pinned(binding, db_path=db_path, now=now)
        binding["last_state"] = refreshed["state"]
        binding["pinned_completed"] = refreshed["completed"]
        if refreshed["expires_at"] is not None:
            binding["pinned_expires"] = refreshed["expires_at"]
    else:
        candidates = _candidate_credentials(verification)
        chosen = _choose_binding_candidate(verification, candidates)
        if not candidates:
            # 任务存在但从未产生租约（仅登记未领取）。
            chosen = None
        binding = {
            "queue_version": (chosen or {}).get("source_version") or verification["primary_version"],
            "job_id": (chosen or {}).get("job_id") or verification["sources"][0].get("job_id"),
            "claim_id": (chosen or {}).get("claim_id"),
            "worker": (chosen or {}).get("worker"),
            "token": (chosen or {}).get("token"),
            "pinned_expires": (chosen or {}).get("expires_at"),
            "binding_origin": (
                f"{(chosen or {}).get('source_version')}:{(chosen or {}).get('origin') or 'latest-claim'}"
                if chosen
                else "no-lease"
            ),
            "last_state": verification["state"],
            "pinned_completed": verification["completed"],
            "queue_db_path": verification["primary_path"],
        }

    # 结果判定：队列确认完成 -> completed；否则原绑定租约仍生效 -> continuable；
    # 其余（租约失效/从未领取）-> pending。
    if verification["completed"] or binding.get("pinned_completed"):
        outcome = RESULT_COMPLETED
        binding["last_state"] = "completed"
    elif binding.get("token") and _binding_active(binding, now):
        outcome = RESULT_CONTINUABLE
        binding["last_state"] = "active"
    else:
        outcome = RESULT_PENDING
        if binding.get("last_state") not in ("expired", "pending"):
            binding["last_state"] = "expired"

    # 旧版本确认了完成而主版本尚未对账：尽力把迟到回执同步进 v2，
    # 使切换后的新存储也消费同一实际结果。
    reconcile_warning: str | None = None
    if outcome == RESULT_COMPLETED and verification["primary_version"] == VERSION_HISTORY:
        legacy_source = next(
            (s for s in verification["sources"] if s["version"] == VERSION_LEGACY),
            None,
        )
        if legacy_source is not None:
            try:
                from app.queue.migration import sync_from_legacy

                sync_from_legacy(
                    source=legacy_source["path"],
                    target=verification["primary_path"],
                )
            except Exception as exc:  # 对账失败不改变队列已确认的交接结论
                reconcile_warning = f"旧库完成结果对账 v2 失败：{type(exc).__name__}: {exc}"

    registration = _upsert_dispatch_registration(
        reference=reference,
        round_value=round_value,
        outcome=outcome,
        binding=binding,
        operator=operator,
        entry_id_hint=entry_id,
    )

    record = {
        "handover_key": key,
        "reference": reference,
        "round": round_value,
        "queue_version": binding["queue_version"],
        "job_id": binding["job_id"],
        "claim_id": binding["claim_id"],
        "worker": binding["worker"],
        "token": binding["token"],
        "pinned_expires": binding["pinned_expires"],
        "binding_origin": binding["binding_origin"],
        "last_state": binding["last_state"],
        "result": outcome,
        "message": RESULT_MESSAGES[outcome],
        "operator": operator,
        "note": note,
        "registration_id": registration["id"],
        "detail": {
            "verification": verification,
            "registration": registration,
            "reconcile_warning": reconcile_warning,
        },
    }
    saved = _upsert_ledger(record)

    continuation = None
    if outcome == RESULT_CONTINUABLE and binding.get("token"):
        continuation = {
            "id": binding["job_id"],
            "token": binding["token"],
            "expires": binding["pinned_expires"],
        }

    return {
        "ok": True,
        "reference": reference,
        "round": round_value,
        "result": outcome,
        "state": {"completed": "已完成", "continuable": "执行中", "pending": "待领取"}[outcome],
        "message": RESULT_MESSAGES[outcome],
        "queue_version": binding["queue_version"],
        "verified_versions": sorted({s["version"] for s in verification["sources"] if s.get("version")}),
        "binding": {
            "job_id": binding.get("job_id"),
            "claim_id": binding.get("claim_id"),
            "worker": binding.get("worker"),
            "token": binding.get("token"),
            "expires_at": binding.get("pinned_expires"),
            "origin": binding.get("binding_origin"),
            "state": binding.get("last_state"),
        },
        "continuation": continuation,
        "registration": registration,
        "handover_key": key,
        "reconcile_warning": reconcile_warning,
        "ledger": {k: saved.get(k) for k in ("handover_key", "created_at", "updated_at")},
    }


def _binding_active(binding: dict[str, Any], now: float) -> bool:
    expires = binding.get("pinned_expires")
    return expires is not None and float(expires) > now


def handle_handover_payload(data: Any) -> dict[str, Any]:
    """HTTP 入口：解析宽松请求体后办理交接。"""
    params = parse_handover_payload(data)
    if not params["reference"]:
        raise HTTPException(422, "缺少业务编号 reference（支持字段：reference/业务编号/任务编号）")
    if params["round"] is None or str(params["round"]).strip() == "":
        raise HTTPException(422, "缺少原派发轮次 round（支持字段：round/轮次/派发轮次）")
    return handle_handover(
        params["reference"],
        params["round"],
        queue_version=params["queue_version"],
        db_path=params["db_path"],
        legacy_path=params["legacy_path"],
        operator=params["operator"],
        note=params["note"],
        entry_id=params["entry_id"],
    )
