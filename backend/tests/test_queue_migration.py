"""队列存储迁移与派发登记交接的场景回归测试。

覆盖任务叙述中的关键约束：
- v1 单表旧库（任务+有效租约+完成标记）迁移到保留历史领取的 v2；
- 迁移后原对外协议（enqueue/claim/ack/jobs、状态码、返回字段）不变；
- 生效中的旧租约可凭原 id + 原 token 完成，完成回执重试幂等；
- 迁移可重复执行/中断重跑，迟到的旧库回执可对账；
- 派发登记按 (reference, 轮次) 交接，跨队列版本核验实际结果：
  已完成的 A 不再登记为待派，未完成且生效的给出可继续办理的记录；
- 旧承办与新领取的凭据不合并；中断后可按 reference + 轮次回查；
- 回滚到原存储版本后服务恢复，已完成工作不会再次发出；
- CLI 与真实 HTTP 链路可用。
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from unittest.mock import patch

from fastapi import HTTPException

from app.dispatch_feature import (
    Delivery,
    Lease,
    Receipt,
    acknowledge,
    claim,
    enqueue,
    handle_handover,
    jobs,
    lookup_handover,
    migrate_database,
    migration_status,
    rollback_database,
    verify_migration,
    get_queue,
)
from app.queue.legacy import LEGACY_DDL
from app.queue_migration import main as cli_main

BACKEND_DIR = Path(__file__).resolve().parents[1]

# 整个测试模块共用一个 workbench 登记库（派发登记 JSON 模块），
# 并在导入 app.store 之前固定 WORKBENCH_DB，保证交接写入可断言且隔离。
MODULE_TMP = Path(tempfile.mkdtemp(prefix="dq-migration-tests-"))
_WORKBENCH_DB = MODULE_TMP / "workbench.sqlite3"
_WB_PATCH = patch.dict(os.environ, {"WORKBENCH_DB": str(_WORKBENCH_DB)})
_WB_PATCH.start()


def setUpModule() -> None:
    os.environ.setdefault("DISPATCH_QUEUE_VERSION", "auto")


def tearDownModule() -> None:
    _WB_PATCH.stop()


def write_legacy_db(path: Path, rows: list[dict]) -> Path:
    """按迁移前的精确 v1 结构构造旧队列库。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    try:
        conn.executescript(LEGACY_DDL)
        for row in rows:
            conn.execute(
                "INSERT INTO deliveries(id,reference,message,worker,token,expires,done) "
                "VALUES (?,?,?,?,?,?,?)",
                (
                    row["id"],
                    row["reference"],
                    row["message"],
                    row.get("worker"),
                    row.get("token"),
                    row.get("expires"),
                    int(row.get("done", 0)),
                ),
            )
        conn.commit()
    finally:
        conn.close()
    return path


def legacy_rows_fixture(now: float | None = None) -> list[dict]:
    now = time.time() if now is None else now
    return [
        # B：迁移时已经完成的任务（历史完成记录 + 业务编号唯一性）。
        {
            "id": 1,
            "reference": "B-DONE",
            "message": "另一个已完成任务",
            "worker": "worker-b",
            "token": "tok-b-completed",
            "expires": now - 100,
            "done": 1,
        },
        # A：迁移时仍有一个生效租约，持原有效 token。
        {
            "id": 2,
            "reference": "A-ACTIVE",
            "message": "正在处理的任务",
            "worker": "旧接收端-甲",
            "token": "tok-a-original",
            "expires": now + 600,
            "done": 0,
        },
    ]


class QueueTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="dq-case-"))
        self.db = self.tmp / "dispatch.sqlite3"
        self.handover_db = self.tmp / "handover.sqlite3"
        self.env_patch = patch.dict(
            os.environ,
            {
                "DISPATCH_DB": str(self.db),
                "DISPATCH_HANDOVER_DB": str(self.handover_db),
                "DISPATCH_QUEUE_VERSION": "auto",
            },
        )
        self.env_patch.start()
        self.addCleanup(self.env_patch.stop)

    def assert_http_error(self, fn, status: int, fragment: str | None = None):
        with self.assertRaises(HTTPException) as ctx:
            fn()
        self.assertEqual(ctx.exception.status_code, status)
        if fragment:
            self.assertIn(fragment, ctx.exception.detail)
        return ctx.exception


class ProtocolOnHistoryTests(QueueTestCase):
    def test_fresh_database_uses_history_version_and_keeps_contract(self):
        queue = get_queue()
        self.assertEqual(queue.version, "v2")

        original = enqueue(Delivery(reference="RADIO-017", message="发送排期"))
        self.assertEqual(original["id"], 1)
        self.assertEqual(original["state"], "待领取")

        lease = claim(Lease(worker="node-01"))
        self.assertEqual(lease["id"], original["id"])
        self.assertTrue(lease["token"])
        self.assertAlmostEqual(lease["expires"], time.time() + 60, delta=5)

        self.assert_http_error(
            lambda: acknowledge(original["id"], Receipt(token="stale")),
            409,
            "租约已失效",
        )
        done = acknowledge(original["id"], Receipt(token=lease["token"]))
        self.assertEqual(done, {"id": original["id"], "state": "已完成"})
        # 回执重试：同一原 token 幂等成功。
        self.assertEqual(
            acknowledge(original["id"], Receipt(token=lease["token"]))["state"], "已完成"
        )
        # 重复投递相同编号及内容返回原记录且为已完成。
        replay = enqueue(Delivery(reference="RADIO-017", message="发送排期"))
        self.assertEqual(replay["id"], original["id"])
        self.assertEqual(replay["state"], "已完成")
        self.assertEqual(len(jobs()), 1)

        # 编号冲突（同 reference 不同 message）-> 409。
        self.assert_http_error(
            lambda: enqueue(Delivery(reference="RADIO-017", message="另一条消息")),
            409,
            "业务编号已用于另一条消息",
        )
        # 不存在的任务 -> 404；无可领取 -> 409。
        self.assert_http_error(
            lambda: acknowledge(999, Receipt(token="x")), 404, "投递不存在"
        )
        self.assert_http_error(lambda: claim(Lease(worker="nobody")), 409, "暂时没有可领取")

    def test_each_claim_is_preserved_as_history(self):
        enqueue(Delivery(reference="HIST-1", message="领取历史"))
        first = claim(Lease(worker="worker-1"))
        # 让第一次租约到期（模拟 60 秒有效期过后重新领取）。
        conn = sqlite3.connect(self.db)
        try:
            conn.execute("UPDATE claims SET expires_at=0 WHERE token=?", (first["token"],))
            conn.commit()
        finally:
            conn.close()

        second = claim(Lease(worker="worker-2"))
        self.assertEqual(second["id"], first["id"])  # 协议 id 始终是任务 id

        history = get_queue().list_claims(reference="HIST-1")
        self.assertEqual([c["worker"] for c in history], ["worker-1", "worker-2"])
        self.assertNotEqual(history[0]["token"], history[1]["token"])
        self.assertEqual(history[0]["origin"], "native")

        # 旧 token 不能再确认（与 v1 覆盖语义一致），新 token 可以完成。
        self.assert_http_error(
            lambda: acknowledge(second["id"], Receipt(token=first["token"])), 409
        )
        acknowledge(second["id"], Receipt(token=second["token"]))
        history = get_queue().list_claims(reference="HIST-1")
        self.assertEqual([c["state"] for c in history], ["expired", "completed"])


class MigrationScenarioTests(QueueTestCase):
    def test_migrate_legacy_fixture_preserves_ids_tokens_and_states(self):
        write_legacy_db(self.db, legacy_rows_fixture())
        result = migrate_database(self.db, env="production")
        self.assertTrue(result["ok"])
        self.assertEqual(result["counts"]["source_rows"], 2)
        self.assertEqual(result["counts"]["jobs_inserted"], 2)
        self.assertEqual(result["counts"]["claims_inserted"], 2)
        self.assertEqual(result["counts"]["completed"], 1)
        self.assertEqual(result["counts"]["active"], 1)
        self.assertTrue(Path(result["backups"]["stable"]).exists())
        self.assertTrue(Path(result["backups"]["stamped"]).exists())

        verification = verify_migration(self.db)
        self.assertTrue(verification["ok"], verification["problems"])

        # auto 探测到 v2；协议函数直接可用。
        self.assertEqual(get_queue().version, "v2")
        by_reference = {j["reference"]: j for j in jobs()}
        self.assertEqual(by_reference["B-DONE"]["state"], "已完成")
        self.assertEqual(by_reference["B-DONE"]["worker"], "worker-b")
        self.assertEqual(by_reference["A-ACTIVE"]["state"], "执行中")
        self.assertEqual(by_reference["A-ACTIVE"]["worker"], "旧接收端-甲")

        # 生效中的旧租约：凭原 id=2 与原 token 完成。
        self.assertEqual(
            acknowledge(2, Receipt(token="tok-a-original")), {"id": 2, "state": "已完成"}
        )
        # 旧接收端回执重试仍然成功。
        self.assertEqual(
            acknowledge(2, Receipt(token="tok-a-original"))["state"], "已完成"
        )
        # 已完成的 B 用原 token 重试回执。
        self.assertEqual(acknowledge(1, Receipt(token="tok-b-completed"))["state"], "已完成")

        # 原 token 全部保留在历史领取中。
        claims_a = get_queue().list_claims(reference="A-ACTIVE")
        self.assertEqual([c["token"] for c in claims_a], ["tok-a-original"])
        self.assertEqual(claims_a[0]["origin"], "legacy-migrated")

        # 迁移幂等：重跑不产生重复领取，且不回退已完成状态。
        again = migrate_database(self.db)
        self.assertEqual(again["counts"]["claims_inserted"], 0)
        self.assertEqual(again["counts"]["jobs_inserted"], 0)
        claims_a = get_queue().list_claims(reference="A-ACTIVE")
        self.assertEqual(len(claims_a), 1)
        self.assertEqual(claims_a[0]["state"], "completed")
        self.assertTrue(jobs() and next(j for j in jobs() if j["reference"] == "A-ACTIVE")["state"] == "已完成")

        status = migration_status(self.db, env="production")
        self.assertEqual(status["detected_version"], "v2")
        self.assertEqual(status["active_version"], "v2")
        self.assertEqual(status["legacy"]["rows"], 2)
        self.assertGreaterEqual(len(status["migration_runs"]), 2)
        self.assertGreaterEqual(len(status["backups"]), 2)

    def test_late_legacy_receipt_after_migration_is_consumed_by_handover(self):
        write_legacy_db(self.db, legacy_rows_fixture())
        migrate_database(self.db)

        # 迁移任一步之后，旧接收端把 A 的完成回执补报到旧库（v1 deliveries）。
        conn = sqlite3.connect(self.db)
        try:
            conn.execute("UPDATE deliveries SET done=1 WHERE reference='A-ACTIVE'")
            conn.commit()
        finally:
            conn.close()

        outcome = handle_handover("A-ACTIVE", "ROUND-A", operator="调度员小陈")
        self.assertEqual(outcome["result"], "completed")
        self.assertEqual(outcome["state"], "已完成")
        self.assertIn("v1", outcome["verified_versions"])
        self.assertIn("v2", outcome["verified_versions"])

        # 派发登记中该 (reference, 轮次) 只有一条记录且为已完成，
        # 绝不能被重新登记为待派。
        from app.store import store

        rows = store.rows("dispatch")
        matches = [
            r
            for r in rows
            if str(r.get("任务编号")) == "A-ACTIVE" and str(r.get("轮次")) == "ROUND-A"
        ]
        self.assertEqual(len(matches), 1)
        self.assertEqual(matches[0]["回执状态"], "已完成")
        self.assertEqual(matches[0]["status"], "已确认")
        self.assertFalse(matches[0].get("pending"))

        # 交接已把旧库迟到结果对账进 v2。
        info = get_queue().inspect_reference("A-ACTIVE")
        self.assertEqual(info["done"], 1)
        self.assertEqual(info["latest_claim"]["state"], "completed")

        # 中断/重查：按原 reference + 轮次回查同一条台账。
        record = lookup_handover("A-ACTIVE", "ROUND-A")
        self.assertIsNotNone(record)
        self.assertEqual(record["result"], "completed")
        self.assertEqual(record["token"], "tok-a-original")

    def test_completed_a_already_in_old_db_is_not_reregistered_pending(self):
        now = time.time()
        write_legacy_db(
            self.db,
            [
                {"id": 1, "reference": "A-DEAD", "message": "A 回执旧库已成功",
                 "worker": "甲", "token": "tok-a-done", "expires": now - 1, "done": 1},
            ],
        )
        migrate_database(self.db)
        outcome = handle_handover("A-DEAD", "R1", operator="登记员")
        self.assertEqual(outcome["result"], "completed")
        self.assertIsNone(outcome["continuation"])

        from app.store import store

        pending_like = [
            r for r in store.rows("dispatch")
            if str(r.get("任务编号")) == "A-DEAD" and r.get("回执状态") in ("待接收", "待回执")
        ]
        self.assertEqual([r for r in pending_like if str(r.get("轮次")) == "R1"], [])
        self.assertEqual(outcome["registration"]["回执状态"], "已完成")

    def test_active_original_lease_yields_continuable_record(self):
        now = time.time()
        write_legacy_db(
            self.db,
            [
                {"id": 7, "reference": "C-LIVE", "message": "仍在处理",
                 "worker": "旧接收端-乙", "token": "tok-c-live",
                 "expires": now + 300, "done": 0},
            ],
        )
        migrate_database(self.db)

        outcome = handle_handover("C-LIVE", "ROUND-C", operator="登记员小周")
        self.assertEqual(outcome["result"], "continuable")
        self.assertEqual(outcome["state"], "执行中")
        self.assertIsNotNone(outcome["continuation"])
        self.assertEqual(outcome["continuation"]["id"], 7)
        self.assertEqual(outcome["continuation"]["token"], "tok-c-live")
        self.assertAlmostEqual(outcome["continuation"]["expires"], now + 300, delta=5)

        # 登记记录可继续办理：字段携带原凭据且状态为待回执。
        from app.store import store

        reg = next(
            r for r in store.rows("dispatch")
            if str(r.get("任务编号")) == "C-LIVE" and str(r.get("轮次")) == "ROUND-C"
        )
        self.assertEqual(reg["回执状态"], "待回执")
        self.assertEqual(reg["租约token"], "tok-c-live")
        self.assertEqual(reg["队列任务id"], 7)

        # 旧接收端凭交接记录中的原 id/token 完成。
        ack = acknowledge(7, Receipt(token="tok-c-live"))
        self.assertEqual(ack["state"], "已完成")

        # 再次交接消费到完成结果，且仍是同一条 (reference,轮次) 记录/绑定。
        again = handle_handover("C-LIVE", "ROUND-C")
        self.assertEqual(again["result"], "completed")
        self.assertEqual(again["registration"]["action"], "updated")
        record = lookup_handover("C-LIVE", "ROUND-C")
        self.assertEqual(record["token"], "tok-c-live")


class RoundBindingTests(QueueTestCase):
    def test_old_handler_credential_not_merged_with_new_claim(self):
        now = time.time()
        write_legacy_db(
            self.db,
            [
                {"id": 9, "reference": "X-MERGE", "message": "跨轮次凭据",
                 "worker": "旧承办", "token": "tok-old-round",
                 "expires": now + 300, "done": 0},
            ],
        )
        migrate_database(self.db)

        first = handle_handover("X-MERGE", "R-OLD")
        self.assertEqual(first["result"], "continuable")
        self.assertEqual(first["binding"]["token"], "tok-old-round")
        old_claim_id = first["binding"]["claim_id"]
        self.assertIsNotNone(old_claim_id)

        # 原租约真实到期（v2 与 v1 时间戳都置为过去），随后新接收端领取，
        # v2 追加一条新的领取历史（新凭据）。
        conn = sqlite3.connect(self.db)
        try:
            conn.execute("UPDATE claims SET expires_at=0 WHERE token='tok-old-round'")
            conn.execute("UPDATE deliveries SET expires=0 WHERE reference='X-MERGE'")
            conn.commit()
        finally:
            conn.close()
        new_lease = claim(Lease(worker="新承办"))
        self.assertEqual(new_lease["id"], 9)
        self.assertNotEqual(new_lease["token"], "tok-old-round")
        new_token = new_lease["token"]

        # 旧轮次回查/再交接：绑定凭据仍是旧承办的原 token，不被新领取覆盖。
        old_record = lookup_handover("X-MERGE", "R-OLD")
        self.assertEqual(old_record["token"], "tok-old-round")
        rehandled = handle_handover("X-MERGE", "R-OLD")
        self.assertEqual(rehandled["binding"]["token"], "tok-old-round")
        self.assertNotEqual(rehandled["binding"]["token"], new_token)
        self.assertEqual(rehandled["result"], "pending")  # 原租约已失效未完成

        # 新轮次独立交接，绑定当前生效的新凭据；两个轮次台账互不合并。
        new_round = handle_handover("X-MERGE", "R-NEW")
        self.assertEqual(new_round["result"], "continuable")
        self.assertEqual(new_round["binding"]["token"], new_token)

        old_after = lookup_handover("X-MERGE", "R-OLD")
        new_after = lookup_handover("X-MERGE", "R-NEW")
        self.assertEqual(old_after["handover_key"], "X-MERGE\u001fR-OLD")
        self.assertEqual(new_after["handover_key"], "X-MERGE\u001fR-NEW")
        self.assertEqual(old_after["token"], "tok-old-round")
        self.assertEqual(new_after["token"], new_token)
        self.assertNotEqual(old_after["claim_id"], new_after["claim_id"])


class RollbackTests(QueueTestCase):
    def test_file_rollback_restores_v1_and_completed_work_is_not_reissued(self):
        now = time.time()
        write_legacy_db(
            self.db,
            [
                {"id": 1, "reference": "B-DONE", "message": "已完成",
                 "worker": "b", "token": "tok-b", "expires": now - 10, "done": 1},
                {"id": 2, "reference": "PENDING-C", "message": "从未领取",
                 "worker": None, "token": None, "expires": None, "done": 0},
                {"id": 3, "reference": "A-ACTIVE", "message": "生效租约",
                 "worker": "a", "token": "tok-a", "expires": now + 300, "done": 0},
            ],
        )
        migrate_database(self.db)
        rollback = rollback_database(self.db)
        self.assertTrue(Path(rollback["restored_from"]).exists())
        self.assertTrue(Path(rollback["safety_copy"]).exists())

        tables = {
            r[0]
            for r in sqlite3.connect(self.db).execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        self.assertEqual(tables, {"deliveries"})

        # 切换回原存储版本继续服务。
        with patch.dict(os.environ, {"DISPATCH_QUEUE_VERSION": "v1"}):
            lease = claim(Lease(worker="恢复后的接收端"))
            # 只能领到从未领取的 PENDING-C(id=2)；
            # 已完成的 B(id=1) 不得再次发出，生效中的 A(id=3) 租约未到期也不可领。
            self.assertEqual(lease["id"], 2)
            listing = {j["id"]: j for j in jobs()}
            self.assertEqual(listing[1]["state"], "已完成")
            self.assertEqual(listing[3]["state"], "执行中")
            # 已完成记录的原回执重试仍被接受。
            self.assertEqual(acknowledge(1, Receipt(token="tok-b"))["state"], "已完成")

    def test_config_rollback_to_v1_keeps_untouched_deliveries(self):
        write_legacy_db(self.db, legacy_rows_fixture())
        migrate_database(self.db)  # 就地迁移：deliveries 原表保持未修改
        with patch.dict(os.environ, {"DISPATCH_QUEUE_VERSION": "v1"}):
            queue = get_queue()
            self.assertEqual(queue.version, "v1")
            listing = {j["reference"]: j for j in jobs()}
            self.assertEqual(listing["B-DONE"]["state"], "已完成")
            self.assertEqual(listing["A-ACTIVE"]["state"], "执行中")
            # v1 原 token 可完成 A。
            self.assertEqual(
                acknowledge(2, Receipt(token="tok-a-original"))["state"], "已完成"
            )


class CliTests(QueueTestCase):
    def test_cli_status_migrate_verify_rollback_and_failure(self):
        write_legacy_db(self.db, legacy_rows_fixture())

        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli_main(["status", "--db", str(self.db), "--env", "local"])
        self.assertEqual(rc, 0)
        status = json.loads(buf.getvalue())
        self.assertEqual(status["detected_version"], "v1")
        self.assertEqual(status["env"], "local")

        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli_main(["migrate", "--db", str(self.db), "--env", "staging"])
        self.assertEqual(rc, 0)
        migrated = json.loads(buf.getvalue())
        self.assertTrue(migrated["ok"])
        self.assertEqual(migrated["counts"]["jobs_inserted"], 2)

        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli_main(["verify", "--db", str(self.db)])
        self.assertEqual(rc, 0)
        self.assertTrue(json.loads(buf.getvalue())["ok"])

        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli_main(["rollback", "--db", str(self.db)])
        self.assertEqual(rc, 0)
        self.assertTrue(json.loads(buf.getvalue())["ok"])

        # 源库不存在 -> 退出码 1 且输出 ok=false。
        missing = self.tmp / "missing.sqlite3"
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli_main(["migrate", "--db", str(missing)])
        self.assertEqual(rc, 1)
        self.assertFalse(json.loads(buf.getvalue())["ok"])


class RegistrationActionTests(QueueTestCase):
    def test_dispatch_service_handover_action(self):
        # 队列里准备一个生效租约任务。
        enqueue(Delivery(reference="SVC-ACTION", message="登记动作交接"))
        lease = claim(Lease(worker="旧接收端-周"))

        from app.services.dispatch import DispatchService

        service = DispatchService()
        entry, missing = service.create_entry(
            {
                "派发时间": "2026-12-07 09:00",
                "接收端": "旧接收端-周",
                "任务类型": "迁移交接",
                "任务编号": "SVC-ACTION",
                "轮次": "R-SVC",
                "记录员": "登记员",
            }
        )
        self.assertIsNotNone(entry, missing)
        self.assertEqual(entry["轮次"], "R-SVC")

        updated, message = service.run_action(entry["id"], "办理交接")
        self.assertIsNotNone(updated, message)
        self.assertIn("交接", message)
        self.assertEqual(updated["回执状态"], "待回执")
        self.assertEqual(updated["租约token"], lease["token"])
        self.assertEqual(updated["队列任务id"], lease["id"])

        # 非交接动作仍走基类规则。
        bad, bad_message = service.run_action(entry["id"], "不存在的动作")
        self.assertIsNone(bad)
        self.assertIn("不属于", bad_message)


class HttpSmokeTests(unittest.TestCase):
    """以真实 uvicorn 子进程验证路由注册、中文交接字段与版本接口。"""

    @classmethod
    def setUpClass(cls) -> None:
        cls.tmp = Path(tempfile.mkdtemp(prefix="dq-http-"))
        cls.db = cls.tmp / "q.sqlite3"
        cls.handover_db = cls.tmp / "h.sqlite3"
        cls.workbench_db = cls.tmp / "wb.sqlite3"
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.bind(("127.0.0.1", 0))
        cls.port = sock.getsockname()[1]
        sock.close()
        cls.log = open(cls.tmp / "uvicorn.log", "wb")
        env = dict(os.environ)
        env.update(
            {
                "DISPATCH_DB": str(cls.db),
                "DISPATCH_HANDOVER_DB": str(cls.handover_db),
                "WORKBENCH_DB": str(cls.workbench_db),
                "DISPATCH_QUEUE_VERSION": "v2",
                "PYTHONPATH": str(BACKEND_DIR) + os.pathsep + env.get("PYTHONPATH", ""),
            }
        )
        cls.proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "uvicorn",
                "app.main:app",
                "--host",
                "127.0.0.1",
                "--port",
                str(cls.port),
            ],
            cwd=str(BACKEND_DIR),
            env=env,
            stdout=cls.log,
            stderr=subprocess.STDOUT,
        )
        cls.base = f"http://127.0.0.1:{cls.port}"
        deadline = time.time() + 30
        while time.time() < deadline:
            try:
                with urllib.request.urlopen(f"{cls.base}/api/health", timeout=1) as resp:
                    if resp.status == 200:
                        return
            except (urllib.error.URLError, ConnectionError, OSError):
                if cls.proc.poll() is not None:
                    raise RuntimeError(f"uvicorn 提前退出：{(cls.tmp / 'uvicorn.log').read_text()}")
                time.sleep(0.4)
        raise RuntimeError("uvicorn 启动超时")

    @classmethod
    def tearDownClass(cls) -> None:
        if hasattr(cls, "proc") and cls.proc.poll() is None:
            cls.proc.terminate()
            try:
                cls.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                cls.proc.kill()
                cls.proc.wait(timeout=10)
        if hasattr(cls, "log"):
            cls.log.close()

    def _request(self, method: str, path: str, payload: dict | None = None):
        data = None
        headers = {"Content-Type": "application/json"}
        if payload is not None:
            data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            f"{self.base}{path}", data=data, headers=headers, method=method
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))

    def test_http_protocol_and_chinese_handover(self):
        status, health = self._request("GET", "/api/health")
        self.assertEqual(status, 200)
        self.assertTrue(health["ok"])

        _, version_info = self._request("GET", "/api/dispatch/storage-version")
        self.assertEqual(version_info["active_version"], "v2")

        _, created = self._request(
            "POST", "/api/dispatch/jobs", {"reference": "HTTP-A", "message": "HTTP 场景"}
        )
        self.assertEqual(created["state"], "待领取")

        _, lease = self._request("POST", "/api/dispatch/claim", {"worker": "http-node"})
        job_id = lease["id"]
        token = lease["token"]

        _, acked = self._request(
            "POST", f"/api/dispatch/jobs/{job_id}/ack", {"token": token}
        )
        self.assertEqual(acked["state"], "已完成")

        # 中文字段的交接请求。
        _, handover = self._request(
            "POST",
            "/api/dispatch/handover",
            {"业务编号": "HTTP-A", "轮次": "R1", "记录员": "小陈"},
        )
        self.assertEqual(handover["result"], "completed")
        self.assertEqual(handover["verified_versions"], ["v2"])

        status, looked = self._request(
            "GET", "/api/dispatch/handover?reference=HTTP-A&round=R1"
        )
        self.assertEqual(status, 200)
        self.assertEqual(looked["record"]["result"], "completed")

        # 别名路由同样可用。
        _, alias = self._request(
            "POST",
            "/api/dispatch/registration/handover",
            {"reference": "HTTP-A", "round": "R1"},
        )
        self.assertEqual(alias["result"], "completed")


if __name__ == "__main__":
    unittest.main(verbosity=2)
