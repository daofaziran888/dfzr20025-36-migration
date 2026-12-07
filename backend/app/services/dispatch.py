"""派发日志领域服务：字段、状态和动作来自业务配置，数据处理骨架由基类复用。

除通用登记/动作外，``办理交接`` 动作按登记记录的「任务编号 + 轮次」调用
队列交接服务，消费队列版本核验出的原租约实际回执结果。
"""
from __future__ import annotations

from fastapi import HTTPException

from app.services.base import BaseModuleService


class DispatchService(BaseModuleService):
    MODULE = "dispatch"
    ENTITY = "派发记录"
    OPERATION_TERM = "提交确认"
    ACTION_HOLD = None
    LIST_FIELDS = [
        "派发时间",
        "接收端",
        "任务类型",
        "任务编号",
        "轮次",
        "租约到期",
        "回执状态",
        "记录员",
    ]
    REQUIRED_FIELDS = ["派发时间", "接收端", "任务类型"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"提交确认": "待确认", "提交派发记录": "已确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    # 派发登记交接动作：不走基类事务，避免与交接服务自身的登记写入嵌套。
    HANDOVER_ACTIONS = {"办理交接", "队列交接", "交接", "迁移交接"}

    def run_action(self, entry_id: int, action: str):
        if action in self.HANDOVER_ACTIONS:
            return self._run_handover(entry_id, action)
        return super().run_action(entry_id, action)

    def _run_handover(self, entry_id: int, action: str):
        entry = self.get_entry(entry_id)
        if entry is None:
            return None, f"{self.ENTITY} {entry_id} 不存在或已归档"
        reference = entry.get("任务编号") or entry.get("reference")
        if not reference:
            return None, "缺少任务编号（reference），无法按原派发轮次办理交接"
        round_value = entry.get("轮次") or entry.get("派发轮次") or entry_id
        try:
            from app.dispatch_handover import handle_handover

            outcome = handle_handover(
                str(reference),
                round_value,
                operator=str(entry.get("记录员") or "") or None,
                entry_id=entry_id,
            )
        except HTTPException as exc:
            detail = exc.detail
            return None, detail if isinstance(detail, str) else json_safe(detail)
        updated = self.get_entry(entry_id)
        return updated, f"{action}完成：{outcome['message']}"


def json_safe(detail) -> str:
    import json

    return json.dumps(detail, ensure_ascii=False, default=str)
