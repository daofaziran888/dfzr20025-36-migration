"""派发登记交接接缝：核心实现见 :mod:`app.dispatch_handover`。"""
from __future__ import annotations

from app.dispatch_handover import (  # noqa: F401
    HandoverRequest,
    handle_handover,
    handle_handover_payload,
    lookup_handover,
    parse_handover_payload,
    verify_lease_state,
)

__all__ = [
    "HandoverRequest",
    "handle_handover",
    "handle_handover_payload",
    "lookup_handover",
    "parse_handover_payload",
    "verify_lease_state",
]
