#!/usr/bin/env python3
"""队列迁移独立脚本包装：可从任意目录调用。

优先使用 backend/.venv 中的解释器（项目依赖安装在其中）；若当前解释器
缺少依赖且存在 .venv，则自动重新 exec 到 venv 解释器。

示例：
    python3 backend/scripts/migrate_dispatch_queue.py status --env production
    python3 backend/scripts/migrate_dispatch_queue.py migrate --env staging
    python3 backend/scripts/migrate_dispatch_queue.py rollback
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

BACKEND_DIR = Path(__file__).resolve().parents[1]
VENV_PYTHON = BACKEND_DIR / ".venv" / "bin" / "python"

if VENV_PYTHON.exists() and Path(sys.executable).resolve() != VENV_PYTHON.resolve():
    os.execv(str(VENV_PYTHON), [str(VENV_PYTHON), str(__file__), *sys.argv[1:]])

if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from app.queue_migration import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
