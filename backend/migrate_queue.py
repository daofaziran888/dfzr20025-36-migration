#!/usr/bin/env python3
"""队列迁移根级入口：在 backend/ 目录下执行 `python migrate_queue.py <command>`。

等价于 `.venv/bin/python -m app.queue_migration <command>`，
命令见 `python migrate_queue.py --help`。
"""
from __future__ import annotations

import sys
from pathlib import Path

BACKEND_DIR = Path(__file__).resolve().parent
VENV_PYTHON = BACKEND_DIR / ".venv" / "bin" / "python"

if VENV_PYTHON.exists() and Path(sys.executable).resolve() != VENV_PYTHON.resolve():
    import os

    os.execv(str(VENV_PYTHON), [str(VENV_PYTHON), str(__file__), *sys.argv[1:]])

if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from app.queue_migration import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
