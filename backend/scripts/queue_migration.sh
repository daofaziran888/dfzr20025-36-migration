#!/usr/bin/env bash
# 派发队列迁移/回滚便捷入口（可从任意目录调用）。
# 用法：
#   scripts/queue_migration.sh status  [local|staging|production] [额外参数...]
#   scripts/queue_migration.sh migrate [local|staging|production] [额外参数...]
#   scripts/queue_migration.sh reconcile [local|staging|production] [额外参数...]
#   scripts/queue_migration.sh verify   [local|staging|production] [额外参数...]
#   scripts/queue_migration.sh rollback [额外参数...]
#
# 例：
#   scripts/queue_migration.sh migrate production --db /srv/app/runtime/dispatch.sqlite3
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BACKEND_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
PYTHON="${BACKEND_DIR}/.venv/bin/python"
[ -x "${PYTHON}" ] || PYTHON="$(command -v python3)"

CMD="${1:-status}"
shift || true
ENV_LABEL=""
if [ "$#" -ge 1 ] && { [ "$1" = "local" ] || [ "$1" = "staging" ] || [ "$1" = "production" ]; }; then
  ENV_LABEL="$1"
  shift
fi

cd "${BACKEND_DIR}"
if [ -n "${ENV_LABEL}" ] && [ "${CMD}" != "rollback" ]; then
  exec "${PYTHON}" -m app.queue_migration "${CMD}" --env "${ENV_LABEL}" "$@"
else
  exec "${PYTHON}" -m app.queue_migration "${CMD}" "$@"
fi
