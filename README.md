# 矿产资源开采审批调度服务

接收矿区登记、开采方案与安全核查请求，分配可过期的审批租约并核对回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 队列存储版本与迁移

派发队列支持两个存储版本，对外协议完全不变：

- `v1` 原存储版本：`deliveries` 单表保存任务、有效租约与完成标记；
- `v2` 历史领取版本（默认）：`jobs` + `claims`（每次领取追加历史，保留原 token）+ `receipts`。

版本由 `DISPATCH_QUEUE_VERSION`（`auto`/`v1`/`v2`，默认 `auto` 按库结构探测）选择，数据库仍由 `DISPATCH_DB` 指定。迁移、对账、校验与回滚：

```sh
cd backend
.venv/bin/python -m app.queue_migration status   --env local      # 各环境分别核对
.venv/bin/python -m app.queue_migration migrate  --env staging    # 自动备份 .bak-v1，幂等
.venv/bin/python -m app.queue_migration verify
.venv/bin/python -m app.queue_migration reconcile                # 同步切换窗口内旧库迟到回执
.venv/bin/python -m app.queue_migration rollback                 # 备份恢复；或设 DISPATCH_QUEUE_VERSION=v1 配置回退
```

派发登记按原 `reference` + 派发轮次办理交接，用队列版本核验回执实际状态：`POST /api/dispatch/handover`（字段 `reference`/`round`，也接受 `业务编号`/`轮次`）；已完成任务不会被重新登记为待派，仍生效的旧租约返回原 `id`+`token` 供旧接收端继续办理。完整分环境部署阶段、混合版本窗口与回滚步骤见 `backend/docs/queue-storage-migration.md`，场景回归见 `backend/tests/test_queue_migration.py`。
