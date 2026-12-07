# 派发队列存储迁移与切换运行手册

本手册对应「任务 / 有效租约 / 完成标记同表」的旧队列向「保留历史领取」存储版本的迁移，
以及切换期间回执重试、跨运行版本投递、派发登记交接与回滚的操作要求。

## 1. 存储版本

| 版本 | 标识 | 结构 | 说明 |
| --- | --- | --- | --- |
| 原存储版本 | `v1` | `deliveries` 单表 | 任务（`reference` 唯一）、当前租约（`worker/token/expires`）、完成标记（`done`）同表；每次领取覆盖租约字段，历史领取不可追溯 |
| 历史领取版本 | `v2` | `jobs` + `claims` + `receipts` + `queue_meta` + `migration_runs` | 任务与完成标记在 `jobs`（保留旧 `id` 与 `reference` 唯一约束）；**每次领取在 `claims` 追加一行**，原 `token/expires/worker` 永久保留；回执写入 `receipts` |

版本选择环境变量：

- `DISPATCH_DB`：队列 SQLite 路径（默认 `backend/runtime/dispatch.sqlite3`，容器内为 `/srv/app/runtime/dispatch.sqlite3`，对应 docker volume `deliveries`）。
- `DISPATCH_QUEUE_VERSION`（别名 `DISPATCH_STORE_VERSION`）：`auto`（默认，按库结构探测）、`v1`、`v2`。
  - 全新库 → `v2`；
  - 只有 `deliveries` 的旧库 → `v1`；
  - 迁移后出现 `queue_meta`/`jobs`/`claims` → `v2`。
- `DISPATCH_LEGACY_DB`：切换窗口内仍可能写入旧表的 v1 库路径（同库就地迁移时无需设置，交接核验会自动读同库 `deliveries`）。
- `DISPATCH_HANDOVER_DB`：派发登记交接台账路径（默认与队列库同目录、`<db>.handover.sqlite3`）。
- `WORKBENCH_DB`：派发登记业务模块库（`app.store`，默认 `backend/runtime/workbench.sqlite3`）。

> 对外协议在两个版本上完全不变：`POST /api/dispatch/jobs`、`GET /api/dispatch/jobs`、
> `POST /api/dispatch/claim`、`POST /api/dispatch/jobs/{id}/ack` 的请求/响应字段与
> 404/409 语义保持一致；租约有效期仍为 60 秒。

## 2. 迁移的数据映射（关键保证）

迁移按 `deliveries.id` 原样写入 `jobs.id`，因此旧接收端 URL 中的任务 `id` 不变：

- `done=1` → `jobs.done=1`，对应领取行 `claims.state='completed'`，原 `token` 保留；
- `done=0` 且 `expires > 迁移时刻` → `claims.state='active'`，**原 token 与到期时间原样保留**，
  旧接收端仍可用「原 id + 原 token」调用 ack 完成；
- `done=0` 且租约已到期/从未领取（无 token）→ `expired`/无领取行，任务仍可被领取；
- `reference` 唯一约束、同编号同内容幂等返回、同编号不同内容 409 均保持；
- 迁移前自动生成备份：`<db>.bak-v1`（稳定备份）与 `<db>.bak-v1-<时间戳>`；
- 迁移在单个事务内完成，且**幂等可重跑**：以保留的任务 id 与原 token 去重；
  完成状态单调推进，重跑不会把 v2 中已确认的完成降级；旧库中迟到的
  `done 0→1` 会在重跑/对账时被消费。

## 3. 各运行环境的部署阶段（分开核对，不得跨环境省略）

每个环境（本地 `local` → 预发 `staging` → 生产 `production`）都有独立的数据库卷与备份，
必须在该环境内按同一套阶段执行并核对，`--env` 标签会写入 `migration_runs` 与状态输出，
便于逐环境核对，禁止用一个环境的结果代替另一个环境。

### 阶段 0：部署前核对（每个环境）

```sh
cd backend
.venv/bin/python -m app.queue_migration status --env <local|staging|production>
# 容器环境：docker compose exec backend python -m app.queue_migration status --env production
```

核对：`detected_version=v1`、`legacy.rows` 与实际投递数一致、`legacy.completed` 与
`legacy.active_leases` 符合预期（例如迁移时点：1 个生效租约 A、1 个已完成 B）、备份目录可写。

同时确认旧接收端清单与仍在处理的租约（记录其业务编号/reference 与原 token 持有方）。

### 阶段 1：备份 + 迁移

```sh
.venv/bin/python -m app.queue_migration migrate --env <env>
```

输出中核对 `counts`：`source_rows == jobs_inserted`（首次）、
`claims_inserted == 有 token 的旧行数`、`completed/active/expired` 与阶段 0 一致；
`backups.stable` 指向 `<db>.bak-v1`。

### 阶段 2：迁移完整性校验

```sh
.venv/bin/python -m app.queue_migration verify
```

必须 `"ok": true`、`problems: []`：每个旧业务编号在 v2 存在、完成态一致、
所有原 token 均保留。

### 阶段 3：以新版本上线 / 重启

新代码默认 `auto` 会在迁移后的库上选择 `v2`；也可显式设置
`DISPATCH_QUEUE_VERSION=v2` 后重启服务（滚动发布时逐实例进行）。

上线后立即核对：

```sh
curl -s http://127.0.0.1:8000/api/dispatch/storage-version
curl -s http://127.0.0.1:8000/api/dispatch/jobs | python3 -m json.tool
```

并用迁移前记录的生效租约 A 做一次**原 id+原 token** 回执验证（若 A 仍在处理）：

```sh
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs/<A的id>/ack \
  -H 'Content-Type: application/json' -d '{"token":"<A的原token>"}'
# 期望 {"id":<A的id>,"state":"已完成"}；重复同样请求（回执重试）仍返回已完成
```

已完成任务 B 用其原 token 重试回执，也必须幂等返回已完成，不得 409/500。

### 阶段 4：切换窗口（混合版本）

滚动切换期间，旧实例（v1 代码）与新实例（v2）可能同时在线：

- 回执重试与重投（同 reference 重复 `POST /jobs`）可能到达任意运行版本；
  两个版本都保持同一对外协议与幂等语义。
- 若旧接收端的完成回执落到旧库 `deliveries`（新库尚未看到），执行对账：

  ```sh
  .venv/bin/python -m app.queue_migration reconcile --env <env>
  ```

  该命令可反复执行；派发登记交接也会在核验时自动跨 v1/v2 读取并触发对账。
- 全部实例切换完成、确认无旧版本进程后，再做一次 `reconcile` 作为最终同步。

### 阶段 5：派发登记交接

派发登记端继续面向使用旧接收端的人员，按**原派发轮次** `(reference, round)` 办理交接：

```sh
curl -X POST http://127.0.0.1:8000/api/dispatch/handover \
  -H 'Content-Type: application/json' \
  -d '{"reference":"<业务编号>","round":"<原派发轮次>","operator":"<登记员>"}'
# 也接受中文字段：{"业务编号":"...","轮次":"...","记录员":"..."}
# 兼容路径：/api/dispatch/registration/handover、/api/dispatch/handoff
```

交接服务使用队列版本交叉核验 v2 与 v1 的实际回执结果，并：

- 队列确认**已完成**（如 A 的旧库回执已成功而登记尚未看到）：
  交接结果 `result=completed`，登记记录写为 `回执状态=已完成 / status=已确认`，
  **不会新增待派记录**；
- **尚未完成且原租约生效**：`result=continuable`，返回
  `continuation={"id":<原任务id>,"token":"<原token>","expires":...}`，
  登记写为 `回执状态=待回执 / 待确认` 并固化原凭据，旧接收端据此继续办理；
- 原租约已失效且未完成：`result=pending`，登记为待接收，需按新轮次领取；
- 每个 `(reference, round)` 的台账固定绑定当时的原租约
  （`handover_records` 与派发登记行中的 `队列任务id/领取记录id/租约token`），
  后续新领取的凭据不会合并进该轮次记录；不同轮次各自独立。

迁移中断后回查（幂等，可随时调用）：

```sh
curl "http://127.0.0.1:8000/api/dispatch/handover?reference=<业务编号>&round=<轮次>"
```

也可在通用派发登记上对含「任务编号 + 轮次」的记录执行动作：

```sh
curl -X POST http://127.0.0.1:8000/api/dispatch/<登记记录id>/actions \
  -H 'Content-Type: application/json' -d '{"action":"办理交接"}'
```

历史完成领取可按业务编号继续查询：

```sh
curl "http://127.0.0.1:8000/api/dispatch/jobs/history?reference=<业务编号>"
curl "http://127.0.0.1:8000/api/dispatch/claims?reference=<业务编号>"
```

### 阶段 6：观察与收尾

- 关注 ack 的 409（租约失效）比例与 `receipts` 中的 `replay` 记录；
- 保留备份与 `migration_runs` 记录至少一个对账周期；
- 旧接收端全部完成存量任务后，旧版本下线；v1 `deliveries` 表与备份保留至回滚窗口结束。

## 4. 回滚办法（出错时改回原存储版本）

### 方式 A：配置回退（首选，零数据丢失）

就地迁移**没有修改**旧 `deliveries` 表（v2 表是同库新增）。切换后若新版本异常，
只需把运行版本切回 v1 并重启：

```sh
export DISPATCH_QUEUE_VERSION=v1
# 重启服务（docker compose：在 backend 服务环境中设置 DISPATCH_QUEUE_VERSION=v1 后 up -d）
```

回退后服务继续使用 `deliveries` 原表，切换窗口内落到旧表的回执/重投都在；
已完成任务的 `done=1` 保留，`claim` 查询带 `done=0` 过滤，
**恢复后不会再次发出已完成的工作**。确认恢复后再决定重新迁移（迁移幂等）。

### 方式 B：文件级恢复（库文件损坏/误改时）

```sh
.venv/bin/python -m app.queue_migration rollback
# 或指定备份：
.venv/bin/python -m app.queue_migration rollback --backup runtime/dispatch.sqlite3.bak-v1
```

回滚会先把当前库另存为 `<db>.pre-rollback-<时间戳>`（回滚本身可撤销），
再用迁移前的 `<db>.bak-v1` 覆盖库文件，恢复后库中只有原 `deliveries` 表；
随后按方式 A 以 `DISPATCH_QUEUE_VERSION=v1` 启动。

> 注意：文件级恢复回到迁移时点快照，迁移后写入 v2 的数据不在备份中；
> 因此优先使用方式 A。若迁移后旧表仍在被旧实例写入，方式 A 不丢这些数据。

## 5. 场景验收清单（建议在每个环境都跑一遍）

自动化回归见 `backend/tests/test_queue_migration.py`（`make test` 全量执行），
覆盖以下叙事场景：

1. 旧库含「1 个生效租约 A（原 token）+ 1 个已完成 B」；
2. 迁移后 A 凭原 id/token 完成，重复回执幂等成功；B 的完成记录与编号唯一性保持；
3. 迁移后重跑迁移/中断重跑：无重复领取、完成态不回退；
4. 迁移后旧库补报 A 的完成回执 → `reconcile`/交接跨版本核验消费该结果；
5. 交接已完成 A → 登记已完成且不新增待派；交接未完成生效 C → 返回可继续办理的原凭据；
6. 同一业务编号旧轮次绑定旧 token，到期后新领取产生新 token；
   旧轮次回查仍为旧凭据，新轮次独立绑定新凭据；
7. 回滚到 v1 后 claim 只领到未完成且无有效租约的任务，已完成 B 不会被重发；
8. CLI（status/migrate/verify/reconcile/rollback）与真实 HTTP 链路（含中文字段交接）通过。

## 6. 故障排查

- `409 租约已失效，重新领取后确认`：token 不匹配或租约超过 60 秒。
  迁移保留的是迁移时刻仍有效的租约；若迁移耗时过久导致原租约自然到期，
  旧接收端需走重新领取（新轮次），登记交接会给出 `pending` 记录而不是错误凭据。
- `数据库被锁定`：迁移/对账与在线请求并发时 SQLite `BEGIN IMMEDIATE` 等待；
  命令超时为 10 秒，可在低峰执行或重试（操作幂等）。
- `verify` 报 `原租约 token 未保留`：检查是否对错误的源/目标路径执行了迁移
  （`status` 输出中的 `db_path/source_path`）。
- 交接返回 404：所有配置的队列版本中都没有该 reference；先确认业务编号
  （`任务编号`）与队列 `reference` 完全一致。
