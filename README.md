# 多agent协作工作台（阶段 B 编排服务 + 阶段 C 前端与本地 Dojo 挂载）

> 任务：`T-20261221-B1`（派发方：最高指挥官 Antigravity ｜ 执行：逆子 ｜ 日期：2026-12-21）
> 依据：设计稿 v2 `C:\Users\Administrator\.gemini\antigravity\scratch\multi-agent-workbench\设计-多agent协作工作台-v2-2026-12-21.md`
> 状态：**阶段 B 完成**（8096 编排服务 + SQLite WAL + v2 状态机 + 确认闸依赖闭包 + 吾儿 19391 适配器 + TencentDB 前缀过滤核查）；**阶段 C 完成**（8096 补 CORS / SSE 断连静默 / 内置 `/workbench`；本地 3000 网关独立挂载 `/workbench` + AG-UI Dojo 反代；`workbench.html` 接通真实 REST + SSE）。

## 1. 目录规划

| 层 | 路径 | 内容 |
|---|---|---|
| 能力包（方法/代码） | `D:\woek\能力区\多agent工作台\` | `wb_server.py` `wb_core.py` `wb_adapters.py` `dsh_transcript_helper.py` `selftest_wb.py` `workbench.html` `dojo_gateway.py` `README.md` `manifest.json` |
| 运行数据（包外） | `D:\woek\系统数据区\多agent工作台\` | `workbench.db`（SQLite WAL）`events.jsonl`（不可变追加审计）`coordinators.json` `server.pid` `logs\` |
| 上游 Dojo 仓库（外部） | `D:\woek\产物区\外部仓库\ag-ui\` | ag-ui-protocol/ag-ui 源码（Dojo = `apps/dojo`，未改动任何演示页） |

数据目录可用 `WOEK_WB_DATA` 或 `--data-dir` 覆盖；自测全部用临时目录，不碰生产库。

## 2. 启动 / 停止

```bash
cd /d D:\woek\能力区\多agent工作台
python wb_server.py                         # 默认 127.0.0.1:8096；启动时先 recover() 再起调度线程
python wb_server.py --port 8096 --interval 0.5

# 阶段 C：本地 3000 网关（/workbench 独立挂载，其余反代到 Dojo 3001）
python dojo_gateway.py                      # 127.0.0.1:3000 -> upstream 127.0.0.1:3001

# Dojo 本体（Next.js，跑在 3001，由网关对外暴露 3000）
cd /d D:\woek\产物区\外部仓库\ag-ui\apps\dojo
NEXT_TEST_WASM_DIR=C:\Temp\swc-wasm pnpm exec next dev --webpack -p 3001 -H 127.0.0.1
```

- Dojo 本机启动备注（2026-12-21）：`@next/swc-win32-x64-msvc@16.0.10` 原生 `.node` 在本机 `dlopen` 报 WinError 1114（DLL 初始化例程失败），改用 Next 自带 WASM 回退（`@next/swc-wasm-nodejs@16.0.10` 解压到 `C:\Temp\swc-wasm`，`NEXT_TEST_WASM_DIR` 指向它），WASM 不支持 Turbopack ⇒ 用 `--webpack`；另把 `@swc/helpers@0.5.15` 拷到 `apps/dojo/node_modules/@swc/helpers`、把 `protoc` 包自带 `include/google` 拷到 `sdks/typescript/packages/proto/src/proto/google`（仅构建环境补齐，未改演示页）。依赖构建用 `pnpm --filter "demo-viewer^..." run build`（跳过 `@ag-ui/proto:generate`，其生成物已在 `src/generated` 提交）。

- 入口：`http://127.0.0.1:8096/workbench`（内置直连）与 `http://127.0.0.1:3000/workbench`（Dojo 网关挂载，页面内自动把 API 指向 8096，走 CORS）。
- CORS：`wb_server.py` 维护 `ALLOWED_ORIGINS`（`http://127.0.0.1:3000` / `http://localhost:3000` / 8096 / 3001 等），命中即回显 Origin + `Vary: Origin`；`OPTIONS` 预检返回 204 + `Access-Control-Allow-Methods/Headers/Max-Age`。
- SSE 断连静默：`WBHTTPServer.handle_error` 与 `WBHandler.handle / handle_one_request` 吞掉 `ConnectionResetError / ConnectionAbortedError / BrokenPipeError`，页面刷新/关闭不再在 `server.err.log` 打印堆栈。

- 依赖：Python 3.13 标准库（`http.server` / `sqlite3` / `urllib` / `subprocess`）；读 DSH 会话转录用 `D:\woek\能力区\AI对话归档\.venv\Scripts\python.exe`（3.12 + zstandard，由 `dsh_transcript_helper.py` 子进程执行）。
- 停止：结束 `wb_server.py` 进程（`server.pid` 里是 pid）。
- 调度线程：每 `interval`（默认 0.5s）一拍 `tick()`：① 轮询 `running` 任务拿回执；② 对空闲泳道派发 `queued` 任务。同一执行者串行（`dispatching`/`running` 占道），跨执行者并行。

## 3. 数据模型与状态机

SQLite 表：`tasks` / `attempts` / `plans` / `coordinators` / `meta`；`PRAGMA journal_mode=WAL`。

- 任务字段：`id`（`T-YYYYMMDD-nnn`）`title` `brief` `acceptance[]`（字符串或 `{text, check?}`）`assignee`（`nizi`/`shuzi`/`wuer`/`""` 待分配）`deps[]` `priority` `status` `created_by` `plan_id` `current_attempt` `attempts[]` `reason`。
- `attempts[]` 每轮：`{attempt_no, dispatch_id, cursor_before, anchor, sent_at, state, result:{source:"bridge"|"manual", summary, raw_reply, evidence[], receipt, receipt_found, received_at, finished_at}, review:{decision, by, at, notes, checks?}}`。
- 状态机（v2）：

```text
创建/确认入队 ─┬─ 存在未 done 前置 ─▶ blocked ─(全部前置 done / 人工 unblock)─▶ queued
               └─ 无前置或已满足 ─▶ queued
queued ─(泳道空闲 + 桥在线 + busy=false)─▶ dispatching（先事务落库 dispatch_id/cursor_before/anchor）─(桥确认发送)─▶ running
running ─(回执到达 / 人工补录回执)─▶ needs_review ─┬─ accept ─▶ accepted ─▶ done（自动解锁下游 blocked）
                                                    └─ reject ─▶ rejected ─▶ queued（current_attempt+1，新轮次）
running ─(桥报错 / 超时 / 重启对账失败)─▶ failed ─(PATCH action=retry / 人工补录回执)─▶ queued(attempt+1) / needs_review
blocked / queued / failed / dispatching / running / needs_review ─(PATCH action=cancel)─▶ cancelled
```

- **轮次隔离**：打回重派 `attempt_no+1`，旧轮 `result/review` 保留；`POST /api/review/{task_id}` 只作用于 `current_attempt` 的最新轮。
- **幂等 / 崩溃恢复**：发桥前先在事务里写 `dispatching` + `dispatch_id` + `cursor_before` + `anchor`；服务启动 `recover()` 对残留 `dispatching`/`running` 只 `poll()` 一次（结果 `done` → `needs_review`；否则 → `failed (reason=service_restarted)`），**绝不自动重发**；同一任务同一轮已有 attempt 记录时调度器不重复派发。
- **前置异常告警**：`blocked` 任务的上游若为 `failed`/`cancelled`，`GET /api/board` 在任务上给出 `dep_warning: true` 与 `dep_problems[]`，由父亲选择 `unblock` 或 `cancel`。

## 4. REST / SSE（127.0.0.1:8096）

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/health` | 服务 + 各执行桥探活（`bridges`）+ 当前协调者状态 + `db.journal_mode` + 状态计数 |
| GET | `/api/board` | 全量快照：`tasks`（含 `attempts`、`dep_warning`）`agents`（泳道：`online/busy/health/current_task/queue/counts`）`plans` `coordinators` `active_coordinator` `counts` |
| GET | `/api/events` | SSE 实时推送（`event: <kind>`，`id: <seq>`；支持 `Last-Event-ID` / `?since=N` 回放；15s 心跳注释） |
| GET | `/api/tasks/{id}` | 单任务（含 attempts） |
| POST | `/api/tasks` | 建卡：`{title, brief?, acceptance[], assignee?, deps?, priority?}` → 201 |
| PATCH | `/api/tasks/{id}` | `{action:"cancel"\|"retry"}` 或改 `title/brief/acceptance/assignee/deps/priority` |
| POST | `/api/tasks/{id}/unblock` | 前置失败时人工解除阻塞：默认移除全部未 done 依赖；`{remove_deps:[...]}` 只移除指定项 |
| POST | `/api/tasks/{id}/manual-receipt` | 人工补录回执：`{summary?, raw_reply?, evidence[]}` → 强制 `needs_review`（`result.source="manual"`） |
| GET | `/api/plans/{id}` | 单方案 |
| POST | `/api/plans/request` | `{goal, tasks?, summary?}` → 校验 → `proposed` / `invalid` / `clarifying`（manual 模式：给 `tasks` 即草案） |
| POST | `/api/plans/{id}/clarify` | `clarifying`/`invalid` 时补 `tasks` 再校验 |
| POST | `/api/plans/{id}/confirm` | **确认闸**：`{selected?:[temp_id...], overrides?:{temp_id:{...}}, detach_deps?:["t2" \| "t2:t1" \| {task,dep}]}`；依赖闭包不满足 → **409 `dependency_closure_violation`**；通过 → `approved` + 建卡入队 |
| POST | `/api/plans/{id}/reject` | 驳回方案 → `rejected` |
| POST | `/api/review/{task_id}` | 验收：`{decision:"accept"\|"reject", notes?, checks?}` |
| GET | `/api/coordinators` | 协调者列表 + 探活 |
| PUT | `/api/coordinators/active` | `{id}` 切换当前协调者（未实现槽位 health 报红、`/api/plans/request` 返回 503） |

- 错误体：`{"error": "...", ...}`；状态码 400/404/409/503。
- 请求头 `X-WB-Actor` 或 body `by` 可指定审计 actor（默认 `user`）。
- 审计 `events.jsonl` 每行固定 8 字段：`{ts, kind, task_id, attempt_no, plan_id, coordinator_id, actor, payload}`；kind 覆盖 `task.created` / `task.blocked` / `task.unblocked` / `task.cancelled` / `task.retry` / `task.done` / `task.requeued` / `task.failed` / `task.updated` / `dispatch.dispatching` / `dispatch.sent` / `dispatch.reply` / `dispatch.failed` / `receipt.manual` / `review.done` / `recovery.reconciled` / `plan.clarifying` / `plan.proposed` / `plan.invalid` / `plan.confirmed` / `plan.rejected` / `coordinator.switched`。

### 确认闸（硬编码）

- 协调者**没有任何派发接口**：只有 `POST /api/tasks`（父亲手动建卡）与 `POST /api/plans/{id}/confirm`（父亲确认草案）能建卡入队。
- `/confirm` 二次校验勾选子集依赖闭包：`t2` 依赖 `t1` 而只勾 `t2`（且未显式 `detach_deps`）→ 409 并列出 `violations`，**一张卡都不建、方案仍为 `proposed`**。
- 校验器（request/clarify/confirm 共用）：数量上限 50、schema、assignee 合法、acceptance 非空、deps 存在、无环。

### 协调者注册表（`coordinators.json`）

- 默认启用 `manual`（父亲自拟 `tasks` 草案）；预留槽位：`antigravity-sdk` / `openai-compatible` / `http-json` / `ag-ui` / `mcp` / `antigravity-cli`（`enabled:false`，阶段 B 未实现，health 如实报红）。
- `PUT /api/coordinators/active` 热切换并写回 `coordinators.json` 的 `active` 字段；切换事件 `coordinator.switched`。

## 5. 执行者适配器（`wb_adapters.py`）

- `DSHAdapter`（**吾儿 · DSH**，`woek-dispatch` `127.0.0.1:19391`）：真实适配器。
  - `health()` → `GET /health`：`ok` 需同时满足 `ok:true`、`code_rev>=2`、`agents_error:null`、目标会话 `session-360bef2b-b224-405b-9968-5ec3e2bd8855` 在 `agents` 列表。
  - `probe_busy()` / `cursor()` / `poll()` → 子进程调 `dsh_transcript_helper.py`（venv python + zstandard 跨帧解 `~/.dsh/sessions/--D-woek--/<sid>/session.v4.jsonl.zstd`）：
    - `cursor` = 当前最大 `seq`；
    - `poll` 只扫 `seq > cursor_before` 的 `user/message`，优先按 `source.dispatchId == dispatch_id` 匹配、次之 anchor 文本，截取到其后第一个 `turn/end` 之间的 `assistant/message` 文本；
    - `busy` = 存在未结束 turn（`turn/start` 晚于最后 `turn/end`）或最后 `turn/end` 之后仍有待消费的人类/派活消息（`user/message` 或 `agent/inbox/spliced.inserted` 的 `source.kind ∈ user / woek-dispatch / 缺省`）。
  - `send()` → `POST /dispatch`，正文按设计稿 §5.1：首行 `[工作台任务 T-xxx | 第 N 轮 | 锚 ⟨wb:xxxxxxxx⟩]` + 任务/说明/验收标准 + `---WORKBENCH-RECEIPT---` 尾块模板；带 `dispatch_id` 幂等。
  - 回执解析：优先取 `---WORKBENCH-RECEIPT--- ... ---END-RECEIPT---`（`task_id/status/artifacts/verify`）；漏写尾块则降级把游标后回复全文归入 `summary`（`receipt_found=false`），仍进 `needs_review` 交人工核验。
- `MockAdapter`：自测用（可编程在线/忙碌/发送失败/回复）。
- `UnimplementedAdapter`：`nizi`（逆子 · WorkBuddy）/ `shuzi`（竖子 · QwenWork）占位——阶段 B 未接，health 报 `adapter not implemented in phase B (slot reserved)`，调度器不会派发（前置缺一即不可用）。

## 6. TencentDB 记忆过滤前置核查（2026-12-21）

- **写入侧链路**：`POST /capture` → `gateway/server.ts:576 handleCapture` → `core/tdai-core.ts:270 handleTurnCommitted` → `core/hooks/auto-capture.ts performAutoCapture` → `checkpoint.captureAtomically` → `core/conversation/l0-recorder.ts` → `.filter((m) => shouldCaptureL0(m.content))` → L0 JSONL；L1 抽取走 `utils/sanitize.ts:135 shouldExtractL1`（先调 `shouldCaptureL0`）。归档批量灌入 `能力区\TencentDB记忆\脚本\ingest_conversations.py` 也最终 `POST /capture`。
- **核查结论：`[工作台任务 T-xxx]` 前缀拦截目前不存在、未生效。**
  - `utils/sanitize.ts:112 shouldCaptureL0` 只过滤 `isFrameworkNoise`（`(session bootstrap)`、`A new session was started via`、`✅ New session started`、compaction flush 等）与 `/` 开头命令；`isFrameworkNoise` 无工作台前缀规则。
  - 在网关源码 `C:\tool\tdai-install\node_modules\@tencentdb-agent-memory\memory-tencentdb\src`、`能力区\TencentDB记忆\脚本\`、`ingest_conversations.py`、DSH `dsh-memory-plugin/index.js`、`qwenwork_inject.js` 中检索 `工作台任务` / `WORKBENCH` / `[工作台`：**0 命中**（仅 `memory_board.py` 的 CSS 类名 `.kpi-wb` 无关）。
  - `l1_dispatch_instruction_scan.py` 只是对已入库「派活被抽成父亲长期指令」的只读观测器，不是写入拦截。
- **建议拦截点（唯一咽喉）**：`utils/sanitize.ts` 的 `shouldCaptureL0(text)` 增加前缀规则 `^\[工作台任务\s+T-\d{8}-\d{3}`（可同时拦 `---WORKBENCH-RECEIPT---` 尾块），一处同时覆盖 L0 落库与 L1 抽取；归档灌入侧可加同规则跳过。改网关 TS 需按 ESM 纪律用 `.mts` 验证并重启网关（本轮按任务书只核查，未改生产记忆链路）。
- 工作台自身已保证：所有派活正文首行以 `[工作台任务 T-...` 开头、DSH 插件带 `source.kind=woek-dispatch`；在过滤上线前，已入库污染仍按既有口径走 `action=manual-purge` 清理。

## 7. 自动化自测

```bash
cd /d D:\woek\能力区\多agent工作台
python selftest_wb.py
```

覆盖 12 组：阶段 B 的 8 组（状态机流转、依赖阻塞/解锁/失败告警/重试、确认闸闭包、重启对账不重发、人工补录与轮次隔离、回执解析、HTTP REST+SSE、DSH 真实转录只读）+ 阶段 D 的 2 组（外部指挥官热切换 mock、nizi 适配器只读）+ 阶段 E 的 2 组（antigravity-cdp 探活、`/api/chat` 与 AG-UI `/agent` SSE）。末尾输出 `SUMMARY PASS=n FAIL=0`。

## 8. 当前状态与边界（2026-12-21）

- 服务在 `127.0.0.1:8096` 启动；`GET /health` 实测：`bridges.wuer.ok=false`（19391 未开，DSH 未运行，`detail` 如实报 bridge unreachable），`bridges.nizi/shuzi.ok=false`（占位）；`coordinator.active=manual, ok=true`；`db.journal_mode=wal`。
- 真实 19391 端到端派活**未做**（DSH 未启动）；`DSHAdapter` 的转录读取（cursor/busy/poll）已对真实会话转录只读验证通过（历史派活 `bridge-e2e-20261114-001` → `done`, `raw_reply="OK"`）。
- 未改 Dojo 40 个演示页；未重启 WorkBuddy / QwenWork / DSH；未改 TencentDB 生产代码。
- 阶段 C（2026-12-21 完成）：
  - 新增 `workbench.html`（单文件前端，线框 v2 全部交互：三栏任务板含阻塞/失败态、草案卡勾选联动与行内改派/修改/依赖闭包提示/显式解除依赖、泳道桥健康度与排队预览、任务详情验收抽屉含逐条核对/人工补录回执/通过/打回重派/重试/取消/解除异常依赖/轮次历史），接通真实 REST + SSE（EventSource 监听 22 类事件，断线 5s 轮询兜底）。
  - `wb_server.py` 新增 `GET /workbench`（同一份 HTML）、CORS 允许 3000、SSE 断连静默。
  - 新增 `dojo_gateway.py`：3000 端口网关，`/workbench` 直接返回本地 HTML，其余（Dojo 页面 / `_next` 静态资源 / HMR WebSocket）反代到 3001；Dojo 仓库零改动。
  - Dojo 源码取自 GitHub `ag-ui-protocol/ag-ui`（`D:\woek\产物区\外部仓库\ag-ui`），仅运行 `apps/dojo`。
  - 验证：临时实例 8097 端到端 17 项 PASS（含 CORS 预检、SSE 事件与 `?since=0` 回放、确认闸 409、解除依赖确认、人工补录、打回 R2、验收解锁下游、SSE 断开无 traceback）。

## 9. 阶段 D（外部最高指挥官 + 逆子执行者适配器，2026-12-21）

### 9.1 外部最高指挥官适配器（`wb_coordinators.py`，协议 `woek-coordinator/1`）
- `http-json`：`POST {base}/plan`（`config.url` 可为 `http://host/plan` 或 base），`GET {base}/health`（可选，404/405 按可达处理）。
- `openai-compatible`：`GET {base_url}/models` 探活 + `POST {base_url}/chat/completions` 出草案；要求模型只输出 JSON（summary / tasks / questions / thread_id）；`thread_id` 续接时保留消息历史（内存，最多 20 条 thread）。
- `antigravity-sdk`：`google-antigravity` Python SDK 只读模式（`Agent` + `LocalAgentConfig(system_instructions=...)`，默认策略禁止 run_command）；**包未安装时 health 如实报红并提示 `pip install google-antigravity`，不抛异常**；`request_plan` 返回 503 coordinator unavailable。
- `ag-ui` / `mcp` / `antigravity-cli` 仍为保留槽位（health 报红 implemented=false）。
- `wb_core.request_plan`：外部协调者请求体 `{protocol, goal, thread_id?, clarifications?, board:{tasks,agents}, constraints}`；返回 `tasks` → `_validate_plan_items` 校验 → `proposed/invalid`；仅返回 `questions` → `clarifying`（存 `thread_id`）。
- `wb_core.clarify_plan`：外部协调者接受 `{answers: "..." | [...]}`（亦兼容 `clarifications/reply/message`），携 `thread_id` + `previous_questions` 再调 `/plan`，响应更新同一方案（`clarifying → proposed/invalid`）。
- 热更新：`PUT /api/coordinators/{id}`（`{name?, enabled?, config?, kind?}`）同时落库与 `coordinators.json` 并清健康缓存；`PUT /api/coordinators/active {id}` 热切换；`enabled=false` 时 `request_plan/clarify` 返回 503 coordinator disabled。健康探测带 2.5s 缓存，`request_plan` 强制 fresh。
- 确认闸不变：外部指挥官只出草案，`POST /api/plans/{id}/confirm` 仍强校验依赖闭包。

### 9.2 逆子（nizi）执行者适配器（`wb_adapters.py:NiziAdapter` + `wb_nizi_cdp.mjs`）
- `health`：直接只读探 `http://127.0.0.1:9223/json/version` + `/json/list`；用 `is_main_workbuddy_target/filter_cdp_targets` 过滤 `windowKind/windowAppId=office` 预览页、`data:` 页与其它非 main 独立窗口，只认主对话框；并检查 node / `wb_cdp_drive.mjs` / `wb_mcp_server.py` 就位。
- `probe_busy` / `cursor` / `poll`：只读助手 `wb_nizi_cdp.mjs`（Node + CDP Runtime.evaluate，不点击不键入）：读 `.cr-send-button` 的 `--sending/--stop`、可见「停止」按钮、`.cr-agent__processing-status` 判忙；读 `.cr-document[data-root-id]` 与 `.cr-document__virtual-item[data-index]` 做游标（`wbdom|<root>|<maxIndex>|<hash>`）；poll 按 `dispatch_id` 派生的 `⟨wb:xxxxxxxx⟩` 锚（或 workbench anchor）定位用户消息，取其后助手消息 `.cr-agent__body-row` 正文，仍在生成则 `running`，结束后 `parse_receipt` 解析回执。
- `send`：复用 WorkBuddy 桥 `python wb_mcp_server.py --send <text> --dispatch-id <id> --source-kind woek-workbench`（内部调钉版 `wb_cdp_drive.mjs` 真发 + 三见证）；**不改钉版文件**：给子进程 `WB_CDP` 指向 `NiziAdapter` 内置的临时过滤代理（`_CdpFilterProxy`，`/json/list` 过滤掉 office 预览页，其余透传 9223），驱动 `find` 主对话框自然命中。
- 派活正文：`build_natural_dispatch_text` —— 自然对话风格（"逆子，父亲这边有个任务想请你帮忙处理一下…"），**不走 `[工作台任务 T-xxx | …]` 排单格式**；仍保留任务编号/轮次/回执锚/验收标准与 `---WORKBENCH-RECEIPT---` 尾块模板。
- 竖子（shuzi）仍为阶段 B 占位（`UnimplementedAdapter`，health 报红）。

### 9.3 自测（`python selftest_wb.py`，10 组）
- 新增 `coordinators_hot_switch_mock`：本地 mock `http-json` 与 `openai-compatible` 两档案 → 热切换、各出一份草案（不同拆解）、两者澄清闭环（`thread_id` 续接）、确认闸部分勾选 409 + `detach_deps` 建卡、全选下游 blocked、`antigravity-sdk` 未安装优雅报红 + 503、禁用/恢复热更新。
- 新增 `nizi_adapter_readonly`：过滤单测（office/data/非主窗口剔除）、自然派活正文单测、对真实 9223 只读 `health` + `probe_busy` + `cursor` 实测（不发任何消息）。
- 结果：`SUMMARY PASS=10 FAIL=0`。

### 9.4 阶段 D 实测状态
- 8096 已重启生效（`/health` version=`0.3.0-phaseD`）；`bridges.nizi.ok=true`（main dialog: WorkBuddy; office preview filtered=0），`shuzi.ok=false`（占位），`wuer.ok=false`（19391 未开）。
- `/api/coordinators`：`manual ok=true`；`http-json` / `openai-compatible` health=false（config.url / config.base_url 未配置，enabled=false）；`antigravity-sdk` health=false `google-antigravity SDK 未安装（请 pip install google-antigravity）`；其余槽位 implemented=false。
- 注：生产 `active` 协调者在 14:44 由前端 UI 切到 `antigravity-sdk`（enabled=false、包未装），故 /health 里 coordinator 显示该项红；如需手动模式在页面顶部下拉切回 manual。


## 10. 阶段 E（Antigravity 桌面端 CDP 接入最高指挥官，2026-12-21）

### 10.1 `agy_cdp_drive.mjs`（新增，默认 CDP 9224）
- 命令：`probe | cursor | send <文件> | poll --cursor C [--wait ms] | list [--cdp URL] [--json]`，可用 `AGY_CDP` / `AGY_TYPE_MS` 环境变量覆盖。
- 真实 DOM 选择器：`[data-testid="agent-input-box"]`、`[contenteditable="true"][aria-label="Message input"]`、发送键 `[data-testid="chat-composer-send-wrapper"] button` / `[data-testid="send-button"]`、停止键 `[data-testid="chat-composer-stop"]`、用户消息 `[data-testid="user-message"]`、助手回复 `[data-testid="agent-response"] > [data-testid="planner-response-text"]`。
- 纪律：生成中（stop 按钮可见 / pending）一律 `status=busy` 拒发，**不点停止、不打断**；逐字 trusted `Input.dispatchKeyEvent` 键入（不用 execCommand）；清空草稿只 Ctrl+A→Delete；发送前记录 DOM 游标 `agy|<user>|<agent>|<hash>`；`poll` 只认游标之后新出现的回复，仍在生成报 `running`，结束才 `done`。
- **默认 9224 连不上只报错（exit 2），绝不强杀/自动重启 Antigravity**。当前运行中的实例若用随机调试口（如 52517），可用 `--cdp` 只读探活，但不要用真实窗口做发送消息测试。

### 10.2 `antigravity-cdp` 协调者（`wb_coordinators.py: AntigravityCdpCoordinator`）
- `config`：`cdp`（默认 `http://127.0.0.1:9224`）、`timeout_s`（默认 240）、`node`、`type_ms`（默认 12）。
- `health()`：调 `probe`，未开时 `ok=false` + `detail=CDP unreachable ...9224` + `hint=请父亲手动关闭 Antigravity，再运行 启动Antigravity-带调试口9224.cmd ...`；已开时回报 `counts/cursor/busy/conversation`。
- `chat()`：probe → busy 拒发 → 记录 cursor → 临时文件传 `send` → `poll --cursor --wait` 取本轮新回复；返回 `{reply, thread_id, meta}`；busy 映射 409，其余失败 502。
- `plan()`：包 `PLAN_SYSTEM_PROMPT + build_llm_user_prompt(req)` 并要求只返回 `woek-coordinator/1` JSON。解析出非空 tasks 或 questions → 正常进确认闸；解析失败 → 返回 `{state:"plain_reply", reply}`，**由 wb_core 直接展示为普通回复，不建 plan 行、不建卡、不入队**。
- `coordinators.json` / `DEFAULT_COORDINATORS` 已注册该档案（enabled=false，不擅自设为 active）。

### 10.3 服务与前端
- `wb_core.chat(body, actor)`：调当前（或指定）协调者 `chat()`，只回文本；`enabled=false` / health 红 → 503；manual 无 chat → 502；发 `chat.reply` 审计事件。
- `wb_core.request_plan/clarify_plan`：识别 `plain_reply` → 发 `plan.plain_reply` 事件并返回 `state=plain_reply`，不建 plan 行。
- `wb_server.py`：`POST /api/chat`（普通对话）；`POST /agent` 标准 AG-UI 兼容 SSE（`RUN_STARTED → TEXT_MESSAGE_START → TEXT_MESSAGE_CONTENT → TEXT_MESSAGE_END → RUN_FINISHED`，失败 `RUN_ERROR`），字段 camelCase（`threadId/runId/messageId/delta`），不引入 starlette/ag_ui 依赖。版本升 `0.3.0-phaseE`。
- `workbench.html`：中栏新增「普通对话 / 生成方案」切换，默认普通对话；普通对话调 `/api/chat` 直传回复（manual 会明确提示不支持）；生成方案保持确认闸流程；`plain_reply` 与 SSE `chat.reply`/`plan.plain_reply` 均渲染为 bot 气泡并按 sig 去重。

### 10.4 手动启动脚本
- `启动Antigravity-带调试口9224.cmd`：**不自动执行**；只检查 9224 是否被占、是否已有 Antigravity 进程；若已在运行则提示父亲手动关闭后再跑（**不含 taskkill / Stop-Process**）；确认空闲后才 `start "" Antigravity.exe --remote-debugging-port=9224`。带 `/check` 参数只做只读检查。文件为 UTF-8 + CRLF（首行 `chcp 65001`）。

### 10.5 阶段 E 实测
- `python selftest_wb.py`：**SUMMARY PASS=12 FAIL=0**。新增两项：`antigravity_cdp_probe`（9224 未开如实报红 + 启动提示；对随机端口 52517 只读 probe 成功：`counts={user:5,agent:5}`、`cursor=agy|5|5|bb00e2f82057`；脚本强杀关键字静态检查）；`chat_and_agui_sse`（`/api/chat` 200、`/agent` 五事件顺序与字段、空消息 RUN_ERROR、`plain_reply` 后 tasks/plans 数量不变、manual chat 被拒）。
- 8096 已重启：version=`0.3.0-phaseE`、db journal_mode=wal（PID 会随宿主重启变化，以 /health 为准）；`/api/coordinators` 已出现 `antigravity-cdp`（enabled=false、health=false 提示 9224 启动）。
- `8096/workbench` 与 `3000/workbench` 均 200（同字节数 60894B）；CORS OPTIONS 204；Dojo 原仓库零改动。
- 边界：未强杀/重启任何 Antigravity 客户端；生产 active 仍为 `antigravity-sdk`（前端 UI 此前切换），需父亲在页面顶部下拉切到 `antigravity-cdp` 并用 9224 启动后才会转绿；**未向真实反重力窗口发送任何测试消息**。


## 11. 三档自动验收引擎（T-20261221-004，2026-12-21）

### 11.1 设置接口
- `GET /api/settings/review-mode` → `{mode, max_auto_retries}`；`PUT /api/settings/review-mode` 可热更新（字段 `mode` ∈ `manual|rule|coordinator`，`max_auto_retries` 整数 0..10，默认 2）。
- 持久化在 `meta` 表的 `review_mode` / `max_auto_retries` 两键，重启/换实例仍生效；`/health` 新增 `review_mode` 字段便于观测。
- `manual`（默认）：任务进 `needs_review` 只记 `review.auto.started` 审计，状态不动，交父亲在验收抽屉人工通过/打回。

### 11.2 rule 模式（客观断言）
- 验收标准支持结构化断言：`acceptance[]` 里的 `{"text":"...", "check":{"type":"file_exists|reply_contains|http_ok", ...}}`。
  - `file_exists`：`path`/`target`，可带 `min_bytes`；相对路径按本包目录解析。
  - `reply_contains`：`text`/`value`/`target`，在本轮回执 `raw_reply + summary` 中查子串。
  - `http_ok`：`url`、`method`、`expect_status`、`timeout_s`。
- 进入 `needs_review` 时逐条核对：全部通过 → 自动 `accept → done` 并 `_unblock_dependents` 解锁下游；未定义结构化断言或有任一失败 → 写 `attempts[].review`（decision=`manual_required`）留 `needs_review` 交人工，不自动打回。

### 11.3 coordinator 模式（规则 + 指挥官评审）
- 先跑同一套规则断言（结果作为评审输入），再取**当前 active 且 enabled、health 通过**的指挥官，调其 `chat()` 发 `REVIEW_SYSTEM_PROMPT`，要求返回 JSON `{decision: accept|reject, checks:[...], notes}`。
- `accept` → 自动 `done`；`reject` 且 `attempt_no <= max_auto_retries` → 自动打回重派（`attempts[].state='rejected'`、任务 `queued` 新轮次、发 `task.requeued`）；`attempt_no > max_auto_retries` → 写 decision=`max_auto_retries` 的 review，**强制停在 needs_review** 交人工，防止无限重派死循环。
- 指挥官不可用 / 未启用 / 返回非 JSON / decision 非法 → 一律 `manual_required` 留人工，不猜、不重派。

### 11.4 审计与触发时机
- 两条进入 `needs_review` 的路径都入队：桥回执 `_apply_poll_locked`（source=bridge）与人工补录 `manual_receipt`（source=manual）。
- 实际评审在 `tick()` 的 `_tick_review()` 里做（不在持锁的 poll 里做网络调用），事件：`review.auto.started / review.auto.rule / review.auto.accepted / review.auto.rejected / review.auto.deferred / review.mode.changed`，并复用 `review.done / task.done / task.requeued`。
- 全程写入 `attempts[].review`（带 `auto:true`、`by:auto:<mode>`、`checks`），`events.jsonl` 保持固定 8 字段。

### 11.5 自测与实测
- `python selftest_wb.py`：**SUMMARY PASS=14 FAIL=0**（在阶段 E 的 12 组上新增 2 组）。
  - `review_mode_settings_and_rule`：设置持久化（换 Core 实例读同一 data_dir 仍为 rule/3）、非法 mode 400、rule 全过自动 done + 解锁下游 blocked、断言失败留 needs_review。
  - `review_mode_coordinator_and_retry_cap`：mock 指挥官 accept → 自动 done；连续 reject → attempt 1→2→3 重派，attempt 3 时 decision=`max_auto_retries`、强制停 needs_review，验证防死循环。
- 8096 重启实测：`/health` version=`0.3.1-review-engine`、`review_mode={mode:manual, max_auto_retries:2}`；GET/PUT 设置接口 200、非法 mode 400，测试后已恢复默认 manual/2。
- 边界：默认 manual，不擅自替父亲启用自动验收；`coordinator` 模式只调 `chat()` 评审，**没有任何派发权限**；确认闸 `POST /api/plans/{id}/confirm` 仍是建卡唯一入口。
- 旁注：本轮发现另一路新增的 `wb_launchers.py` / `/api/launchers` 路由中 `wb_server.py` 调用 `core._emit(...)`，但 `Core` 只有 `emit()`，该调用被 try/except 静默吞掉——不属本任务范围，未改动，仅记录待父亲定夺。



## 12. 前端三档验收开关与自动核验展示（T-20261221-005，2026-12-21）
- `workbench.html` 战情态势条新增「验收模式」三档切换（人工验收 / 规则自动 / 指挥官全自动），`PUT /api/settings/review-mode` 实时生效；`refresh()` 并行拉取 `/api/settings/review-mode` 存入 `state.reviewMode`，`renderReviewMode()` 渲染当前档位与重试上限，切换时禁用按钮防连点并在成功后 toast + 刷新。
- 任务详情抽屉：验收标准项按 `autoCheckFor(lastAtt, idx)` 显示 ✓ 自动通过 / ✗ 自动失败 / 待核验 标记（对应 `review.checks`）；本轮回执区与轮次历史展示评审者 `autoVerifierLabel()`（`auto:rule` / `auto:coordinator` / `coordinator:<id>` / 人工）、理由 `notes` 与逐条 `reviewChecksHtml()`；`max_auto_retries` 决策显示「达上限·待人工」。
- SSE 新增订阅 `review.mode.changed / review.auto.started / rule / accepted / rejected / deferred`，自动验收流转会触发前端刷新。
- JS 语法 `node --check` 通过；实测 8096/health、8096/api/settings/review-mode、3000/workbench 均 200（HTML 104,046B），模式切换往返 rule→manual 持久化正确；`selftest_wb.py` 仍 PASS=14 FAIL=0。
- 8096 改为**无窗口静默重载**：`pythonw.exe wb_server.py` + `DETACHED_PROCESS|CREATE_NEW_PROCESS_GROUP|CREATE_NO_WINDOW`，stdout/stderr 重定向到 `系统数据区\多agent工作台\server-silent.log`（旧日志轮转 `.prev.log`），不再弹黑框。启动脚本留痕在 `临时文件区\草稿\reload_wb_silent.py`。
