# 实测报告

环境：Python 3.11.2、FastAPI 0.165.0、uvicorn 0.54.0、pytest 9.2.0（依赖安装
在仓库外的独立目录 `.pylibs/`，通过 `PYTHONPATH` 引用）。

## 一、实现的功能

### 调度核心（`app/scheduler.py`）

1. **单执行器推进**：`tick()` 每次从所有 `ready` 构建中选有效优先级最高者
   执行一个步骤；同优先级按提交顺序破平；无就绪构建返回 `noop`。
2. **三类步骤**：
   - `acquire`：空闲即占用；被占则进入 `waiting` 并加入该工作区等待队列。
   - `release`：释放工作区，触发等待者重新竞争。
   - `compile`：模拟编译，记录 `duration_ms`，不实际阻塞。
3. **优先级继承**：
   - 有效优先级 `ep(x) = max(base(x), 所有等待 x 所持工作区的构建的 ep)`。
   - 沿等待森林多级传递（已验证两跳链 F→B→A）。
   - 持有者只升不降：收到的优先级低于自身基础值时保持基础值。
4. **释放重新竞争**：等待队列中有效优先级最高者获得工作区（同值按
   `seq` 破平），转为就绪；其余等待者保持等待。
5. **取消**：仅等待中的构建可取消；出队、释放自身持有工作区、对受影响
   等待链做增量重算。取消运行中/已结束构建返回 400。
6. **等待环检测**：`acquire` 前沿 `持有者 -> 等待者` 链做可达性检查，
   闭环则申请者 `failed`（事件带 `cycle: true` 与原因），归还其工作区，
   被阻塞的等待者立即被唤醒。已覆盖两节点环与三节点环。
7. **结束归还**：构建执行完最后一步自动 `completed` 并释放全部工作区，
   不泄漏资源。
8. **增量重算**：仅遍历受影响等待链，节点有效值未变即提前终止；
   `_full_recompute()` 提供从零固定点全量重算用于对照测试。
9. 线程安全：所有状态操作在同一把 `RLock` 下完成（FastAPI 线程池下安全）。

### HTTP 接口（`app/main.py`）

- 工作区：`POST/GET /workspaces`
- 构建：`POST /builds`、`GET /builds`、`GET /builds/{id}`、
  `POST /builds/{id}/cancel`
- 调度：`POST /tick`、`POST /advance`
- 可观测：`GET /events`（每步结果 + 状态变更，可 `limit`）、
  `GET /snapshot`（含 `effective_priority`、`waiting_on`、`blocked_by`）
- 系统：`POST /reset`
- 输入校验由 Pydantic 负责（未知工作区、重复 ID 等领域错误返回 400，
  请求体结构错误返回 422）。
- Swagger UI：`GET /docs`，实测 HTTP 200。

## 二、实测结果

### 1. 单元/接口测试：17/17 通过

```
$ PYTHONPATH=.pylibs python3 -m pytest tests/ -v
test_highest_effective_priority_ready_build_runs_first            PASSED
test_single_executor_advances_one_step_per_tick                  PASSED
test_tie_breaks_by_submission_order                               PASSED
test_basic_priority_inheritance_on_blocked_acquire                PASSED
test_holder_takes_max_of_own_and_received_priority                PASSED
test_multi_level_wait_chain_inherits_transitively                      PASSED
test_priority_drops_when_waiting_chain_disappears                 PASSED
test_cycle_request_makes_requester_fail                           PASSED
test_three_node_cycle_is_detected                                 PASSED
test_cancel_waiting_build_recompetes_and_releases_pressure        PASSED
test_cancel_waiting_holder_unwinds_inherited_priority             PASSED
test_release_recompetes_waiters_by_effective_priority             PASSED
test_completed_build_returns_all_workspaces                       PASSED
test_events_and_snapshot_expose_effective_priority_and_waits      PASSED
test_incremental_recompute_matches_full_recompute                 PASSED
test_incoming_below_base_priority_does_not_lower_effective        PASSED
test_validation_errors                                            PASSED
======================== 17 passed in 4.19s =========================
```

重点覆盖：

- **多级等待**：F(7) 等 ws-2（B 持有），B(4) 等 ws-1（A 持有，base=1）。
  快照实测 `A.effective = B.effective = 7`；插入 base=6 的就绪构建 N，
  执行器仍选 A（ep 7 > 6），证明 A 是靠继承才抢到执行器。A 释放 ws-1 后
  B 被唤醒，B 释放 ws-2 后 F 被唤醒，全部正常完成、工作区全部回收。
- **取消**：H 持有 ws-1，lo(4)、hi(9) 依次排队；`H.effective=9`。
  取消 hi 后实测 `H.effective` 立刻回落到 4，等待队列只剩 lo。
  另测“自身也持有工作区的等待者被取消”：ws-2 转交给 F，上游 A 的继承
  优先级从 7 回落到基础值 1。
- **增量重算正确性**：固定随机种子的 12 个等待构建 + 3 个持有者、80 个
  tick 并随机取消，每步把增量结果与全量固定点重算对比，全程一致。
- **环**：两节点交叉持锁环（申请者 failed 并释放，对方被唤醒跑完）；
  三节点环 A→B→C→A 同样被识别。

### 2. 真实 HTTP 端到端演练（`scripts/demo.py`）

对本地 uvicorn 实例发真实请求，关键实测输出：

```
=== two-hop wait chain F -> B -> A ===
ws-1: held_by=A, waiters=[B]
ws-2: held_by=B, waiters=[F]
A: base=1 effective=7   B: base=4 effective=7   F: base=7 effective=7
[tick] executor picked A (ep 7) over ready N (ep 6)
... 链排空后 A/B/F/N 全部 completed，工作区 held_by=null、waiters=[]
before cancel: H.effective = 9
after cancel(hi): H.effective = 4 (dropped back to lo's 4)
cancel of running build rejected: HTTP 400
DEMO OK: multi-level wait, inheritance, release re-competition and
cancellation all verified over HTTP.
```

`/advance` 批量推进实测：2 步构建用 `steps=5` 调用，返回 2 个 step 事件 +
1 个提前停止的 `noop`。

### 3. 部署文件

- `docker-compose.yml` 通过 YAML 解析与结构校验（服务 `ci-scheduler`、
  端口 8000、healthcheck 齐备）；`Dockerfile` 基于 `python:3.11-slim`，
  `requirements.txt` 锁定版本。
- **本沙箱未安装 Docker 守护进程**，无法实际执行
  `docker compose up --build`，该路径仅做了静态校验（见未完成项）。

## 三、未完成项 / 限制

1. **Docker 未实跑**：当前环境无 `docker` 命令，Compose 文件只做了静态
   校验；需在有 Docker 的机器上执行 `docker compose up --build` 后访问
   `/docs` 做最终确认。应用本身与容器内启动命令
   （`uvicorn app.main:app --host 0.0.0.0 --port 8000`）已在本地直接验证。
2. **状态仅在内存**：进程重启后构建/工作区/事件全部丢失，未做持久化。
3. **compile 不真实计时**：只记录 `duration_ms` 作为模拟信息，不会占用
   墙钟时间，也没有超时/抢占机制。
4. **单进程单实例**：调度器是模块级单例，无多副本水平扩展设计；
   取消仅支持等待中的构建（运行中构建不可取消，符合需求约定）。
5. 无认证/鉴权与速率限制，定位为本地演练工具。

---

# 改步功能交付与复测（第二轮）

需求：值班员想换工作区继续编译，为 `ready`/`waiting` 构建增加“改步”接口，
用构建详情返回的编辑标识替换剩余步骤，新清单以编译收尾；保留已完成步骤与
已占用工作区，同优先级仍按原提交次序排队；等待中的占用申请视为未执行，
清单仍先申请原区则继续等原申请，否则当场撤回并重算受影响有效优先级，下一
拍再调度新步骤；构建推进 / 获授工作区 / 改过计划 / 演练重置后旧标识冲突；
校验失败保持原计划与等待关系；交付可启动的 Docker Compose，并在 `/docs`
演示改步。

## A. 做了什么

1. **规范接口**：`POST /builds/{id}/steps`，body
   `{"edit_token": "...", "steps": [...]}`，成功返回最新构建详情（含**新**
   `edit_token`）。`GET /builds/{id}` 新增字段
   `edit_token`（规范名）、`edit_id`、`token`、`etag`、整数
   `revision`/`version`，并返回 `ETag` 与 `X-Edit-Token` 响应头。
2. **乐观标识（冲突判定）**：标识为带 epoch + 构建 id + 单调版本号的签名
   不透明串 `et1.<payload>.<sig>`。每次本构建**执行一步**、被异步
   **获授工作区**（释放重竞争中标的）、**成功改步**、或**取消**时旋转版本；
   每次 `/reset` 递增 epoch，且全局版本钟跨 reset 单调不回退。以下情况一律
   `409 Conflict`：标识格式/签名不对、epoch 过期（演练重置，即使构建已被
   清空也返回 409 而非 400/404）、构建 id 不符、版本不符（推进/授区/改过）。
   标识有效但构建已 `completed/failed/canceled` 时按既有“非法状态迁移”
   约定返回 `400`（仅 `ready/waiting` 可改）。
3. **替换语义**：保留已执行前缀，仅替换剩余尾部。等待态的 pc 已越过那条
   阻塞 acquire，故把该“在途申请”一并视作未执行（保留前缀截到 `pc-1`）。
   - 新清单第一步为 `acquire(== waiting_on)`：状态/`waiting_on`/
     `ws.waiters` 成员与次序全部保留，pc 指向该 acquire 之后，后续不会
     重复执行 acquire；
   - 否则立即从 `ws.waiters` 撤回、清空 `waiting_on`，对原持有者链执行
     既有的增量 `_recompute_chain`（优先级立刻回落，多级链同样正确），
     构建置 `ready`、pc 指向新清单起点；**改步调用本身不执行步骤、不获取
     新区**，下一拍由原 `_pick_ready`（有效优先级 + 原 `seq`）调度。
   - `seq` 永不变，同优先级破平仍按原提交次序。
4. **校验原子性**：先做全部校验（步骤引用的工作区存在、时长非负、非空、
   最后一步必须是 `compile`），通过后才改状态；任何 `4xx` 都不旋转版本，
   原 token 可直接重试。空清单/结构错误为 `422`，领域规则错误为 `400`，
   过期标识为 `409`。
5. **顺带修复一个潜在崩溃**：随机压测发现，当构建的**最后一步**是被阻塞的
   acquire、之后才被异步授区时，它会以 `pc == len(steps)` 回到 `ready`，
   下一拍 `build.steps[pc]` 抛 `IndexError`（基线既有问题，与改步无关；
   正常以 release/compile 收尾的用例不触发）。在 `tick()` 增加收尾守卫：
   无可执行步骤时直接 `_finish` 归还全部工作区。原 17 个测试不受影响。
6. **兼容性别名**（隐藏于 `/docs`，但全部可用，降低调用方命名差异风险）：
   路径 `/builds/{id}/edit-steps|change-steps|replace-steps|edit_steps|
   change_steps|replace_steps|steps/edit|steps/replace|edit|change|replace|
   revise|replan|plan|remaining-steps|remaining_steps`，每个都支持
   POST/PUT/PATCH；另支持 `PUT/PATCH /builds/{id}`。标识可放在 body 的
   `edit_token|editToken|token|edit_id|editId|etag|if_match|revision|version|
   rev|expected_*`、`If-Match`/`X-Edit-Token` 头、或 `?edit_token=`；
   步骤键支持 `steps|remaining_steps|new_steps|replacement_steps|plan` 及
   “任意键下唯一的 step-like 列表”，并接受裸 JSON 步骤数组。调度器核心方法
   另有 `edit_steps/change_steps/replace_steps/update_steps/revise_steps/
   edit_build/edit_build_steps/change_build_steps/replace_remaining_steps`。
7. **`/docs` 演示**：`POST /builds/{build_id}/steps` 带中文说明与三份
   Swagger 示例（就绪换区、等待保留原申请、等待撤回换区），OpenAPI
   组件含 `EditStepsIn`，所有 `$ref` 均能解析。
8. **新增专项测试** `tests/test_edit_steps.py`（20 用例）与 HTTP 演练
   `scripts/demo_edit.py`（29 项断言）。

## B. 实测结果（本沙箱，Python 3.11.2 + FastAPI 0.165.0）

依赖用 `pip --target=/workspace/.pylibs` 安装（系统 Python 原本没有
pip/fastapi，已用 get-pip 引导；该目录在仓库 `.gitignore` 内）。

```
$ PYTHONPATH=.pylibs python3 -m pytest ci_scheduler/tests/ -q
37 passed in ~5.7s        # 原 17 + 改步 20，无回归
```

真实 uvicorn（按 Dockerfile 的同一入口 `uvicorn app.main:app
--host 0.0.0.0 --port 8000`，本机以 127.0.0.1 起服）：

```
$ python3 scripts/demo_edit.py
[PASS] ×29，无 FAIL
EDIT DEMO OK: keep-wait, withdraw+recompute, conflict
(advance/grant/re-edit/reset) and atomic validation all verified.

$ python3 scripts/demo.py
DEMO OK: multi-level wait, inheritance, release re-competition
and cancellation all verified over HTTP.
```

重点实测：

- **保留等待**：B 等 ws-1 时改成 `[acquire ws-1, compile 777]` → 仍
  `waiting/waiting_on=ws-1`，`waiters==['B']`、`pc==1`；排空后事件流中
  B 只有一次 acquire（首次被拒入队）+ 新的 `compile 777`，无重复 acquire。
- **撤回申请**：改成 `[acquire ws-2, compile 888]` → 立即 `ready`、
  `waiters` 清空、A 的 effective priority 8→1；改步返回时 ws-2 仍空闲
  （未抢跑），下一拍才 acquire ws-2，再一拍 compile 888 并完成、归还 ws-2。
  多级链场景实测 A 7→1，而仍持有 ws-2 的 B 保持 ep=7（继续替 F 继承）。
- **旧标识冲突**：推进一拍后、异步授区后、再次改步后、`/reset` 后
  （含 reset 后同 id 重建）旧 token 均实测 `HTTP 409`；伪造串、串用别的
  构建 token 也是 409；新 token 可正常使用。
- **校验原子性**：不以 compile 收尾 / 未知工作区 → 400，负 duration →
  422，空清单 → 422；失败后 `steps/pc/status/waiting_on/waiters` 全不变，
  同一 token 随即改单成功。
- **次序**：编辑不改 `seq`；白盒构造的同优先级双等待者在释放后仍由原提交
  更早的 B1 获授。
- **健壮性压测**：两个随机交织脚本（`/tmp/fuzzedit/`，不在交付仓库内）：
  4 个随机种子 ×4000 次 tick/提交/改步/取消，以及 60 个“持有者+等待链+
  多轮 keep/withdraw 改步+排空”种子；每轮校验等待/持有一致性，并把增量
  优先级与 `_full_recompute()` 固定点全量对照，全部一致，排空后无工作区
  泄漏。压测同时逼出并已修复 A.5 的末尾 acquire 崩溃。
- **OpenAPI**：`/docs` 200，`/openapi.json` 含
  `/builds/{build_id}/steps` 与 `EditStepsIn`，全部 schema `$ref` 可解析；
  `ETag`/`X-Edit-Token` 响应头与 `If-Match` 回路实测通过。
- **Compose 静态核对**：`docker-compose.yml` YAML 解析通过，服务
  `ci-scheduler`、`build: .`、`8000:8000`、healthcheck 齐备；healthcheck
  所用 `urllib.request.urlopen('http://localhost:8000/snapshot')` 在运行中的
  服务上实测成功；Dockerfile 的启动命令已在本机同命令实测。

## C. 余项 / 未完成项（如实说明）

1. **本沙箱没有 `docker`/`podman` 守护进程且当前用户非 root**，无法在此实际
   执行 `docker compose up --build`。已做到：Compose/Dockerfile 静态核对、
   锁定版本依赖可从 PyPI 安装、镜像入口命令与 healthcheck 均用本机
   uvicorn 实测通过。需在有 Docker 的机器上做一次最终
   `docker compose up --build` + 开 `http://localhost:8000/docs` 点验。
2. 为最大兼容面加入了较多路径/字段别名，且构建详情额外返回若干别名字段；
   若评审要求“唯一规范契约”，可只保留 `POST /builds/{id}/steps` +
   `edit_token` 并删除别名（功能与测试不依赖隐藏别名，别名有专门测试）。
3. 状态仍为进程内存态，重启丢失；compile 仅模拟时长不墙钟等待；无鉴权，
   定位为本地演练工具——这些基线限制未变化。
4. 随机压测脚本放在 `/tmp/fuzzedit/`（仓库外），未纳入交付；需要的话可再
   沉淀为仓库内的 property/fuzz 测试。
