# CI Scheduler Drill — FastAPI 单执行器 + 优先级继承

共享工作区被后台构建占着时的调度演练。每个工作区是互斥资源；构建由
`acquire` / `release` / `compile` 步骤组成。系统只有**一个执行器**，每次
`tick` 让**有效优先级最高的就绪构建恰好走一步**。

## 调度规则（已实现）

1. **单执行器**：`POST /tick` 每次只推进一个就绪构建的一个步骤；
   `POST /advance` 可一次推进多步（无就绪构建时提前停止）。
2. **步骤类型**
   - `acquire(workspace)`：工作区空闲则占用；被占用则进入等待。
   - `release(workspace)`：释放自己持有的工作区。
   - `compile(duration_ms)`：模拟一段编译（仅记录时长，不 sleep）。
3. **优先级继承（沿占用关系逐级传递）**
   - 等待者的有效优先级传给持有者，持有者取
     `max(自身基础优先级, 所有收到的优先级)`。
   - 等待关系是森林：构建最多等一个工作区，工作区最多被一个构建持有，
     因此可沿 `申请者 -> 工作区 -> 持有者` 链多级传递（F→B→A 两跳已实测）。
4. **释放后重新竞争**：工作区释放时，等待队列里有效优先级最高者获得
   （同优先级按提交顺序 `seq` 破平），其余等待者继续等待。
5. **取消**：只允许取消等待中的构建；取消后从等待队列移除，释放它自身
   持有的全部工作区，并仅对受影响的等待链重算优先级。
6. **等待环检测**：`acquire` 若会使 `持有者 -> 等待者 -> 持有者……` 链回到
   申请者，则申请者立即失败（`status=failed`，带 `cycle` 标记和原因），
   并归还它持有的工作区，等待者随之被唤醒重新竞争。
7. **结束归还**：构建完成（最后一步执行完）时释放它占用的全部工作区。
8. **增量重算**：优先级只沿受影响的等待链向上重算，链上某节点值不变即
   提前终止；测试用“从零固定点全量重算”在随机交织下校验二者始终一致。
9. **改步（替换剩余步骤，乐观标识）**：`ready`/`waiting` 构建可用
   `GET /builds/{id}` 返回的 `edit_token` 调 `POST /builds/{id}/steps`
   替换**尚未执行**的步骤；已完成步骤与已占用工作区保持不变，提交次序
   `seq` 不变（同优先级仍按原提交次序破平）。替换清单**必须以 `compile`
   收尾**。等待中的那条占用申请按“未执行”处理：
   - 新清单第一步仍是 `acquire(原工作区)` → **保留原申请**：等待状态、
     等待对象、队列位置都不变，继续排原来的队；
   - 否则 → **当场撤回申请**（移出等待队列）并重算受影响链上的有效优先级，
     构建回到 `ready`，新步骤**下一拍**才按原规则调度（改步调用本身不执行
     任何步骤）。
   - `edit_token` 是乐观并发标识：本构建一旦**推进过一步**、被异步
     **获授工作区**、或已成功**改过一次计划**，或演练被 `/reset`
     **重置**，旧标识立即失效并返回 `409 Conflict`；需重新拉取详情取新
     标识。校验失败（如清单不以编译收尾、引用未知工作区）返回 `4xx`，
     原计划与等待关系完全不变，原标识仍可继续使用。

## 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/workspaces` | 新建工作区 |
| GET | `/workspaces` | 工作区占用者与等待队列 |
| POST | `/builds` | 提交构建（基础优先级 + 步骤列表） |
| GET | `/builds` | 全部构建（含有效优先级、等待对象 `waiting_on/blocked_by`） |
| GET | `/builds/{id}` | 单个构建详情（含 `edit_token` / `revision` 与 `ETag` 头） |
| POST | `/builds/{id}/steps` | **改步**：凭 `edit_token` 替换剩余步骤（清单以 `compile` 收尾） |
| POST | `/builds/{id}/cancel` | 取消等待中的构建 |
| POST | `/tick` | 单执行器推进一步 |
| POST | `/advance` | 推进多步 |
| GET | `/events?limit=n` | 每步结果与全部状态变更事件 |
| GET | `/snapshot` | 工作区 + 构建完整快照 |
| POST | `/reset` | 重置工作区集合与全部状态 |

启动后交互式文档：<http://localhost:8000/docs>（Swagger UI，可直接试跑；
`POST /builds/{build_id}/steps` 条目内置“就绪改单 / 保留等待 / 撤回换区”
三份可直接粘贴的示例）。

## 改步（edit steps）快速试跑

```bash
# 1) 详情里取编辑标识
TOKEN=$(curl -s localhost:8000/builds/B | python3 -c 'import sys,json;print(json.load(sys.stdin)["edit_token"])')

# 2) 凭标识把“剩余步骤”换成去 ws-2 编译的清单（必须以 compile 收尾）
curl -i -X POST localhost:8000/builds/B/steps \
  -H 'Content-Type: application/json' \
  -d "{\"edit_token\":\"$TOKEN\",\"steps\":[
        {\"type\":\"acquire\",\"workspace\":\"ws-2\"},
        {\"type\":\"compile\",\"duration_ms\":300}]}"
# 200 -> 返回最新构建详情（含新的 edit_token）
# 409 -> 标识已过期（构建推进 / 获授工作区 / 已改过 / 演练重置）
```

等待中的两种写法：

- 新清单第一步仍是 `{"type":"acquire","workspace":"ws-1"}`（= 当前
  `waiting_on`）→ 原申请与排队位置保留，构建继续 `waiting`。
- 第一步换成别的（或直接 `compile`）→ 立即撤回 `ws-1` 申请、持有者优先级
  回落，构建变 `ready`，下一次 `/tick` 才执行新清单。

为兼容不同调用习惯，同一处理还挂在别名路径
`/builds/{id}/edit-steps`、`/change-steps`、`/replace-steps`、
`/edit_steps`、`/edit`、`/replan`、`/remaining-steps` 等（均支持
POST/PUT/PATCH）；标识字段除 `edit_token` 外也认 `token`、`edit_id`、
整数 `revision`/`version`、`If-Match`/`X-Edit-Token` 头或 `?edit_token=`。
这些别名默认不在 `/docs` 目录中展开，文档只呈现规范入口。

## 用 Docker Compose 启动

```bash
cd ci_scheduler
docker compose up --build
# 打开 http://localhost:8000/docs
```

## 本地（无 Docker 时）开发与测试

```bash
# 依赖装到独立目录，不污染系统 Python
python3 -m pip install --target=../.pylibs -r requirements.txt pytest httpx
PYTHONPATH=../.pylibs python3 -m pytest tests/ -q
PYTHONPATH=../.pylibs python3 -m uvicorn app.main:app --port 8000
PYTHONPATH=../.pylibs python3 scripts/demo.py            # 端到端演练
PYTHONPATH=../.pylibs python3 scripts/demo_edit.py       # 改步专项端到端演练
```

## 实测结果

见 `TEST_REPORT.md`。测试套件 **37 个用例全部通过**（原 17 个 + 改步专项
20 个）；`scripts/demo.py` 验证两跳优先级继承、释放重新竞争与取消，
`scripts/demo_edit.py` 用真实 HTTP 调用验证“保留等待 / 撤回申请并重算优先级 /
推进·授区·再改·重置四类旧标识 409 冲突 / 校验失败原子不变”，29 项检查全过。

## 目录结构

```
ci_scheduler/
├── app/
│   ├── main.py          # FastAPI 路由（含 /builds/{id}/steps 改步）
│   ├── scheduler.py     # 调度器核心（继承、环检测、增量重算、改步标识）
│   └── schemas.py       # 请求/响应模型
├── tests/
│   ├── test_scheduler.py    # 原调度套件（17）
│   └── test_edit_steps.py   # 改步专项套件（20）
├── scripts/
│   ├── demo.py          # HTTP 端到端演练（多级等待 + 取消）
│   └── demo_edit.py     # HTTP 改步演练（保留等待/撤回/冲突/原子校验）
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```
