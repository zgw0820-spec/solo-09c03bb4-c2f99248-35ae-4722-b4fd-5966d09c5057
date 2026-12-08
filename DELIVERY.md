# 交付报告：Modbus TCP 合读网关 + 本地从站 + FastAPI 试验入口

日期：2026-12-07　工作目录：`/workspace`　分支：`main`（初始提交 `a94e16c`，本次新增文件均在工作区，未提交）

---

## 一、需求对照与实现内容

### 1. 需求逐条落实

| 需求 | 实现位置 | 落实方式 |
| --- | --- | --- |
| Python 做 Modbus TCP 网关，只转发 FC03/FC06 | `app/gateway.py` `GatewayServer._handle_client`；`app/modbus.py` | 下游仅解析/受理 FC03（PDU 5 字节、qty 1..125）与 FC06（PDU 5 字节）；其他功能码（实测 FC01/04/05）在网关直接回异常 `01`（非法功能），**不建立上游事务**；FC03 qty 越界回 `03` |
| 同一短窗内合读地址重叠或相邻的请求 | `CoalescingScheduler._run`、`plan_read_components` | 首个读开启 `COALESCE_WINDOW_MS`（默认 20 ms）窗口；窗内读收集为一批；同 Unit 内按地址排序，区间重叠或相邻（`next_start <= cur_end`）合并为连续段；成员保持接单顺序 |
| 单次最多读 125 个保持寄存器 | `plan_read_components` 切块、`modbus.MAX_READ_REGS` | 合并段按 125 切块逐块上游读；客户端原始 qty>125 在入口拒绝；所有上游读 qty≤125（断言覆盖） |
| 向各客户端回送各自数据和原事务号 | `_handle_component` 成功路径、`send_response` | 合读结果按地址建立缓冲，为每个成员切出其原始区间；响应帧使用该请求的**下游原始 TID**（与上游 TID 空间独立）；自定义 TID（如 `0x1111`）实测原样回带 |
| 按网关接单顺序：先到的读须在写入前完成，后到的读等写应答再发 | 单派发协程 + asyncio 队列 + 写屏障 | 每请求在帧到达读循环中分配单调 `seq`；窗内遇到写立即关窗并把写记为屏障，**整批读（含拆读）全部完成后才 `_handle_write`**；写的上游应答/异常回来后才回到队列取下一请求（含写之后到达的读）。上游客户端串行锁 + 每事务等应答，保证从站实收顺序 = 网关派发顺序 |
| 合读报非法地址时，在后续写入前拆读，能单读成功的请求照常取数 | `_handle_component` 捕获 `ModbusError(code=0x02)` → `_split_retry` | 合读块回 02 后发 `coalesce_illegal_address_split` 事件，按接单顺序把组内每个**原始读区间**单独重发：成功→用原 TID 回数据；仍 02→把 02 回给该客户端；拆读全部结束后才派发屏障写 |
| Docker Compose 启动网关和本地从站 | `Dockerfile`、`docker-compose.yml` | 同一镜像两个服务：`slave` 跑 `python -m app.slave`（Modbus 502 + 管理 HTTP 8081，宿主映射 1502/8081）；`gateway` 跑 `uvicorn app.api:app`（API 8000 + 网关 Modbus 5020）；带 healthcheck 与 `service_healthy` 依赖、独立 bridge 网络 |
| FastAPI 入口可试发并发读写、查看从站实收顺序 | `app/api.py`、`app/trial.py` | `/trial/demo`（固定合读-拆读-屏障脚本，含自动核对）、`/trial/run`（自定义操作，`pipelined` 保序 / `concurrent` 多连接并发）、`/trial/burst`（重叠读链+屏障写）、`/trial/read|write`；`/slave/order` 代理从站实收日志，另有 `/gateway/events`、`/slave/state`、管理配置代理；FastAPI 自带 `/docs` |

### 2. 附带实现的可观测性与运维能力

- **从站实收顺序日志**（`app/slave.py`）：每个到达帧在处理前写入单调 `n`、墙钟时间、对端、TID、Unit、FC、地址、qty/value、最终结果与异常码；管理 HTTP 提供 `GET /order`、`POST /order/clear`、`GET /state`、`POST /admin/illegal|registers|reset`。
- **网关事件流**（`EventLog`，环形 1000 条）：`accept`（含 seq/原 TID）、`read_batch`（合并规划）、`coalesced_upstream_read(_ok)`、`coalesce_illegal_address_split`、`split_upstream_read(_ok/_exception)`、`dispatch_write`、`upstream_write_ok/exception`、`reply_read`、连接与拒绝事件；`GET /gateway/events?after=<id>` 可增量拉取。
- **本地从站行为可配**：65536 个保持寄存器，默认值 `addr+1`（便于核对切片）；默认非法闭区间 `12..15`（正好构造“合并跨度含空洞→合读 02→拆读”场景）；支持环境变量与 HTTP 动态改配置。
- **健壮性**：上游传输错误（断连/超时/帧错位）重连并重试一次，仍失败回 Modbus 网关异常 `0x0B`；Modbus 异常响应（如 02）不重试、直接进入拆读/回传；下游连接关闭不影响已接单请求的派发；每连接写锁保证响应帧不交错。
- **零第三方依赖的协议栈**：MBAP/PDU 编解码、异步客户端、从站 Modbus 服务、从站管理 HTTP 均为标准库；第三方依赖仅 FastAPI/uvicorn（`requirements.txt` 宽松版本区间）。

### 3. 交付文件

```
app/modbus.py     265 行  协议编解码 + 异步串行 Modbus 客户端
app/gateway.py    636 行  下游服务端 + 接单队列 + 合读调度 + 屏障 + 拆读 + 事件
app/slave.py      388 行  本地从站 + 实收顺序日志 + 管理 HTTP
app/trial.py      264 行  试发客户端(流水线/并发) + 演示场景
app/api.py        355 行  FastAPI 入口与全部接口
scripts/selftest.py 578 行 端到端自测(inproc 50 断言 / http 16 断言)
scripts/check.sh          编译 + 自测一键核对
Dockerfile / docker-compose.yml / requirements.txt / .dockerignore / .gitignore
README.md                使用手册
docs/                    实测日志与 demo 原始 JSON 痕迹
```

---

## 二、实测结果（本环境真实执行）

### 1. 环境与方式

- 沙箱：Linux 7.0.0-42-generic，Python **3.11.2**；**无 Docker**（`docker: command not found`，无 `/var/run/docker.sock`，无 podman/nerdctl），因此未能在本机执行 `docker compose build/up`；compose YAML 已用 PyYAML 解析校验（服务/端口/环境/健康检查结构正确）。
- 为验证交付代码，按 Compose 相同的两个入口在本机以真实进程启动：
  - 从站：`python -m app.slave`（Modbus `127.0.0.1:15050`，管理 HTTP `127.0.0.1:18081`，`SLAVE_ILLEGAL_RANGES=12-15`）；
  - 网关+API：`uvicorn app.api:app --host 127.0.0.1 --port 18000`（网关 Modbus `127.0.0.1:15020`，`COALESCE_WINDOW_MS=20`，上游指向 15050，管理代理指向 18081）；FastAPI 0.165.2 / uvicorn 0.56.0（满足 `requirements.txt` 的 `fastapi>=0.115,<1.0`、`uvicorn[standard]>=0.30,<1.0`）。
- 进程内自测（同进程拉起从站+网关，纯标准库）共运行 **5 次（含 3 次连续重复），每次 50 passed / 0 failed**；日志存档 `docs/selftest-inproc.log`。
- HTTP 黑盒自测对上述真实 uvicorn+从站栈运行：**16 passed / 0 failed**，存档 `docs/selftest-http.log`。
- 自测过程中真实发现并修复了 3 个缺陷（均由断言/探针暴露，修复后全绿）：
  1. `read_frame` 把已含 Unit ID 的 7 字节 MBAP 头读入后又按 Length 多读 1 字节并重复剥离 Unit，导致帧错位吞掉下一帧首字节——改为读 6 字节前缀、再读 `Length` 字节体；
  2. `EventLog.add(kind, **fields)` 与 accept 事件载荷字段 `kind=...` 关键字冲突（TypeError 断连）——载荷字段改名 `request_kind`；
  3. 从站管理处理器把 `state` 挂在 server 上却用 `self.state` 访问（`/trial/demo` 首调 502）——改为 `self.server.state` property。

### 2. 合读 + 拆读 + 顺序的关键实测痕迹

`POST http://127.0.0.1:18000/trial/demo`（脚本：R1 读 0/8、R2 读 8/4、R3 读 12/4、W1 写 100=0x1234、R4 读 0/4；对应 `docs/trial-demo.json`、`docs/slave-order.json`）。

各客户端结果（各自原 TID 1..5 回带）：

| 请求 | 结果 | 回送数据 / 异常 |
| --- | --- | --- |
| R1 读 0 qty8（TID=1） | 成功 | `[1,2,3,4,5,6,7,8]` |
| R2 读 8 qty4（TID=2） | 成功 | `[9,10,11,12]` |
| R3 读 12 qty4（TID=3，覆盖非法 12–15） | 异常 | `exception_code=2`（非法数据地址） |
| W1 写 100=0x1234（TID=4） | 成功 | 从站寄存器 100 实测 = `0x1234` |
| R4 读 0 qty4（TID=5，写后到达） | 成功 | `[1,2,3,4]` |

从站 `/order` 实收序列（n=1..6，上游事务 TID 13..18）与需求预期**逐条一致**：

```
n=1 FC03 addr=0  qty=16  -> exception 02   # R1+R2+R3 相邻合并 [0,16)，命中非法区
n=2 FC03 addr=0  qty=8   -> ok           # 拆读 R1（能单读成功）
n=3 FC03 addr=8  qty=4   -> ok           # 拆读 R2（能单读成功）
n=4 FC03 addr=12 qty=4   -> exception 02 # 拆读 R3（其自身区间确含非法地址）
n=5 FC06 addr=100 value=0x1234 -> ok     # 屏障写：在全部拆读之后才发出
n=6 FC03 addr=0  qty=4   -> ok           # 写后读：等写应答后才发出
```

网关事件侧对应记录：`read_batch(merged=true, member_seqs=[16,17,18])` → `coalesced_upstream_read(0,16)` → `coalesce_illegal_address_split(code=2)` → 三条 `split_upstream_read(0,8)/(8,4)/(12,4)` → `dispatch_write(seq=19,addr=100,value=4660)` → `upstream_write_ok` → 写后 R4 新批次 `coalesced_upstream_read(0,4)`。demo 响应自带 6 项核对全部 `true`（`docs/trial-demo.json` 的 `checks`）。R4 客户端耗时 21.92 ms，与写后新读等待 20 ms 合读窗吻合。

### 3. 其余自测覆盖（50 项断言摘要，全部 PASS）

- **T1 原 TID 回带/基础转发**：裸帧自定义 TID `0x1111/0x2222/0x3333` 全部原样回带；读数据正确；FC06 回显正确；写入落地。
- **T2 短窗合读**：A[0,8)、B[8,12)（相邻）、C[4,8)（重叠）三个流水线读 → 从站仅收到 **1 次** `FC03 0/12` 且成功；三个客户端分别拿到正确切片；网关重建调用序列与从站实收序列完全相等。
- **T3 拆读+屏障**：即上文 demo 的进程内等价验证，额外用事件因果校验器验证写屏障不变量（seq<写 的读其全部上游/回送事件早于写派发；seq>写 的读其首个上游派发晚于写完成事件）。
- **T4 功能码过滤**：FC04、FC05 被网关回异常 `01`，FC03 qty=126 与 qty=0 回 `03`，且从站实收日志为空（**未转发**）。
- **T5 125 上限切块**：两个相邻 125 寄存器读（[0,125)+[125,250)）合并规划为 [0,250)，上游实际为 `read 0/125` + `read 125/125` 两个块；两客户端各收 125 个正确值。
- **T6a 多连接真并发**：6 个互相重叠的读（起点 100/104/…/120，qty8）+ 中间插入屏障写，6 条独立连接并发；全部成功；6 个读被合为 **2 次**上游读（写屏障把接单流切成两组）+1 次写；顺序不变量与“网关序列==从站序列”均通过。
- **T6b 并发跨非法区拆读**：同样的并发链放在地址 0 段（跨越 12..15）：完全合法的请求（addr 0/4/16/20）拿到正确数据，覆盖非法区的请求（addr 8/12）收到 `02`；网关记录拆读；屏障写落地；序列比对通过。
- **T7 非法区间可配**：HTTP/状态层把非法区间改为 `[(50,50)]` 后单读 addr50 回 02；清空后 addr50 读回 `[51]`。
- **HTTP 黑盒 H1–H6（16 项）**：`/health`、`/trial/demo` 五项检查+精确序列+不变量、`/slave/order` 代理、`/trial/burst` 并发（6 读合为 **1 次**上游 `read 100/28` + 写，全成功）、裸帧经发布端口验证 TID 与 FC01 拒绝、`/trial/read|write` 均通过。

复现命令：

```bash
bash scripts/check.sh                      # 编译 + 50 项进程内自测
python scripts/selftest.py http \
  http://127.0.0.1:18000 127.0.0.1:15020  # 对已启动栈的 16 项黑盒
docker compose up --build                  # 评审环境有 Docker 时的标准启动
```

---

## 三、未完成项 / 已知限制 / 风险

1. **未在本机执行 Docker 构建与 Compose 启动**：该沙箱没有 Docker 运行时（也无 socket），这是本次交付最主要的未验证环节。已用同一 Python 3.11 解释器、同一批依赖的实际进程验证了两个入口与全部行为，compose 文件通过 YAML 结构校验；但 `docker build`（`python:3.11-slim` 内 `pip install`）与容器网络下 `SLAVE_HOST=slave` 的 DNS 连通性未实跑。评审环境执行 `docker compose up --build` 即可端到端验证；若构建环境离线，需把 `requirements.txt` 换成内网镜像源或预构建镜像。
2. **拆读粒度为“原始客户端请求”**：当某个客户端自己的读区间整体覆盖非法地址（如 R3 读 12/4），单读仍会收到 `02`——这符合需求“让**能单读成功**的请求照常取数”；未实现对单个客户端区间内部再二分/逐寄存器降级取数（如需“部分可读也返回”，可后续加递归二分并重组数据）。
3. **合读窗口是时延与合并率的权衡**：默认每个无批同伴的读也要等满 20 ms 窗口才派发（demo 中写后读实测约 +22 ms）。窗口可用 `COALESCE_WINDOW_MS` 调小（如 5 ms）或设 0（不做跨请求批等待，仅合并已在队列中积压的帧）；当前固定窗口未做动态自适应。
4. **上游严格串行**：为保证从站实收顺序与接单顺序可严格对应、避免 TID 乱序，网关对上游同一时刻只放一个事务；吞吐受 PLC 单次响应 RTT 限制。合读已显著减少读事务数；若未来需要更高吞吐，可在“写屏障保持顺序”的前提下对无写依赖的读组分流，但需要更复杂的顺序证明。
5. **安全与部署形态**：当前无认证、无 TLS、默认监听 `0.0.0.0`，面向厂站内网/Compose 隔离网络设计；上生产前应置于受控网络并按需加反向代理鉴权/TLS。Modbus 本身为明文协议。
6. **未做的额外功能**：未实现 FC01/02/04/05/15/16 等功能码转发（需求明确只转发 03/06，其余按异常 01 拒绝）；未接真实 PLC 硬件，上游验证对象是自带的行为等价从站（协议帧与异常语义按 Modbus TCP 规范实现）；未添加 pytest 形式测试套件（`scripts/selftest.py` 为自带断言与退出码的可执行自测，可直接接入 CI）。
7. **Git 提交**：按约定未在用户明确要求前创建 commit；全部交付物目前在 `main` 工作区（`git status` 可见新增 `app/`、`scripts/`、`docs/`、`Dockerfile`、`docker-compose.yml`、`README.md`、`DELIVERY.md`、`requirements.txt` 及 ignore 文件），需要时可再提交。

---

## 四、结论

需求中的四个关键行为——**短窗重叠/相邻合读且 ≤125、原 TID 与各自数据回送、接单顺序下的读写屏障、合读 02 后在后续写入前拆读**——均已实现并通过 50 项进程内断言与 16 项真实 HTTP 黑盒断言，从站实收顺序与网关派发序列逐条比对一致；Docker Compose 编排与 FastAPI 试发/核对接口齐备。唯一未在本沙箱完成的是 Docker 实际构建运行（环境无 Docker），其余链路均以同版本 Python 真实进程实测通过。
