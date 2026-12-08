# Modbus TCP 合读网关（FastAPI 试验入口 + 本地 PLC 从站）

厂务趋势图与控制台共用一台 PLC。本项目用 Python 实现一个 Modbus TCP 网关：

- **只转发功能码 03（读保持寄存器）和 06（写单寄存器）**；其他功能码在网关直接回异常 `01`，不上游。
- **短窗合读**：同一合读窗口（默认 20 ms）内，地址**重叠或相邻**的 FC03 请求合并为一次（或若干次）上游读；单次上游读最多 **125** 个保持寄存器；各客户端仍收到**各自区间的数据和自己的原始事务号（TID）**。
- **接单顺序即派发顺序，写是屏障**：按网关接单（字节到达）顺序编号；先到的读必须全部完成（含拆读重试）后才发写；写应答回来后才派发更晚到达的读。上游严格串行（同一时刻一个在飞事务），所以从站实收顺序可被完整核对。
- **非法地址自动拆读**：合读块收到异常码 `02`（非法数据地址）时，在后续写入之前把该组拆成各原始读请求逐个重发；能单读成功的请求照常取数，确实非法的请求把 `02` 回给对应客户端。
- **每连接背压保护（趋势图回包卡住时控制台仍可写 PLC 并读回新值）**：
  - 每条下游连接有独立的**接单上限（inflight cap，可配）**：一个请求从**接单到回包完整发完**都占一个名额；
  - 名额满时可配 **`wait`（等本连接空出名额，天然 TCP 背压）或 `close`（直接断开本连接）**；
  - **回包发送超时（reply timeout，可配）**：回包 `drain` 超时只断开**本连接**，其他连接不受影响；
  - 已接单的读写即使断线，仍按原有合读、拆读、写屏障规则派发到 PLC；**未接单的写绝不会送到 PLC**；
  - 各连接的回包由独立 sender 协程发送，互不阻塞，且始终携带客户端**原始事务号**。
- **Docker Compose 一键起网关 + 本地从站**；FastAPI 提供试发并发/流水线读写、回包阻塞演示、查看网关事件与**从站实收顺序**的接口，自带 `/docs`。

## 目录结构

```
app/
  modbus.py    # MBAP/PDU 编解码、FC03/06、异步 Modbus TCP 客户端(标准库)
  gateway.py   # 下游 Modbus 服务端、接单队列、短窗合读调度器、写屏障、拆读恢复、
               #   每连接接单名额 + 独立回包 sender + 回包发送超时、事件日志
  slave.py     # 本地 PLC 从站: 65536 寄存器、可配非法区间、实收顺序日志、管理 HTTP
  trial.py     # FastAPI 试发客户端: pipelined(保序) / concurrent(多连接并发)、演示脚本
  probe.py     # 回包背压探针: 只发不收的阻塞式 Modbus 客户端(MSG_PEEK 不消费回包)
  api.py       # FastAPI 入口: 生命周期内启动网关, /trial/* 与 /slave/* 代理
scripts/
  selftest.py  # 端到端自测(inproc 75 项断言 / http 黑盒 25 项)
  check.sh     # 编译 + inproc 自测一键核对
docs/          # 实测日志与 demo 痕迹存档(含 backpressure-* 背压实测)
Dockerfile
docker-compose.yml
requirements.txt
DELIVERY.md    # 交付报告: 实现内容 / 实测结果 / 未完成项
```

核心 Modbus 协议与网关/从站只用 Python 标准库；FastAPI/uvicorn 仅用于试验入口。

## 快速开始（Docker Compose，推荐）

```bash
docker compose up --build
# 等两个容器 healthy(约几秒)
docker compose ps
```

端口（见 `docker-compose.yml`，均可在环境变量中调整）：

| 端口 | 服务 | 说明 |
| --- | --- | --- |
| `8000` | gateway | FastAPI 试验/核对入口（`/docs` 交互文档） |
| `5020` | gateway | 网关 Modbus TCP（客户端连这里，只收 03/06） |
| `8081` | slave | 从站管理 HTTP：`/order` 实收顺序、`/state`、配置 |
| `1502` | slave | 从站原生 Modbus（便于用外部客户端直连对照） |

一键演示（合读 → 非法拆读 → 写屏障 → 写后读）：

```bash
curl -s -X POST http://127.0.0.1:8000/trial/demo \
  -H 'Content-Type: application/json' -d '{}' | python3 -m json.tool
```

回包背压演示（一路回包卡住，另一路照常写 PLC 并读回新值）：

```bash
# 探针在一条连接上发 400 个分散地址读且从不 recv 回包 => 回包 sender 卡在 drain,
# 超过 GATEWAY_REPLY_TIMEOUT_S 后只断开该连接; 同时控制台连接写 400 并读回。
curl -s -X POST http://127.0.0.1:8000/trial/backpressure \
  -H 'Content-Type: application/json' -d '{}' | python3 -m json.tool
```

返回中的关键证据：`reply_send_timeout` 事件（含 seq/原 TID/超时毫秒）、
`connection_closed(reason=reply_send_timeout, inflight_discarded=...)`、
`stalled_accepted_seqs`（断线前的接单记录）、`slave_order`（从站实收顺序，
含 400 次已接单读 + 控制台写）、`control_results`（控制台写成功并读回新值）。

查看从站实收顺序：

```bash
curl -s http://127.0.0.1:8000/slave/order | python3 -m json.tool
curl -s http://127.0.0.1:8081/order | python3 -m json.tool   # 直连从站管理口
```

查看网关派发/合读/拆读事件：

```bash
curl -s 'http://127.0.0.1:8000/gateway/events' | python3 -m json.tool
```

用任意 Modbus 客户端连 `127.0.0.1:5020` 即可：例如 `pymodbus` 客户端发 FC03/FC06，响应 TID 与请求一致。

## 本地直接运行（无 Docker 时）

需要 Python 3.11+；FastAPI 仅 API 进程需要：

```bash
pip install -r requirements.txt

# 终端 1: 本地从站(Modbus 15050 + 管理 HTTP 18081, 高位端口避免特权端口)
SLAVE_MODBUS_PORT=15050 SLAVE_ADMIN_PORT=18081 \
  SLAVE_ADMIN_HOST=127.0.0.1 SLAVE_MODBUS_HOST=127.0.0.1 \
  python -m app.slave

# 终端 2: FastAPI + 网关(API 18000, 网关 Modbus 15020)
SLAVE_HOST=127.0.0.1 SLAVE_MODBUS_PORT=15050 \
  SLAVE_ADMIN_URL=http://127.0.0.1:18081 \
  GATEWAY_LISTEN_HOST=127.0.0.1 GATEWAY_LISTEN_PORT=15020 \
  TRIAL_GATEWAY_PORT=15020 \
  uvicorn app.api:app --host 127.0.0.1 --port 18000

# 黑盒自测
python scripts/selftest.py http http://127.0.0.1:18000 127.0.0.1:15020
```

进程内自测（自动拉起从站+网关，不需要任何第三方依赖）：

```bash
bash scripts/check.sh
# 或: python scripts/selftest.py inproc
```

## FastAPI 接口

| 方法与路径 | 作用 |
| --- | --- |
| `GET /health` | 配置自检（监听端口、上游、窗口、转发 FC、每连接名额/策略/回包超时） |
| `POST /trial/demo` | 重置从站地图后运行固定脚本，返回各请求结果 + 网关事件 + 从站顺序 + 自动核对项 |
| `POST /trial/run` | 自定义 `operations`（`read`/`write` 列表），`mode=pipelined`（单连接按序流水线，接单顺序严格等于列表顺序）或 `concurrent`（每操作一连接并发） |
| `POST /trial/burst` | 生成重叠/相邻读链 + 屏障写的突发场景（默认地址段 100+，避开默认非法区） |
| `POST /trial/backpressure` | 回包背压演示：一条只发不收的连接把回包卡住，另一条连接写 PLC 并读回新值；返回超时/断开/接单/从站实收全链路证据 |
| `POST /trial/read` / `POST /trial/write` | 单个试发 |
| `GET /gateway/events?after=<id>` | 网关事件流（accept/read_batch/coalesced_*/split_*/dispatch_write/reply_*/reply_send_timeout/connection_closed 等） |
| `GET /slave/order`、`POST /slave/order/clear` | 代理从站实收顺序日志/清空 |
| `GET /slave/state` | 代理从站寄存器与非法区间 |
| `POST /slave/admin/illegal` | 设置非法区间 `{"ranges":[[12,15]]}` |
| `POST /slave/admin/registers` | 写初始寄存器 `{"registers":{"7":4660}}` |
| `POST /slave/admin/reset` | 恢复演示地图（值=addr+1，非法 12–15）并清空顺序 |

`/trial/run` 示例：

```bash
curl -s -X POST http://127.0.0.1:8000/trial/run -H 'Content-Type: application/json' -d '{
  "mode": "pipelined",
  "operations": [
    {"op": "read",  "addr": 0,  "qty": 8, "label": "趋势图"},
    {"op": "read",  "addr": 8,  "qty": 4, "label": "控制台相邻"},
    {"op": "write", "addr": 100,"value": 4660, "label": "控制台设定"}
  ]
}'
```

## 语义与实现要点

1. **接单编号**：每个下游连接的读循环按帧到达顺序入队，`GatewayServer._admit` 分配单调 `seq` 并写 `accept` 事件。
2. **合读窗口**：调度协程取到第一个读请求后等待 `COALESCE_WINDOW_MS`；窗内连续读收集为一批，窗内若出现写则立即作为**屏障**关窗。窗口到期或遇到屏障即派发。
3. **合并规划**（`plan_read_components`）：同 Unit 内按地址排序，区间重叠或相邻（`next_start <= cur_end`，整数寄存器无空洞）归为一个连续段；段跨度按 125 切块；成员保持接单顺序。
4. **回送**：合读成功后用地址→值缓冲为每个成员切出自己的区间，在其所属连接上以**客户端原始 TID** 回 FC03 响应；写以原始 TID 回 FC06 回显。
5. **拆读恢复**：任一合读块回 `02` → 发 `coalesce_illegal_address_split` 事件 → 按接单顺序对组内每个原始读单独发上游；成功回数据，`02` 回异常；该流程在屏障写派发之前全部完成。
6. **顺序可核对**：上游客户端串行且每事务等待应答，从站日志的 `n` 即实收顺序；自测会把网关事件重建的上游调用序列与从站 `/order` 逐条比对，并按 accept `seq` 校验写屏障不变量。
7. **容错**：上游传输错误重连重试一次；仍失败回网关异常 `0x0B`（目标无响应）；Modbus 异常响应（如 02）不重试、直接进入拆读/回传；每连接写锁保证响应帧不交错。
8. **每连接接单名额（背压保护核心）**：每条下游连接独立计数，`DownstreamConn.admit()` 接单即占一个信号量名额；回包由该连接独立 sender 协程完整发出（`drain` 成功）或连接关闭才释放。**一个请求从接单到回包发完全程占名额**。
9. **额满策略可配**：`wait`（默认）时读循环 `await` 名额，等待期间不读新帧 => 对客户端形成天然 TCP 背压，可再配获取超时；`close` 时直接关闭本连接并记录 `admit_cap_full_close`，新请求不接单（写还会额外记录 `unadmitted_write_not_forwarded`，绝不送到 PLC）。
10. **回包发送超时只断本连接**：sender 的 `drain` 超过 `GATEWAY_REPLY_TIMEOUT_S` 即记录 `reply_send_timeout` 并关闭该连接（丢弃未发回包，记 `replies_dropped`）；调度协程与其他连接的读写完全不受影响。
11. **断线不影响已接单派发**：连接关闭后，已进调度队列的请求仍按合读/拆读/写屏障规则继续上游派发，仅回包投递失败（`delivered=false`）；各连接回包始终用客户端原始 TID。

## 环境变量

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `GATEWAY_LISTEN_HOST/PORT` | `0.0.0.0` / `5020` | 网关 Modbus 监听 |
| `SLAVE_HOST` / `SLAVE_MODBUS_PORT` | `slave` / `502`（compose） | 上游从站 |
| `SLAVE_ADMIN_URL` | `http://slave:8081` | FastAPI 代理从站管理口 |
| `COALESCE_WINDOW_MS` | `20` | 合读短窗毫秒；设 `0` 关闭批等待（仅已排队帧可能合并） |
| `GATEWAY_MAX_INFLIGHT` | `512` | **每连接接单上限**；一个请求从接单到回包发完占一个名额（演示值容纳 400 个在途请求；生产可按 PLC 能力调小如 16/32） |
| `GATEWAY_ADMIT_POLICY` | `wait` | **额满策略**：`wait`=等本连接空出名额（TCP 背压）；`close`=直接断开本连接 |
| `GATEWAY_ADMIT_ACQUIRE_TIMEOUT_S` | `30` | `wait` 策略下名额获取超时秒；`0`=无限等待；超时只断本连接 |
| `GATEWAY_REPLY_TIMEOUT_S` | `10` | **回包发送超时秒**；回包 `drain` 超时只断开本连接（compose 演示用 `3`） |
| `GATEWAY_DOWNSTREAM_SNDBUF` | `0` | 试验/自测用：下游 TCP 发送缓冲字节；`0`=系统默认（compose 演示用 `512` 收紧以便复现背压） |
| `GATEWAY_DOWNSTREAM_WRITE_HIGH_WATERMARK` | `0` | 试验/自测用：asyncio 写缓冲高水位字节；`0`=系统默认（compose 演示用 `512`） |
| `TRIAL_GATEWAY_HOST/PORT` | `127.0.0.1` / `5020` | `/trial/*` 回连网关的地址 |
| `SLAVE_ILLEGAL_RANGES` | `12-15` | 从站非法闭区间，逗号分隔，如 `12-15,30-31` |
| `SLAVE_INIT_REGISTERS` | 空 | 初始寄存器 `addr=value;...`，值支持 `0x` |
| `API_HOST/API_PORT` | `0.0.0.0` / `8000` | FastAPI 监听 |

> 说明：`GATEWAY_DOWNSTREAM_*` 仅用于在单台主机上确定性复现“客户端不收导致回包卡住”。
> 生产环境把两者设为 `0`（保持系统默认）即可，名额与回包超时语义不受影响。

## 自测

```bash
bash scripts/check.sh                 # 编译 + 75 项进程内断言(T1..T8)
python scripts/selftest.py http      # 对已启动栈的 25 项黑盒断言(H1..H7)
```

存档的实测输出见 `docs/selftest-inproc.log`、`docs/selftest-http.log`、
`docs/trial-demo.json`、`docs/slave-order.json`，以及回包背压专题的
`docs/backpressure-demo.json`、`docs/backpressure-slave-order.json`；
结论与限制见 `DELIVERY.md`。
