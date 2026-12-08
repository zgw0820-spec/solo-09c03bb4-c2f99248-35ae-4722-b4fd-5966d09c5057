# Modbus TCP 合读网关（FastAPI 试验入口 + 本地 PLC 从站）

厂务趋势图与控制台共用一台 PLC。本项目用 Python 实现一个 Modbus TCP 网关：

- **只转发功能码 03（读保持寄存器）和 06（写单寄存器）**；其他功能码在网关直接回异常 `01`，不上游。
- **短窗合读**：同一合读窗口（默认 20 ms）内，地址**重叠或相邻**的 FC03 请求合并为一次（或若干次）上游读；单次上游读最多 **125** 个保持寄存器；各客户端仍收到**各自区间的数据和自己的原始事务号（TID）**。
- **接单顺序即派发顺序，写是屏障**：按网关接单（字节到达）顺序编号；先到的读必须全部完成（含拆读重试）后才发写；写应答回来后才派发更晚到达的读。上游严格串行（同一时刻一个在飞事务），所以从站实收顺序可被完整核对。
- **非法地址自动拆读**：合读块收到异常码 `02`（非法数据地址）时，在后续写入之前把该组拆成各原始读请求逐个重发；能单读成功的请求照常取数，确实非法的请求把 `02` 回给对应客户端。
- **Docker Compose 一键起网关 + 本地从站**；FastAPI 提供试发并发/流水线读写、查看网关事件与**从站实收顺序**的接口，自带 `/docs`。

## 目录结构

```
app/
  modbus.py    # MBAP/PDU 编解码、FC03/06、异步 Modbus TCP 客户端(标准库)
  gateway.py   # 下游 Modbus 服务端、接单队列、短窗合读调度器、写屏障、拆读恢复、事件日志
  slave.py     # 本地 PLC 从站: 65536 寄存器、可配非法区间、实收顺序日志、管理 HTTP
  trial.py     # FastAPI 试发客户端: pipelined(保序) / concurrent(多连接并发)、演示脚本
  api.py       # FastAPI 入口: 生命周期内启动网关, /trial/* 与 /slave/* 代理
scripts/
  selftest.py  # 端到端自测(inproc 50 项断言 / http 黑盒 16 项)
  check.sh     # 编译 + inproc 自测一键核对
docs/          # 实测日志与 demo 痕迹存档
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
| `GET /health` | 配置自检（监听端口、上游、窗口、转发 FC） |
| `POST /trial/demo` | 重置从站地图后运行固定脚本，返回各请求结果 + 网关事件 + 从站顺序 + 自动核对项 |
| `POST /trial/run` | 自定义 `operations`（`read`/`write` 列表），`mode=pipelined`（单连接按序流水线，接单顺序严格等于列表顺序）或 `concurrent`（每操作一连接并发） |
| `POST /trial/burst` | 生成重叠/相邻读链 + 屏障写的突发场景（默认地址段 100+，避开默认非法区） |
| `POST /trial/read` / `POST /trial/write` | 单个试发 |
| `GET /gateway/events?after=<id>` | 网关事件流（accept/read_batch/coalesced_*/split_*/dispatch_write/reply_*） |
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
7. **容错**：上游传输错误重连重试一次；仍失败回网关异常 `0x0B`（目标无响应）；下游断连不影响已接单请求的上游派发与顺序。

## 环境变量

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `GATEWAY_LISTEN_HOST/PORT` | `0.0.0.0` / `5020` | 网关 Modbus 监听 |
| `SLAVE_HOST` / `SLAVE_MODBUS_PORT` | `slave` / `502`（compose） | 上游从站 |
| `SLAVE_ADMIN_URL` | `http://slave:8081` | FastAPI 代理从站管理口 |
| `COALESCE_WINDOW_MS` | `20` | 合读短窗毫秒；设 `0` 关闭批等待（仅已排队帧可能合并） |
| `TRIAL_GATEWAY_HOST/PORT` | `127.0.0.1` / `5020` | `/trial/*` 回连网关的地址 |
| `SLAVE_ILLEGAL_RANGES` | `12-15` | 从站非法闭区间，逗号分隔，如 `12-15,30-31` |
| `SLAVE_INIT_REGISTERS` | 空 | 初始寄存器 `addr=value;...`，值支持 `0x` |
| `API_HOST/API_PORT` | `0.0.0.0` / `8000` | FastAPI 监听 |

## 自测

```bash
bash scripts/check.sh                 # 编译 + 50 项进程内断言
python scripts/selftest.py http      # 对已启动栈的 16 项黑盒断言
```

存档的实测输出见 `docs/selftest-inproc.log`、`docs/selftest-http.log`、
`docs/trial-demo.json`、`docs/slave-order.json`；结论与限制见 `DELIVERY.md`。
