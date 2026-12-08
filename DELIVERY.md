# 交付报告：Modbus TCP 网关 —— 每连接接单上限 + 回包发送超时（背压保护）

日期：2026-12-08　工作目录：`/workspace`　基线提交：`906af93`（本次改动均在工作区，未提交）

---

## 一、需求对照与实现内容

### 1. 本次新增需求逐条落实

| 需求 | 实现位置 | 落实方式 |
| --- | --- | --- |
| 单连接接单上限，可配置 | `DownstreamConn`（`app/gateway.py`）、`GATEWAY_MAX_INFLIGHT` | 每条下游连接一个 `asyncio.Semaphore(max_inflight)`；`admit()` 接单即占名额，回包完整发出或连接关闭才释放 |
| 从接单到回包发完都占名额 | `DownstreamConn.admit` / `_sender_loop` / `shutdown` | 名额在 `_admit` 入队前获取，在 sender 的 `drain` 成功、回包超时/写失败、或关连接丢弃回包时释放；全程持有 |
| 额满可等本连接空出名额，也可断开它 | `GATEWAY_ADMIT_POLICY=wait/close` | `wait`：读循环 `await` 名额（等待期不读新帧，天然 TCP 背压），另配 `GATEWAY_ADMIT_ACQUIRE_TIMEOUT_S`；`close`：记 `admit_cap_full_close` 后断开本连接 |
| 回包发送超时，可配置，只断本连接 | `DownstreamConn._sender_loop`、`GATEWAY_REPLY_TIMEOUT_S` | 回包 `drain` 包在 `asyncio.wait_for` 内；超时记 `reply_send_timeout` 并 `shutdown` 仅本连接；其他连接与调度协程不受影响 |
| 已接单读写遇断线仍按合读/拆读/写屏障派发 | `CoalescingScheduler` + 每连接 sender 解耦 | 调度协程只做上游事务并把回包“入队”，下游写由各连接独立 sender 完成；连接关闭不影响已入队请求的上游派发，仅回包 `delivered=false` |
| 未接单的写不能送到 PLC | `DownstreamConn.admit`（close/超时分支） | 额满/获取超时导致不接单时，写额外记 `unadmitted_write_not_forwarded`，且在 `admit` 返回 False 后读循环 `break`，绝不进调度队列、不上游 |
| 其他连接无需等这一路回包 | 每连接独立 `_reply_q` + 独立 sender 协程 | 一条连接 sender 卡在 drain 只阻塞它自己的回包发送；调度协程与其他连接 sender 照常推进 |
| 各连接回包仍带原事务号 | `_ReplyJob` 用 `build_frame(req.tid, ...)` | 回包帧始终使用该请求的下游原始 TID，与上游 TID 空间独立 |
| Docker Compose 起网关+本地从站 | `docker-compose.yml` | 两服务（slave/gateway）同镜像；网关环境变量新增全部背压配置，带 healthcheck |
| FastAPI 演示：一路回包卡住时另一路写入并读回 | `POST /trial/backpressure`（`app/api.py`）、`app/probe.py` | 探针连接只发不收（`select`+`MSG_PEEK` 不消费回包）制造回包背压；控制台连接同时做 FC06 写 + FC03 读回；返回超时/断开/接单/从站实收全链路证据与自动核对项 |
| 能看到断线前接单记录和从站实收顺序 | 事件流 + `/slave/order` | 返回 `stalled_accepted_seqs`、`reply_send_timeout`、`connection_closed`、`replies_dropped`，以及从站 `/order` 实收序列 |

### 2. 核心设计：为什么回包不会再卡住调度器

旧实现里调度协程 `await writer.drain()` 直接回包，客户端不收时整个调度器会被一条连接拖住。本次把“调度”与“下游发送”彻底解耦：

```
读循环(每连接)          调度协程(全局唯一)            sender 协程(每连接)
  read_frame      →      合读/拆读/写屏障        →     _reply_q 队列
  admit(占名额)          上游 Modbus 事务              writer.write + drain
  入调度队列              仅把回包“入队”(不阻塞)        成功→释放名额
                                                  超时→只关本连接→释放名额
```

- 调度协程不再直接写下游 socket，因此一条连接回包卡住，调度器和其他连接的读写都继续。
- 名额把“已接单但回包未完成”的请求数限制在每连接 `max_inflight` 内，防止慢客户端无限堆积。
- `wait` 策略在名额耗尽时让该连接的读循环停读，把背压沿 TCP 传回客户端；`close` 策略直接断开。

### 3. 关键工程细节与修复的缺陷

- **sender 自等待死锁（本次实现中发现并修复）**：回包超时路径由 sender 协程自己调用 `shutdown()`，若 `shutdown` 末尾 `await self._sender_task` 等于任务等待自己，会永久挂起。已加判断：仅外部调用才 join，sender 自调用时只 `cancel()` 并自然退出。
- **未接单写的事件时序**：close 策略在 `shutdown()` 内会取消读循环，若在 `_handle_client` 里补发事件会被取消吞没；改为在 `DownstreamConn.admit` 内、`shutdown` 之前记录 `unadmitted_write_not_forwarded`，证据可靠落盘。
- **既有隐患修复**：`gateway.py` 原 `_handle_component` 切片异常路径引用了未导入的 `EXC_SLAVE_DEVICE_FAILURE`（潜在 NameError），本次补全导入。
- **事件环形缓冲容量**：背压演示单连接数百请求会产生上千事件，原容量 1000 会挤掉早期 `accept`；`EventLog` 容量提升到 10000。
- **背压探针必须不消费回包**：探针初版用阻塞 `recv` 等关闭，会读出数据从而打开接收窗口、把网关发送缓冲排空，永远造不出背压；改为 `select` + `MSG_PEEK` 窥探，全程不消费字节。

### 4. 新增/改动文件

```
app/gateway.py   1097 行  新增 DownstreamConn(名额+sender+回包超时); 调度器改为回包入队; 新配置
app/probe.py      263 行  新增: 只发不收的背压探针(MSG_PEEK 不消费回包, 分散地址避免被合读)
app/api.py        515 行  新增背压配置与 /trial/backpressure; /health 暴露背压参数
scripts/selftest.py 941 行 新增 T8(inproc 25 项) 与 H7(http 9 项) 背压断言; 屏障核对改为只看上游事件
docker-compose.yml        新增 6 个 GATEWAY_* 背压环境变量
README.md / DELIVERY.md   手册与交付报告更新
docs/backpressure-demo.json、backpressure-slave-order.json  背压实测原始证据
```

---

## 二、实测结果（本环境真实执行）

### 1. 环境与方式

- 沙箱 Linux 7.0.0-42-generic，Python **3.11.2**；**无 Docker**（无 `docker`/`podman`/socket），compose 文件已用 PyYAML 解析校验（服务、环境变量、healthcheck 结构正确）。
- 因系统 Python 无 pip/venv 引导，在 `/tmp/venv` 自建虚拟环境安装 fastapi 0.165.2 / uvicorn 0.56.0（满足 `requirements.txt`），用与 compose 等价的两个真实进程验证：
  - 从站 `python -m app.slave`（Modbus 127.0.0.1:15050，管理 HTTP 18081）；
  - 网关 `uvicorn app.api:app`（API 18000，网关 Modbus 15020），背压参数 `cap=512 / policy=wait / reply_timeout=3s / sndbuf=512 / high-watermark=512`。
- 收紧 `SO_SNDBUF=512`、写水位 512 仅用于在单机确定性复现“客户端不收”；生产把两个 `GATEWAY_DOWNSTREAM_*` 设为 `0` 即恢复系统默认，名额/超时语义不变。

### 2. 回包阻塞场景（核心需求，`/trial/backpressure`，证据存 `docs/backpressure-*.json`）

探针在一条连接发 **400 个分散地址 FC03（互不相邻、不可合读）且全程不 recv**；同时控制台连接做 FC06 写 400=0xBEAF(48815) 再 FC03 读回。实测：

| 观测点 | 实测值 |
| --- | --- |
| 卡死连接接单 | **400 条全部接单**（`stalled_accepted_count=400`，断线前接单记录可查） |
| 回包发送超时 | `reply_send_timeout` 在 **seq=3004（第 138 个回包附近）触发，elapsed=3000.17ms**，与独立微基准测得的 138 帧阻塞阈值吻合 |
| 关闭范围 | `connection_closed reason=reply_send_timeout, inflight_discarded=262`，**只断开卡死连接 conn=49**；控制台连接 conn=50 不受影响 |
| 未发回包 | `replies_dropped count=262`（名额随关连接释放，事件留痕） |
| 已接单读的派发 | 从站实收 **401 次 FC03**（400 个卡死连接请求 + 1 个控制台读），**断线后仍按原规则全部派发** |
| 控制台写并读回 | FC06 写 400 成功、从站实收 `(400, 48815, ok)`；FC03 读回 **`[48815]` 即新值**，不等待卡死连接回包 |
| 原事务号 | 卡死连接回包（含失败投递记录）TID 均为探针 TID（≥0x8000），控制台回包 TID=1/2，各自原样回带 |

该场景连续运行多次（含 3 次重复）均稳定产生且仅产生 1 次 `reply_send_timeout`，控制台写/读回每次成功。

### 3. close 策略与未接单写（inproc T8b）

- 名额 `cap=4` 的网关，探针发 4 个读 + 第 5 帧写：额满触发 `admit_cap_full_close` 并断开本连接；
- 接单数量 `1..4` 不超过上限；写记录 `unadmitted_write_not_forwarded(addr=500)`，从站实收序列中**确认从未收到 500 的写**；
- 已接单的 4 个读断线后仍按合读规则派发到从站；新连接写+读回正常。

### 4. wait 策略背压可恢复（inproc T8c）

卡死连接恢复 recv 后，在工作线程排空 20 个积压回包（不阻塞事件循环），同连接再发新请求成功并原样回带 TID——证明 wait 背压是可逆的，名额随回包完成正常释放。

### 5. 原有功能无回归

- 进程内自测 **75 passed / 0 failed**（T1 原 TID 与基础转发、T2 合读、T3 拆读+写屏障、T4 FC 过滤、T5 125 切块、T6a/b 多连接并发与跨非法区、T7 非法区配置、T8 背压 25 项），重复 3 次全绿；日志 `docs/selftest-inproc.log`。
- HTTP 黑盒 **25 passed / 0 failed**（H1..H7），重复 3 次全绿；日志 `docs/selftest-http.log`。
- `/trial/demo` 经典序列（合读 0/16→02、拆读 0/8、8/4、12/4→02、屏障写 100、写后读 0/4）与从站实收逐条一致，存 `docs/trial-demo.json`、`docs/slave-order.json`。
- 自测过程中网关日志无 Traceback、无“task exception was never retrieved”（以 `-W error::RuntimeWarning` 复核）。

复现命令：

```bash
bash scripts/check.sh                                   # 编译 + 75 项 inproc
python scripts/selftest.py http <api> <gw_host:port>    # 25 项黑盒
curl -X POST http://127.0.0.1:8000/trial/backpressure \
  -H 'Content-Type: application/json' -d '{}'           # 回包阻塞演示
docker compose up --build                               # 评审环境有 Docker 时
```

---

## 三、未完成项 / 已知限制 / 风险

1. **未在本机执行 Docker 构建与 Compose 启动**：沙箱无 Docker 运行时，这是最主要的未验证环节。已用同版本 Python、同依赖的真实进程按 compose 等价配置验证全部行为，compose YAML 通过 PyYAML 结构校验；但 `docker build`（python:3.11-slim 内 pip 安装）与 compose 网络内 `SLAVE_HOST=slave` 的 DNS 连通性未实跑。评审环境 `docker compose up --build` 即可端到端验证。
2. **背压演示依赖收紧的发送缓冲**：回包超时的确定性触发需要发送端先填满 TCP 发送路径。本环境实测在 `SO_SNDBUF/水位=512` 下约 **138 个 258 字节回包**阻塞；不同内核/容器的窗口与自动调优不同，该阈值会变化。compose 已固定收紧缓冲并把名额设为 512、演示请求 400 个以留出余量；若在缓冲更大的环境演示，可调大 `stall_reads` 或继续调小 `GATEWAY_DOWNSTREAM_*`。生产环境通常保持系统默认缓冲，靠名额上限与回包超时兜底即可。
3. **回包超时是“发送完成”超时而非 RTT 超时**：以单次 `drain` 是否在 `GATEWAY_REPLY_TIMEOUT_S` 内完成判定。健康客户端（持续 recv）即使吞吐偏低也只会触发背压而不会被误断；只有完全不接收导致缓冲填满才会超时断开，符合“回包卡住才断本连接”的语义。
4. **上游仍严格串行**：为保证从站实收顺序可严格核对，上游同一时刻仅一个在飞事务，吞吐受 PLC 单事务 RTT 限制。本次未改变该模型；背压保护作用于下游连接维度，不提升上游吞吐。
5. **拆读粒度与窗口权衡等既有约束不变**：拆读以“原始客户端请求”为粒度、合读窗口固定（默认 20ms）；无认证/TLS、默认监听 `0.0.0.0`，面向厂站内网/Compose 隔离网络，上生产前应加受控网络与鉴权。
6. **Git 提交**：按约定未在用户明确要求前创建 commit；全部改动目前在 `main` 工作区，需要时可再提交。

---

## 四、结论

需求的关键点——**每连接可配接单上限（接单到回包发完占名额）、额满可等待或断开、回包发送超时只断本连接、已接单读写断线仍按合读/拆读/写屏障派发、未接单写绝不到 PLC、其他连接不等这一路回包且各带原事务号**——均已实现，并通过 75 项进程内断言与 25 项真实 HTTP 黑盒断言（各重复 3 次全绿）。`/trial/backpressure` 可直接观察“一路回包卡住、另一路写入并读回新值”，并提供断线前接单记录、回包超时/断开事件与从站实收顺序的完整证据。唯一未在本沙箱完成的是 Docker 实际构建运行（环境无 Docker），其余链路均以同版本 Python 真实进程实测通过。
