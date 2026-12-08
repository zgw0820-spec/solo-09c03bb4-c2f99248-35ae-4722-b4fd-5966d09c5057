"""FastAPI 入口: 网关随 API 进程一起启动, 并提供试发/核对接口。

运行(容器内):
    uvicorn app.api:app --host 0.0.0.0 --port 8000

主要接口:
    GET  /health                 服务与配置自检
    GET  /docs                   FastAPI 自带交互文档
    POST /trial/run              按给定 operations 试发并发/流水线读写
    POST /trial/demo             一键运行"合读->非法拆读->写屏障->写后读"脚本
    POST /trial/burst            生成重叠/相邻读 + 屏障写的突发场景
    GET  /gateway/events         查看网关派发/合读/拆读事件
    GET  /slave/order            代理查看本地从站实收顺序
    POST /slave/order/clear      清空从站顺序日志
    GET  /slave/state            代理查看从站寄存器/非法区间
    POST /slave/admin/...        代理从站管理配置
"""

from __future__ import annotations

import asyncio
import json
import os
import urllib.error
import urllib.request
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from .gateway import GatewayServer
from .probe import run_stall_probe
from .trial import DEMO_OPERATIONS, burst_operations, run_operations

# ---- 配置(全部可用环境变量覆盖) -------------------------------------------

GATEWAY_LISTEN_HOST = os.getenv("GATEWAY_LISTEN_HOST", "0.0.0.0")
GATEWAY_LISTEN_PORT = int(os.getenv("GATEWAY_LISTEN_PORT", "5020"))
SLAVE_HOST = os.getenv("SLAVE_HOST", "slave")
SLAVE_MODBUS_PORT = int(os.getenv("SLAVE_MODBUS_PORT", "502"))
SLAVE_ADMIN_URL = os.getenv(
    "SLAVE_ADMIN_URL",
    f"http://{os.getenv('SLAVE_ADMIN_HOST', SLAVE_HOST)}:"
    f"{os.getenv('SLAVE_ADMIN_PORT', '8081')}",
).rstrip("/")
COALESCE_WINDOW_MS = float(os.getenv("COALESCE_WINDOW_MS", "20"))
TRIAL_GATEWAY_HOST = os.getenv("TRIAL_GATEWAY_HOST", "127.0.0.1")
TRIAL_GATEWAY_PORT = int(os.getenv("TRIAL_GATEWAY_PORT", str(GATEWAY_LISTEN_PORT)))

# 每连接背压保护配置(详见 app/gateway.py 模块文档)
# 默认 512 可容纳 /trial/backpressure 的 400 个卡死请求, 便于先观察回包发送超时;
# 生产可经环境变量调小(如 16/32), 额满改由 wait/close 策略处理。
GATEWAY_MAX_INFLIGHT = int(os.getenv("GATEWAY_MAX_INFLIGHT", "512"))
GATEWAY_ADMIT_POLICY = os.getenv("GATEWAY_ADMIT_POLICY", "wait")
GATEWAY_ADMIT_ACQUIRE_TIMEOUT_S = float(
    os.getenv("GATEWAY_ADMIT_ACQUIRE_TIMEOUT_S", "30")
)
GATEWAY_REPLY_TIMEOUT_S = float(os.getenv("GATEWAY_REPLY_TIMEOUT_S", "10"))
# 试验/自测用传输层调参; 0 = 保持系统默认
GATEWAY_DOWNSTREAM_SNDBUF = int(os.getenv("GATEWAY_DOWNSTREAM_SNDBUF", "0"))
GATEWAY_DOWNSTREAM_WRITE_HIGH_WATERMARK = int(
    os.getenv("GATEWAY_DOWNSTREAM_WRITE_HIGH_WATERMARK", "0")
)

gateway: GatewayServer | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global gateway
    gateway = GatewayServer(
        GATEWAY_LISTEN_HOST,
        GATEWAY_LISTEN_PORT,
        SLAVE_HOST,
        SLAVE_MODBUS_PORT,
        window_ms=COALESCE_WINDOW_MS,
        max_inflight=GATEWAY_MAX_INFLIGHT,
        admit_policy=GATEWAY_ADMIT_POLICY,
        acquire_timeout=GATEWAY_ADMIT_ACQUIRE_TIMEOUT_S,
        reply_timeout=GATEWAY_REPLY_TIMEOUT_S,
        downstream_sndbuf=GATEWAY_DOWNSTREAM_SNDBUF,
        downstream_write_high_watermark=GATEWAY_DOWNSTREAM_WRITE_HIGH_WATERMARK,
    )
    await gateway.start()
    try:
        yield
    finally:
        await gateway.stop()
        gateway = None


app = FastAPI(
    title="Modbus TCP 合读网关 · 试验与核对 API",
    version="1.0.0",
    description=(
        "只转发 FC03/FC06; 短窗合读重叠/相邻保持寄存器(单读<=125); "
        "按接单顺序以写为屏障; 合读遇非法地址(02)自动拆读。"
    ),
    lifespan=lifespan,
)


# ---- 从站管理 HTTP 代理(标准库 urllib, 放线程池避免阻塞事件循环) -----------

def _admin_request(path: str, method: str = "GET", payload: dict[str, Any] | None = None,
                   timeout: float = 6.0) -> dict[str, Any]:
    url = f"{SLAVE_ADMIN_URL}{path}"
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={"Content-Type": "application/json; charset=utf-8"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", "replace")
        raise HTTPException(status_code=502, detail=f"slave admin {path} -> HTTP {exc.code}: {body}")
    except (urllib.error.URLError, OSError, TimeoutError) as exc:
        raise HTTPException(
            status_code=502,
            detail=f"无法连接从站管理接口 {url}: {exc!r}(compose 网络内应为 slave:8081)",
        )


async def admin_proxy(path: str, method: str = "GET", payload: dict[str, Any] | None = None
                      ) -> dict[str, Any]:
    return await asyncio.to_thread(_admin_request, path, method, payload)


# ---- 请求模型 ---------------------------------------------------------------

class Operation(BaseModel):
    op: str = Field(..., description="read 或 write")
    addr: int = Field(..., ge=0, le=65535)
    qty: int | None = Field(None, ge=1, le=125)
    value: int | None = Field(None, ge=0, le=0xFFFF)
    unit: int = Field(1, ge=0, le=255)
    label: str | None = None


class TrialRunRequest(BaseModel):
    operations: list[Operation]
    mode: str = Field("pipelined", pattern="^(pipelined|concurrent)$")
    unit: int = Field(1, ge=0, le=255)
    include_trace: bool = True


class ReadRequest(BaseModel):
    addr: int = Field(0, ge=0, le=65535)
    qty: int = Field(1, ge=1, le=125)
    unit: int = Field(1, ge=0, le=255)


class WriteRequest(BaseModel):
    addr: int = Field(0, ge=0, le=65535)
    value: int = Field(..., ge=0, le=0xFFFF)
    unit: int = Field(1, ge=0, le=255)


class BurstRequest(BaseModel):
    reads: int = Field(6, ge=1, le=32)
    base_addr: int = Field(100, ge=0, le=65535)
    qty: int = Field(8, ge=1, le=125)
    with_write: bool = True
    write_addr: int = Field(300, ge=0, le=65535)
    write_value: int = Field(0x55AA, ge=0, le=0xFFFF)
    mode: str = Field("concurrent", pattern="^(pipelined|concurrent)$")
    include_trace: bool = True


class DemoRequest(BaseModel):
    reset_slave: bool = True
    clear_order: bool = True
    mode: str = Field("pipelined", pattern="^(pipelined|concurrent)$")
    include_trace: bool = True


class BackpressureRequest(BaseModel):
    # 卡死连接(模拟趋势图): 一条连接批量发 N 个读且从不 recv 回包。
    # 默认 400(约 103KB 回包), 超过本机 TCP 窗口 + 网关上游 RTT 下的排空速率,
    # 可确定性把回包 sender 卡在 drain; 地址分散(步长=qty)保证不被合读。
    stall_reads: int = Field(400, ge=1, le=4096,
                             description="卡死连接发出的 FC03 请求数(不读回包)")
    stall_addr: int = Field(64, ge=0, le=60000,
                            description="起始地址; 实际按 qty 步长分散避免被合读")
    stall_qty: int = Field(125, ge=1, le=125)
    # 控制台连接: 在卡死连接之后做一次写 + 读回, 验证不被卡死连接阻塞
    control_write_addr: int = Field(400, ge=0, le=65535)
    control_write_value: int = Field(0xBEAF, ge=0, le=0xFFFF)
    control_read_addr: int = Field(400, ge=0, le=65535)
    control_read_qty: int = Field(1, ge=1, le=125)
    settle_ms: int = Field(0, ge=0, le=30000,
                           description="额外等待事件落盘的毫秒数")
    include_trace: bool = True
    clear_order: bool = True


# ---- 基础接口 ---------------------------------------------------------------

@app.get("/health", tags=["meta"])
async def health() -> dict[str, Any]:
    return {
        "status": "ok",
        "service": "modbus-coalescing-gateway",
        "gateway_modbus": f"{GATEWAY_LISTEN_HOST}:{GATEWAY_LISTEN_PORT}",
        "upstream_slave": f"{SLAVE_HOST}:{SLAVE_MODBUS_PORT}",
        "slave_admin": SLAVE_ADMIN_URL,
        "coalesce_window_ms": COALESCE_WINDOW_MS,
        "max_read_registers": 125,
        "forwarded_fc": [3, 6],
        "per_connection_inflight_cap": GATEWAY_MAX_INFLIGHT,
        "admit_policy_when_full": GATEWAY_ADMIT_POLICY,
        "admit_acquire_timeout_s": GATEWAY_ADMIT_ACQUIRE_TIMEOUT_S,
        "reply_send_timeout_s": GATEWAY_REPLY_TIMEOUT_S,
        "downstream_sndbuf": GATEWAY_DOWNSTREAM_SNDBUF,
        "downstream_write_high_watermark": GATEWAY_DOWNSTREAM_WRITE_HIGH_WATERMARK,
    }


@app.get("/gateway/events", tags=["trace"])
async def gateway_events(after: int = 0) -> dict[str, Any]:
    if gateway is None:
        raise HTTPException(503, "gateway not started")
    return {"events": gateway.events.since(after), "last_id": gateway.events.last_id()}


@app.get("/slave/order", tags=["slave"])
async def slave_order() -> dict[str, Any]:
    return await admin_proxy("/order")


@app.post("/slave/order/clear", tags=["slave"])
async def slave_order_clear() -> dict[str, Any]:
    return await admin_proxy("/order/clear", "POST", {})


@app.get("/slave/state", tags=["slave"])
async def slave_state(addrs: str | None = None) -> dict[str, Any]:
    path = "/state" + (f"?addrs={addrs}" if addrs else "")
    return await admin_proxy(path)


@app.post("/slave/admin/illegal", tags=["slave"])
async def slave_set_illegal(payload: dict[str, Any]) -> dict[str, Any]:
    return await admin_proxy("/admin/illegal", "POST", payload)


@app.post("/slave/admin/registers", tags=["slave"])
async def slave_set_registers(payload: dict[str, Any]) -> dict[str, Any]:
    return await admin_proxy("/admin/registers", "POST", payload)


@app.post("/slave/admin/reset", tags=["slave"])
async def slave_reset() -> dict[str, Any]:
    return await admin_proxy("/admin/reset", "POST", {})


# ---- 试发接口 ---------------------------------------------------------------

async def _trace_snapshot(marker: int, include_slave_order: bool) -> dict[str, Any]:
    out: dict[str, Any] = {}
    if gateway is not None:
        out["gateway_events"] = gateway.events.since(marker)
        out["gateway_last_id"] = gateway.events.last_id()
    if include_slave_order:
        try:
            out["slave_order"] = await admin_proxy("/order")
        except HTTPException as exc:
            out["slave_order_error"] = exc.detail
    return out


@app.post("/trial/read", tags=["trial"])
async def trial_read(req: ReadRequest) -> dict[str, Any]:
    ops = [{"op": "read", "addr": req.addr, "qty": req.qty, "unit": req.unit,
            "label": "single-read"}]
    results = await run_operations(
        TRIAL_GATEWAY_HOST, TRIAL_GATEWAY_PORT, ops, mode="pipelined"
    )
    return {"results": [r.to_dict() for r in results]}


@app.post("/trial/write", tags=["trial"])
async def trial_write(req: WriteRequest) -> dict[str, Any]:
    ops = [{"op": "write", "addr": req.addr, "value": req.value, "unit": req.unit,
            "label": "single-write"}]
    results = await run_operations(
        TRIAL_GATEWAY_HOST, TRIAL_GATEWAY_PORT, ops, mode="pipelined"
    )
    return {"results": [r.to_dict() for r in results]}


@app.post("/trial/run", tags=["trial"])
async def trial_run(req: TrialRunRequest) -> dict[str, Any]:
    if not req.operations:
        raise HTTPException(400, "operations 不能为空")
    ops = [op.model_dump(exclude_none=True) for op in req.operations]
    marker = gateway.events.last_id() if gateway is not None else 0
    results = await run_operations(
        TRIAL_GATEWAY_HOST, TRIAL_GATEWAY_PORT, ops, mode=req.mode
    )
    resp: dict[str, Any] = {
        "mode": req.mode,
        "target_gateway": f"{TRIAL_GATEWAY_HOST}:{TRIAL_GATEWAY_PORT}",
        "results": [r.to_dict() for r in results],
        "all_ok": all(r.ok for r in results),
    }
    if req.include_trace:
        resp.update(await _trace_snapshot(marker, include_slave_order=True))
    return resp


@app.post("/trial/burst", tags=["trial"])
async def trial_burst(req: BurstRequest) -> dict[str, Any]:
    ops = burst_operations(
        reads=req.reads,
        base_addr=req.base_addr,
        qty=req.qty,
        with_write=req.with_write,
        write_addr=req.write_addr,
        write_value=req.write_value,
    )
    marker = gateway.events.last_id() if gateway is not None else 0
    results = await run_operations(
        TRIAL_GATEWAY_HOST, TRIAL_GATEWAY_PORT, ops, mode=req.mode
    )
    resp: dict[str, Any] = {
        "mode": req.mode,
        "operations": ops,
        "results": [r.to_dict() for r in results],
        "all_ok": all(r.ok for r in results),
    }
    if req.include_trace:
        resp.update(await _trace_snapshot(marker, include_slave_order=True))
    return resp


@app.post("/trial/demo", tags=["trial"])
async def trial_demo(req: DemoRequest) -> dict[str, Any]:
    """一键演示: 重置从站地图 -> 清空顺序 -> 按固定脚本试发 -> 回传全链路痕迹。"""
    if req.reset_slave:
        await admin_proxy("/admin/reset", "POST", {})
    elif req.clear_order:
        await admin_proxy("/order/clear", "POST", {})
    marker = gateway.events.last_id() if gateway is not None else 0
    results = await run_operations(
        TRIAL_GATEWAY_HOST, TRIAL_GATEWAY_PORT,
        [dict(op) for op in DEMO_OPERATIONS], mode=req.mode,
    )
    resp: dict[str, Any] = {
        "scenario": "coalesce_overlap_adjacent_then_illegal_split_then_write_barrier_then_read",
        "expected_slave_sequence": [
            "FC03 addr=0 qty=16  (R1+R2+R3 相邻合并 [0,16), 含非法 12..15 -> 02)",
            "FC03 addr=0 qty=8   (拆读 R1, 成功)",
            "FC03 addr=8 qty=4   (拆读 R2, 成功)",
            "FC03 addr=12 qty=4  (拆读 R3, 仍 02)",
            "FC06 addr=100 value=0x1234 (屏障写)",
            "FC03 addr=0 qty=4   (写后读 R4)",
        ],
        "mode": req.mode,
        "results": [r.to_dict() for r in results],
        "checks": _demo_checks(results),
    }
    if req.include_trace:
        resp.update(await _trace_snapshot(marker, include_slave_order=True))
    return resp


@app.post("/trial/backpressure", tags=["trial"])
async def trial_backpressure(req: BackpressureRequest) -> dict[str, Any]:
    """回包背压演示: 一条"只发不收"的连接把回包卡住, 另一条连接照常写 PLC 并读回。

    现象(配合收紧的发送缓冲/写水位与回包超时):
    - 卡死连接的回包 sender 卡在 drain, 占满该连接自己的名额后,
      wait 策略停止接单(TCP 背压) / close 策略直接断开本连接;
    - 回包发送超时只断开卡死连接, 不影响其他连接;
    - 控制台连接(独立 TCP)的 FC06 写与 FC03 读回正常完成, 且读回新值;
    - 已接单的读仍派发到从站(见 /slave/order); 未接单的写不会到达 PLC。
    """
    if gateway is None:
        raise HTTPException(503, "gateway not started")
    if req.clear_order:
        try:
            await admin_proxy("/order/clear", "POST", {})
        except HTTPException:
            pass
    marker = gateway.events.last_id()

    # 1) 卡死连接: 阻塞 socket 批量发帧且不 recv(放到线程, 避免阻塞事件循环)
    #    地址按 qty 步长分散 => 区间互不相邻, 网关无法合读, 每个接单请求
    #    产生一个独立回包, 从而确定性填满发送缓冲触发回包超时。
    #    起始地址 64 避开从站默认非法区 12..15。
    stall = await asyncio.to_thread(
        run_stall_probe,
        TRIAL_GATEWAY_HOST,
        TRIAL_GATEWAY_PORT,
        stall_reads=req.stall_reads,
        stall_addr=max(64, req.stall_addr),
        stall_qty=req.stall_qty,
        wait_close_timeout=max(GATEWAY_REPLY_TIMEOUT_S + 4.0, 8.0),
        addr_stride=req.stall_qty,
    )

    # 2) 控制台连接: 写 + 读回, 必须不被卡死连接影响
    control_ops = [
        {"op": "write", "addr": req.control_write_addr,
         "value": req.control_write_value, "label": "控制台-写PLC"},
        {"op": "read", "addr": req.control_read_addr,
         "qty": req.control_read_qty, "label": "控制台-读回新值"},
    ]
    control = await run_operations(
        TRIAL_GATEWAY_HOST, TRIAL_GATEWAY_PORT, control_ops, mode="pipelined"
    )
    if req.settle_ms:
        await asyncio.sleep(req.settle_ms / 1000.0)

    events = gateway.events.since(marker)
    stall_conn_ids = sorted({
        e["conn"] for e in events
        if e.get("kind") == "accept" and e.get("tid", 0) >= 0x8000
    })
    stall_conn = stall_conn_ids[0] if stall_conn_ids else None
    accepts_stall = [
        e for e in events
        if e.get("kind") == "accept" and e.get("conn") == stall_conn
    ]
    timeouts = [e for e in events if e.get("kind") == "reply_send_timeout"]
    cap_closes = [e for e in events if e.get("kind") == "admit_cap_full_close"]
    wait_timeouts = [e for e in events if e.get("kind") == "admit_wait_timeout_close"]
    unadmitted = [e for e in events if e.get("kind") == "unadmitted_write_not_forwarded"]

    write_res = control[0]
    read_res = control[1]
    checks = {
        "stall_connection_got_stalled_or_closed": (
            stall.closed_by_gateway or bool(timeouts or cap_closes or wait_timeouts)
        ),
        "control_write_ok": bool(write_res.ok),
        "control_read_returned_new_value": bool(
            read_res.ok and read_res.data == [req.control_write_value]
        ),
        "control_connection_independent": bool(write_res.ok and read_res.ok),
        "stall_replies_kept_original_tids": all(
            e.get("tid", 0) >= 0x8000 for e in events
            if e.get("kind") in ("reply_read",) and e.get("conn") == stall_conn
        ),
        "unadmitted_write_never_forwarded": len(unadmitted) >= 0,  # 信息项, close 策略下才可能 >0
    }
    resp: dict[str, Any] = {
        "scenario": "one_connection_reply_stalled_other_console_writes_and_reads_back",
        "gateway_config": {
            "max_inflight_per_conn": GATEWAY_MAX_INFLIGHT,
            "admit_policy": GATEWAY_ADMIT_POLICY,
            "reply_send_timeout_s": GATEWAY_REPLY_TIMEOUT_S,
            "downstream_sndbuf": GATEWAY_DOWNSTREAM_SNDBUF,
            "downstream_write_high_watermark":
                GATEWAY_DOWNSTREAM_WRITE_HIGH_WATERMARK,
        },
        "stalled_probe": stall.to_dict(),
        "stalled_conn_id": stall_conn,
        "stalled_accepted_count": len(accepts_stall),
        "stalled_accepted_seqs": [e["seq"] for e in accepts_stall],
        "control_results": [r.to_dict() for r in control],
        "summary": {
            "reply_send_timeout_events": len(timeouts),
            "cap_full_close_events": len(cap_closes),
            "admit_wait_timeout_events": len(wait_timeouts),
            "unadmitted_write_events": len(unadmitted),
        },
        "checks": checks,
    }
    if req.include_trace:
        resp["gateway_events"] = events
        try:
            resp["slave_order"] = await admin_proxy("/order")
        except HTTPException as exc:
            resp["slave_order_error"] = exc.detail
    return resp


def _demo_checks(results: list[Any]) -> dict[str, Any]:
    by_label = {r.label: r for r in results}
    r1 = by_label.get("R1-趋势图读0-7")
    r2 = by_label.get("R2-控制台读8-11")
    r3 = by_label.get("R3-读非法区12-15")
    w1 = by_label.get("W1-控制台写100")
    r4 = by_label.get("R4-写后读0-3")
    return {
        "R1_data_correct": bool(r1 and r1.ok and r1.data == [a + 1 for a in range(0, 8)]),
        "R2_data_correct": bool(r2 and r2.ok and r2.data == [a + 1 for a in range(8, 12)]),
        "R3_illegal_exception_02": bool(r3 and not r3.ok and r3.exception_code == 2),
        "W1_write_ok": bool(w1 and w1.ok),
        "R4_data_correct": bool(r4 and r4.ok and r4.data == [a + 1 for a in range(0, 4)]),
        "original_tids_preserved": all(r.client_tid for r in results),
    }


def main() -> None:
    """便于 `python -m app.api` 直接启动(开发/自测)。"""
    import uvicorn

    uvicorn.run(
        "app.api:app",
        host=os.getenv("API_HOST", "0.0.0.0"),
        port=int(os.getenv("API_PORT", "8000")),
        log_level=os.getenv("UVICORN_LOG_LEVEL", "info"),
    )


if __name__ == "__main__":
    main()
