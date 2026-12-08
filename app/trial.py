"""FastAPI 试验入口使用的 Modbus 试发客户端。

两种发送模式:
- pipelined(默认, 用于确定性演示): 同一条 TCP 连接上按操作列表顺序一次性
  发出全部请求帧(各用独立 TID), 再按 TID 收齐响应。TCP 保序 + 网关按帧
  入队, 因此网关接单顺序严格等于 operations 列表顺序, 可精确验证
  "先到的读在写入前完成、后到的读等写应答"。
- concurrent: 每个操作新建一条连接并并发执行, 模拟趋势图/控制台多客户端
  同时访问; 用于压力/合读命中率观察。
"""

from __future__ import annotations

import asyncio
import itertools
import struct
import time
from dataclasses import dataclass
from typing import Any

from .modbus import (
    FC_READ_HOLDING,
    FC_WRITE_SINGLE,
    ModbusError,
    ModbusTcpClient,
    build_frame,
    build_read_request_pdu,
    build_write_request_pdu,
    parse_read_response,
    read_frame,
)

# 标准演示场景(配合从站默认地图: 寄存器值=addr+1, 非法区间 12..15):
#   R1 读 0..7   (合法)
#   R2 读 8..11  (合法, 与 R1 相邻 -> 与 R1/R3 连成 [0,16) 合读)
#   R3 读 12..15 (覆盖非法区间 -> 合读报 02 -> 拆读; R3 单读仍 02)
#   W1 写 100=0x1234 (屏障写, 必须在拆读全部结束后才发)
#   R4 读 0..3   (写之后到达的读, 必须等写应答后才发)
DEMO_OPERATIONS: list[dict[str, Any]] = [
    {"op": "read", "addr": 0, "qty": 8, "label": "R1-趋势图读0-7"},
    {"op": "read", "addr": 8, "qty": 4, "label": "R2-控制台读8-11"},
    {"op": "read", "addr": 12, "qty": 4, "label": "R3-读非法区12-15"},
    {"op": "write", "addr": 100, "value": 0x1234, "label": "W1-控制台写100"},
    {"op": "read", "addr": 0, "qty": 4, "label": "R4-写后读0-3"},
]


@dataclass
class OpResult:
    index: int
    label: str
    op: str
    addr: int
    qty: int | None
    value: int | None
    client_tid: int
    ok: bool
    data: list[int] | None = None
    exception_code: int | None = None
    error: str | None = None
    elapsed_ms: float | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "index": self.index,
            "label": self.label,
            "op": self.op,
            "addr": self.addr,
            "qty": self.qty,
            "value": self.value,
            "client_tid": self.client_tid,
            "ok": self.ok,
            "data": self.data,
            "exception_code": self.exception_code,
            "error": self.error,
            "elapsed_ms": self.elapsed_ms,
        }


def _op_pdu(op: dict[str, Any]) -> bytes:
    if op.get("op") == "read":
        return build_read_request_pdu(int(op["addr"]), int(op.get("qty", 1)))
    if op.get("op") == "write":
        return build_write_request_pdu(int(op["addr"]), int(op.get("value", 0)))
    raise ValueError(f"unknown op: {op.get('op')!r} (only read/write)")


async def run_pipelined(
    host: str, port: int, operations: list[dict[str, Any]], *, unit: int = 1
) -> list[OpResult]:
    """单连接流水线: 按序发全部帧, 按 TID 收响应并归位。"""
    reader, writer = await asyncio.wait_for(
        asyncio.open_connection(host, port), timeout=5.0
    )
    tids = itertools.count(1)
    sent: list[tuple[int, dict[str, Any], int]] = []  # (tid, op, index)
    results: dict[int, OpResult] = {}
    start = time.perf_counter()
    try:
        for index, op in enumerate(operations):
            tid = next(tids) & 0xFFFF
            pdu = _op_pdu(op)
            writer.write(build_frame(tid, int(op.get("unit", unit)), pdu))
            sent.append((tid, op, index))
        await writer.drain()

        pending = {tid: (op, index) for tid, op, index in sent}
        deadline = time.perf_counter() + 15.0
        while pending and time.perf_counter() < deadline:
            timeout = max(0.05, deadline - time.perf_counter())
            tid_r, _unit_r, resp_pdu = await asyncio.wait_for(
                read_frame(reader), timeout=timeout
            )
            op, index = pending.pop(tid_r)
            results[index] = _interpret_response(index, op, tid_r, resp_pdu, start)
        for tid, op, index in sent:
            if index not in results:
                results[index] = OpResult(
                    index=index, label=str(op.get("label", "")), op=op["op"],
                    addr=int(op["addr"]), qty=op.get("qty"), value=op.get("value"),
                    client_tid=tid, ok=False, error="timeout waiting response",
                )
    finally:
        try:
            writer.close()
            await writer.wait_closed()
        except OSError:
            pass
    return [results[i] for i in range(len(operations))]


def _interpret_response(
    index: int, op: dict[str, Any], tid: int, pdu: bytes, start: float
) -> OpResult:
    elapsed = round((time.perf_counter() - start) * 1000, 2)
    base = dict(
        index=index,
        label=str(op.get("label", "")),
        op=str(op["op"]),
        addr=int(op["addr"]),
        qty=op.get("qty"),
        value=op.get("value"),
        client_tid=tid,
        elapsed_ms=elapsed,
    )
    if not pdu:
        return OpResult(**base, ok=False, error="empty response")
    fc = pdu[0]
    if fc & 0x80:
        code = pdu[1] if len(pdu) > 1 else 0
        return OpResult(**base, ok=False, exception_code=code,
                         error=f"Modbus exception 0x{code:02X}")
    try:
        if op["op"] == "read":
            data = parse_read_response(pdu)
            return OpResult(**base, ok=True, data=data)
        else:
            addr, value = struct.unpack(">HH", pdu[1:5])
            if (addr, value) != (int(op["addr"]), int(op.get("value", 0)) & 0xFFFF):
                return OpResult(**base, ok=False,
                                error=f"echo mismatch {(addr, value)}")
            return OpResult(**base, ok=True)
    except Exception as exc:  # 协议解析失败
        return OpResult(**base, ok=False, error=repr(exc))


async def run_concurrent(
    host: str, port: int, operations: list[dict[str, Any]], *, unit: int = 1
) -> list[OpResult]:
    """每操作一条连接并发执行(任务按列表顺序创建)。"""

    async def one(index: int, op: dict[str, Any]) -> OpResult:
        client = ModbusTcpClient(host, port, response_timeout=8.0)
        start = time.perf_counter()
        tid = 0
        try:
            u = int(op.get("unit", unit))
            if op["op"] == "read":
                data = await client.read_holding_registers(
                    int(op["addr"]), int(op.get("qty", 1)), u
                )
                tid = client.last_tid
                return OpResult(
                    index=index, label=str(op.get("label", "")), op="read",
                    addr=int(op["addr"]), qty=int(op.get("qty", 1)),
                    value=None, client_tid=tid, ok=True, data=data,
                    elapsed_ms=round((time.perf_counter() - start) * 1000, 2),
                )
            await client.write_single_register(
                int(op["addr"]), int(op.get("value", 0)), u
            )
            tid = client.last_tid
            return OpResult(
                index=index, label=str(op.get("label", "")), op="write",
                addr=int(op["addr"]), qty=None, value=int(op.get("value", 0)),
                client_tid=tid, ok=True,
                elapsed_ms=round((time.perf_counter() - start) * 1000, 2),
            )
        except ModbusError as exc:
            return OpResult(
                index=index, label=str(op.get("label", "")), op=str(op["op"]),
                addr=int(op["addr"]), qty=op.get("qty"), value=op.get("value"),
                client_tid=client.last_tid or tid, ok=False,
                exception_code=exc.code, error=str(exc),
                elapsed_ms=round((time.perf_counter() - start) * 1000, 2),
            )
        except Exception as exc:
            return OpResult(
                index=index, label=str(op.get("label", "")), op=str(op["op"]),
                addr=int(op["addr"]), qty=op.get("qty"), value=op.get("value"),
                client_tid=client.last_tid or tid, ok=False, error=repr(exc),
                elapsed_ms=round((time.perf_counter() - start) * 1000, 2),
            )
        finally:
            await client.close()

    results = await asyncio.gather(*(one(i, op) for i, op in enumerate(operations)))
    return list(results)


async def run_operations(
    host: str,
    port: int,
    operations: list[dict[str, Any]],
    mode: str = "pipelined",
) -> list[OpResult]:
    if mode == "concurrent":
        return await run_concurrent(host, port, operations)
    if mode == "pipelined":
        return await run_pipelined(host, port, operations)
    raise ValueError(f"unknown mode {mode!r} (pipelined|concurrent)")


def burst_operations(
    *,
    reads: int = 6,
    base_addr: int = 100,
    qty: int = 8,
    with_write: bool = True,
    write_addr: int = 300,
    write_value: int = 0x55AA,
) -> list[dict[str, Any]]:
    """生成一组地址重叠/相邻的并发读写操作(用于 /trial/burst)。

    默认 base_addr=100 落在从站默认非法区(12..15)之外, 保证突发全部成功;
    想观察拆读请用 /trial/demo(地址 0..15 跨越非法区)。
    """
    ops: list[dict[str, Any]] = []
    for i in range(reads):
        # 相邻滑动窗口: 起点每次 +4, 长度 8 => 区间互相重叠
        ops.append({
            "op": "read",
            "addr": base_addr + i * 4,
            "qty": qty,
            "label": f"burst-read-{i}",
        })
    if with_write:
        # 写插在中间位置, 验证屏障语义
        mid = len(ops) // 2
        ops.insert(mid, {
            "op": "write", "addr": write_addr, "value": write_value,
            "label": "burst-write-barrier",
        })
    return ops
