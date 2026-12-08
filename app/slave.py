"""本地 Modbus TCP 从站(厂站 PLC 模拟)。

职责:
- 实现 FC03/FC06(也对其他 FC 回非法功能异常, 便于验证网关只转发 03/06);
- 维护 65536 个保持寄存器, 默认值 pattern=(addr+1)&0xFFFF, 便于核对切片;
- 可配置"非法地址区间"(默认 12..15), 落在区间内的读/写回异常码 02,
  用于触发网关的合读失败 -> 拆读流程;
- 记录每一个实际收到的 Modbus 请求的"实收顺序"(n 单调递增), 并通过
  内置管理 HTTP(默认 8081)暴露 /order 等接口, 供 FastAPI 代理查看;
- 管理接口还可清空顺序日志、改寄存器、改非法区间、重置演示场景。

管理 HTTP 只用标准库 ThreadingHTTPServer, 跑在守护线程; 与 asyncio
Modbus 服务之间用一把 RLock 保护状态。
"""

from __future__ import annotations

import asyncio
import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from .modbus import (
    EXC_ILLEGAL_DATA_ADDRESS,
    EXC_ILLEGAL_DATA_VALUE,
    EXC_ILLEGAL_FUNCTION,
    FC_READ_HOLDING,
    FC_WRITE_SINGLE,
    MAX_READ_REGS,
    build_exception_pdu,
    build_read_response_pdu,
    build_write_response_pdu,
    build_frame,
    read_frame,
)

REGISTER_COUNT = 65536
DEFAULT_ILLEGAL_RANGES: list[tuple[int, int]] = [(12, 15)]


def parse_ranges(text: str) -> list[tuple[int, int]]:
    """解析 '12-15,30-31' / '12' / '12..15' 形式的闭区间列表。"""
    ranges: list[tuple[int, int]] = []
    if not text:
        return ranges
    for part in text.replace("..", "-").split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            a, b = part.split("-", 1)
            lo, hi = int(a.strip()), int(b.strip())
        else:
            lo = hi = int(part)
        if lo > hi:
            lo, hi = hi, lo
        if not (0 <= lo <= 65535 and 0 <= hi <= 65535):
            raise ValueError(f"range out of register space: {part}")
        ranges.append((lo, hi))
    ranges.sort()
    return ranges


def default_register_value(addr: int) -> int:
    return (addr + 1) & 0xFFFF


class SlaveState:
    """从站共享状态(寄存器表 + 非法区间 + 实收顺序日志)。"""

    def __init__(
        self,
        illegal_ranges: list[tuple[int, int]] | None = None,
        init_values: dict[int, int] | None = None,
    ):
        self.lock = threading.RLock()
        self.regs: list[int] = [default_register_value(a) for a in range(REGISTER_COUNT)]
        if init_values:
            for addr, value in init_values.items():
                self.regs[addr & 0xFFFF] = int(value) & 0xFFFF
        self.illegal_ranges: list[tuple[int, int]] = list(
            DEFAULT_ILLEGAL_RANGES if illegal_ranges is None else illegal_ranges
        )
        self.order: list[dict[str, Any]] = []
        self._order_seq = 0

    # ---- 配置 -------------------------------------------------------------

    def set_illegal_ranges(self, ranges: list[tuple[int, int]]) -> None:
        with self.lock:
            self.illegal_ranges = sorted(ranges)

    def set_registers(self, values: dict[int, int]) -> None:
        with self.lock:
            for addr, value in values.items():
                self.regs[int(addr) & 0xFFFF] = int(value) & 0xFFFF

    def reset_demo(self) -> None:
        """恢复默认演示地图: pattern 值 + 非法 12..15 + 清空顺序。"""
        with self.lock:
            for a in range(REGISTER_COUNT):
                self.regs[a] = default_register_value(a)
            self.illegal_ranges = list(DEFAULT_ILLEGAL_RANGES)
            self.order.clear()
            self._order_seq = 0

    def clear_order(self) -> int:
        with self.lock:
            n = len(self.order)
            self.order.clear()
            self._order_seq = 0
            return n

    # ---- 查询 -------------------------------------------------------------

    def is_illegal(self, lo: int, hi: int) -> bool:
        """闭区间 [lo, hi] 与任一非法区间相交即非法。"""
        with self.lock:
            for rlo, rhi in self.illegal_ranges:
                if lo <= rhi and rlo <= hi:
                    return True
        return False

    def read_regs(self, addr: int, qty: int) -> list[int]:
        with self.lock:
            return list(self.regs[addr:addr + qty])

    def write_reg(self, addr: int, value: int) -> None:
        with self.lock:
            self.regs[addr] = value & 0xFFFF

    def snapshot(self, addrs: list[int] | None = None) -> dict[str, Any]:
        with self.lock:
            if addrs:
                regs = {str(a): self.regs[a & 0xFFFF] for a in addrs}
            else:
                # 只回传前 64 个, 避免响应过大
                regs = {str(a): self.regs[a] for a in range(64)}
            return {
                "register_count": REGISTER_COUNT,
                "illegal_ranges": [list(r) for r in self.illegal_ranges],
                "registers": regs,
                "order_count": len(self.order),
            }

    # ---- 实收顺序日志 -----------------------------------------------------

    def log_receipt(
        self,
        *,
        peer: str,
        tid: int,
        unit: int,
        fc: int,
        addr: int | None,
        qty: int | None = None,
        value: int | None = None,
    ) -> dict[str, Any]:
        with self.lock:
            self._order_seq += 1
            entry = {
                "n": self._order_seq,
                "recv_wall": round(time.time(), 6),
                "peer": peer,
                "tid": tid,
                "unit": unit,
                "fc": fc,
                "fc_name": {
                    FC_READ_HOLDING: "read_holding",
                    FC_WRITE_SINGLE: "write_single",
                }.get(fc, f"fc_{fc:02x}"),
                "addr": addr,
                "qty": qty,
                "value": value,
                "result": "pending",
                "exception_code": None,
            }
            self.order.append(entry)
            return entry

    def update_result(self, entry: dict[str, Any], *, ok: bool, code: int | None = None) -> None:
        with self.lock:
            entry["result"] = "ok" if ok else "exception"
            entry["exception_code"] = code

    def get_order(self) -> list[dict[str, Any]]:
        with self.lock:
            return [dict(e) for e in self.order]


async def run_modbus_server(
    state: SlaveState, host: str, port: int
) -> asyncio.AbstractServer:
    """启动从站 Modbus TCP 服务(异步)。"""

    async def handle(reader: Any, writer: Any) -> None:
        peer = str(writer.get_extra_info("peername"))
        try:
            while True:
                try:
                    tid, unit, pdu = await read_frame(reader)
                except EOFError:
                    break
                except Exception:
                    break
                if not pdu:
                    break
                fc = pdu[0]
                addr = qty = value = None
                if fc == FC_READ_HOLDING and len(pdu) == 5:
                    addr, qty = int.from_bytes(pdu[1:3], "big"), int.from_bytes(pdu[3:5], "big")
                elif fc == FC_WRITE_SINGLE and len(pdu) == 5:
                    addr, value = int.from_bytes(pdu[1:3], "big"), int.from_bytes(pdu[3:5], "big")

                entry = state.log_receipt(
                    peer=peer, tid=tid, unit=unit, fc=fc,
                    addr=addr, qty=qty, value=value,
                )

                resp_pdu: bytes
                try:
                    if fc == FC_READ_HOLDING:
                        if len(pdu) != 5 or not (1 <= qty <= MAX_READ_REGS):
                            state.update_result(entry, ok=False, code=EXC_ILLEGAL_DATA_VALUE)
                            resp_pdu = build_exception_pdu(fc, EXC_ILLEGAL_DATA_VALUE)
                        elif state.is_illegal(addr, addr + qty - 1):
                            state.update_result(entry, ok=False, code=EXC_ILLEGAL_DATA_ADDRESS)
                            resp_pdu = build_exception_pdu(fc, EXC_ILLEGAL_DATA_ADDRESS)
                        else:
                            data = state.read_regs(addr, qty)
                            state.update_result(entry, ok=True)
                            resp_pdu = build_read_response_pdu(data)
                    elif fc == FC_WRITE_SINGLE:
                        if len(pdu) != 5:
                            state.update_result(entry, ok=False, code=EXC_ILLEGAL_DATA_VALUE)
                            resp_pdu = build_exception_pdu(fc, EXC_ILLEGAL_DATA_VALUE)
                        elif state.is_illegal(addr, addr):
                            state.update_result(entry, ok=False, code=EXC_ILLEGAL_DATA_ADDRESS)
                            resp_pdu = build_exception_pdu(fc, EXC_ILLEGAL_DATA_ADDRESS)
                        else:
                            state.write_reg(addr, value)
                            state.update_result(entry, ok=True)
                            resp_pdu = build_write_response_pdu(addr, value)
                    else:
                        state.update_result(entry, ok=False, code=EXC_ILLEGAL_FUNCTION)
                        resp_pdu = build_exception_pdu(fc, EXC_ILLEGAL_FUNCTION)
                except Exception as exc:  # 从站内部兜底
                    state.update_result(entry, ok=False, code=EXC_ILLEGAL_FUNCTION)
                    resp_pdu = build_exception_pdu(fc, 0x04)
                    entry["error"] = repr(exc)

                writer.write(build_frame(tid, unit, resp_pdu))
                await writer.drain()
        except (ConnectionError, OSError):
            pass
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except OSError:
                pass

    server = await asyncio.start_server(handle, host, port)
    return server


class _AdminHandler(BaseHTTPRequestHandler):
    server_version = "SlaveAdmin/1.0"

    @property
    def state(self) -> SlaveState:
        # state 由 start_admin_http 挂在 ThreadingHTTPServer 实例上
        return self.server.state  # type: ignore[attr-defined]

    def log_message(self, fmt: str, *args: Any) -> None:  # 静音默认访问日志
        return

    def _send_json(self, obj: Any, status: int = 200) -> None:
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return {}
        raw = self.rfile.read(length)
        try:
            data = json.loads(raw.decode("utf-8"))
            return data if isinstance(data, dict) else {}
        except json.JSONDecodeError:
            return {}

    def do_GET(self) -> None:  # noqa: N802
        path = self.path.split("?", 1)[0]
        if path == "/health":
            self._send_json({"status": "ok", "role": "slave"})
        elif path == "/order":
            self._send_json({"order": self.state.get_order(), "count": len(self.state.order)})
        elif path == "/state":
            addrs = None
            qs = self.path.split("?", 1)[1] if "?" in self.path else ""
            for kv in qs.split("&"):
                if kv.startswith("addrs="):
                    try:
                        addrs = [int(x) for x in kv.split("=", 1)[1].split(",") if x]
                    except ValueError:
                        addrs = None
            self._send_json(self.state.snapshot(addrs))
        else:
            self._send_json({"error": "not found", "path": path}, status=404)

    def do_POST(self) -> None:  # noqa: N802
        path = self.path.split("?", 1)[0]
        data = self._read_json()
        try:
            if path == "/order/clear":
                n = self.state.clear_order()
                self._send_json({"cleared": n})
            elif path == "/admin/illegal":
                ranges = [tuple(r) for r in data.get("ranges", [])]
                self.state.set_illegal_ranges(ranges)
                self._send_json({"illegal_ranges": [list(r) for r in self.state.illegal_ranges]})
            elif path == "/admin/registers":
                values = {int(k): int(v) for k, v in data.get("registers", {}).items()}
                self.state.set_registers(values)
                self._send_json({"updated": len(values)})
            elif path == "/admin/reset":
                self.state.reset_demo()
                self._send_json({"reset": True, "illegal_ranges": DEFAULT_ILLEGAL_RANGES})
            else:
                self._send_json({"error": "not found", "path": path}, status=404)
        except Exception as exc:
            self._send_json({"error": repr(exc)}, status=400)


def start_admin_http(state: SlaveState, host: str, port: int) -> ThreadingHTTPServer:
    httpd = ThreadingHTTPServer((host, port), _AdminHandler)
    httpd.state = state  # type: ignore[attr-defined]
    thread = threading.Thread(target=httpd.serve_forever, name="slave-admin-http", daemon=True)
    thread.start()
    return httpd


def build_state_from_env() -> SlaveState:
    illegal_text = os.getenv("SLAVE_ILLEGAL_RANGES", "12-15")
    ranges = parse_ranges(illegal_text) if illegal_text.strip() else []
    init_values: dict[int, int] = {}
    init_text = os.getenv("SLAVE_INIT_REGISTERS", "")
    if init_text.strip():
        for pair in init_text.split(";"):
            if "=" in pair:
                k, v = pair.split("=", 1)
                init_values[int(k)] = int(v, 0) & 0xFFFF
    return SlaveState(illegal_ranges=ranges, init_values=init_values)


async def amain() -> None:
    state = build_state_from_env()
    modbus_host = os.getenv("SLAVE_MODBUS_HOST", "0.0.0.0")
    modbus_port = int(os.getenv("SLAVE_MODBUS_PORT", "502"))
    admin_host = os.getenv("SLAVE_ADMIN_HOST", "0.0.0.0")
    admin_port = int(os.getenv("SLAVE_ADMIN_PORT", "8081"))

    httpd = start_admin_http(state, admin_host, admin_port)
    server = await run_modbus_server(state, modbus_host, modbus_port)
    print(
        f"[slave] Modbus TCP listening on {modbus_host}:{modbus_port} "
        f"(illegal={state.illegal_ranges})",
        flush=True,
    )
    print(f"[slave] admin HTTP listening on {admin_host}:{admin_port} "
          f"(GET /order, /state; POST /order/clear, /admin/...)", flush=True)
    try:
        async with server:
            await server.serve_forever()
    finally:
        httpd.shutdown()


if __name__ == "__main__":
    asyncio.run(amain())
