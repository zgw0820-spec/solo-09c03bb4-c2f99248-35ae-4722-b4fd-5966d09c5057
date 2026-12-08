"""回包背压试验探针: 一条"只发不收"的 Modbus TCP 客户端连接。

正常 asyncio 客户端会持续 recv, 内核窗口一直排空, 无法制造"回包发不出去"
的真实场景。本探针用阻塞式裸 socket 连上网关后**绝不读取任何字节**,
配合网关侧收紧的发送缓冲/写水位, 可以确定性地让该连接的回包 sender 卡在
drain(), 用于观察:
- 该连接占满自己的接单名额后的 wait/close 行为;
- 回包发送超时只断开本连接;
- 其他连接的读写不受影响(调度协程不被卡住);
- 已接单请求仍按合读/拆读/写屏障规则派发到从站, 未接单的写不到 PLC。

探针只依赖标准库; 帧编码复用 app.modbus。
"""

from __future__ import annotations

import select
import socket
import struct
import time
from dataclasses import dataclass, field

from .modbus import (
    build_frame,
    build_read_request_pdu,
    build_write_request_pdu,
)


@dataclass
class StallProbeResult:
    """探针一次试验的痕迹。"""

    connected: bool = False
    peer: str | None = None
    sent_frames: int = 0
    sent_bytes: int = 0
    read_frames: int = 0          # 实际从 socket 读出的回包数(探针默认不读 => 0)
    closed_by_gateway: bool = False
    close_reason: str | None = None
    elapsed_ms: float | None = None
    error: str | None = None
    sent_tids: list[int] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "connected": self.connected,
            "peer": self.peer,
            "sent_frames": self.sent_frames,
            "sent_bytes": self.sent_bytes,
            "read_frames": self.read_frames,
            "closed_by_gateway": self.closed_by_gateway,
            "close_reason": self.close_reason,
            "elapsed_ms": self.elapsed_ms,
            "error": self.error,
            "sent_tids": self.sent_tids,
        }


class StalledModbusClient:
    """阻塞式 Modbus 客户端: 连接后批量发帧, 默认不 recv(模拟趋势图卡死)。"""

    def __init__(
        self,
        host: str,
        port: int,
        *,
        connect_timeout: float = 5.0,
        rcvbuf: int | None = 128,
    ):
        self.host = host
        self.port = port
        self.connect_timeout = connect_timeout
        self.rcvbuf = rcvbuf
        self.sock: socket.socket | None = None

    def connect(self) -> socket.socket:
        sock = socket.create_connection((self.host, self.port), self.connect_timeout)
        # 尽量缩小本地接收窗口(内核有最小值, 实际值以系统为准)
        if self.rcvbuf:
            try:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, self.rcvbuf)
            except OSError:
                pass
        sock.settimeout(self.connect_timeout)
        self.sock = sock
        return sock

    def send_reads(
        self,
        count: int,
        addr: int = 0,
        qty: int = 125,
        *,
        unit: int = 1,
        tid_start: int = 0x8000,
        addr_stride: int = 0,
    ) -> list[int]:
        """批量发 count 个 FC03 请求帧(不读回包), 返回使用的 TID 列表。

        addr_stride>0 时每个请求地址按 stride 递增(在合法寄存器空间内循环),
        使各请求区间互不相邻 => 网关无法合读, 每个接单请求产生独立回包,
        便于确定性制造回包背压。addr_stride=0 时全部读同一地址(会被合读)。
        TID 在 0x8000..0xFFFF 区间内回绕, 便于在网关事件流里识别探针请求。
        """
        if self.sock is None:
            raise RuntimeError("connect first")
        tids: list[int] = []
        total = 0
        usable = 65536 - qty  # 保证 addr+qty 不越界
        for i in range(count):
            tid = (tid_start + i) & 0xFFFF
            if addr_stride:
                cur = (addr + i * addr_stride) % max(1, usable)
            else:
                cur = addr
            frame = build_frame(tid, unit, build_read_request_pdu(cur, qty))
            self.sock.sendall(frame)
            total += len(frame)
            tids.append(tid)
        return tids

    def send_write(self, addr: int, value: int, *, unit: int = 1,
                   tid: int = 0x4FFF) -> int:
        if self.sock is None:
            raise RuntimeError("connect first")
        frame = build_frame(tid, unit, build_write_request_pdu(addr, value))
        self.sock.sendall(frame)
        return tid

    def drain_available(self, *, max_frames: int = 1024,
                        per_read_timeout: float = 0.2) -> int:
        """可选: 读出当前内核缓冲里已有的回包(让连接"恢复")。"""
        if self.sock is None:
            return 0
        read_frames = 0
        self.sock.settimeout(per_read_timeout)
        for _ in range(max_frames):
            try:
                prefix = self._recv_exact(6)
            except socket.timeout:
                break
            except OSError:
                break
            _tid, _pid, length = struct.unpack(">HHH", prefix)
            try:
                self._recv_exact(length)
            except OSError:
                break
            read_frames += 1
        return read_frames

    def _recv_exact(self, n: int) -> bytes:
        buf = bytearray()
        while len(buf) < n:
            chunk = self.sock.recv(n - len(buf))  # type: ignore[union-attr]
            if not chunk:
                raise ConnectionError("peer closed")
            buf.extend(chunk)
        return bytes(buf)

    def wait_closed(self, *, timeout: float = 10.0) -> tuple[bool, str | None]:
        """等待对端关闭, **全程不消费任何回包字节**(关键: 否则会打开接收窗口,
        把网关的发送缓冲持续排空, 永远造不出回包背压)。

        用 select 等待 socket 可读, 再以 MSG_PEEK 窥探:
        - peek 得 b""        => 对端 FIN, 连接已关;
        - peek 抛 ECONNRESET => 对端 RST(常因对端关闭时本端还有未读数据);
        - peek 得到数据      => 回包已到达但连接仍开, 继续等待, 不读出;
        - 超时仍可读且只有数据 => 返回 (False, "data_available")。
        """
        if self.sock is None:
            return False, "no socket"
        deadline = time.monotonic() + timeout
        saw_data = False
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False, ("data_available" if saw_data else "timeout")
            readable, _, _ = select.select([self.sock], [], [], min(remaining, 0.5))
            if not readable:
                continue
            try:
                peeked = self.sock.recv(1, socket.MSG_PEEK)
            except OSError as exc:
                # ECONNRESET/EPIPE 等: 对端已关闭
                return True, f"reset:{exc.__class__.__name__}"
            if peeked == b"":
                return True, ("fin-after-data" if saw_data else "fin")
            saw_data = True
            # 有数据但连接未关: 不读出(不消费), 短暂让出后继续探
            time.sleep(0.01)

    def close(self) -> None:
        if self.sock is not None:
            with _suppress_oserror():
                self.sock.close()
            self.sock = None


class _suppress_oserror:
    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return exc_type is not None and issubclass(exc_type, OSError)


def run_stall_probe(
    host: str,
    port: int,
    *,
    stall_reads: int,
    stall_addr: int = 0,
    stall_qty: int = 125,
    wait_close_timeout: float = 8.0,
    rcvbuf: int = 128,
    addr_stride: int = 0,
) -> StallProbeResult:
    """同步探针入口(在 FastAPI 中通过 asyncio.to_thread 调用)。

    流程: 建连 -> 发 stall_reads 个读请求 -> 不读回包 -> 等待网关因回包超时
    或名额策略关闭本连接。addr_stride>0 时用分散地址避免被网关合读。
    """
    result = StallProbeResult()
    probe = StalledModbusClient(host, port, rcvbuf=rcvbuf)
    t0 = time.perf_counter()
    try:
        sock = probe.connect()
        result.connected = True
        result.peer = str(sock.getpeername())
        tids = probe.send_reads(
            stall_reads,
            addr=stall_addr,
            qty=stall_qty,
            addr_stride=addr_stride,
        )
        result.sent_frames = stall_reads
        result.sent_tids = tids
        result.sent_bytes = sum(
            len(build_frame(t, 1, build_read_request_pdu(stall_addr, stall_qty)))
            for t in tids
        )
        closed, reason = probe.wait_closed(timeout=wait_close_timeout)
        result.closed_by_gateway = closed
        result.close_reason = reason
    except OSError as exc:
        result.error = f"{exc.__class__.__name__}: {exc}"
    finally:
        result.elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)
        probe.close()
    return result
