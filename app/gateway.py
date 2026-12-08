"""Modbus TCP 网关: 只转发 FC03/FC06, 带短窗合读与非法地址拆读。

接单顺序与派发语义(本模块的核心约定):
1. 每个下游请求在网关读循环中按字节到达顺序分配单调递增 seq, 进入唯一队列。
2. 调度器只有一个派发协程, 严格按 seq 顺序处理:
   - 读到 FC03: 开启一个长度为 coalesce_window 的"合读短窗", 把窗内连续到达的
     读请求收集为一批; 窗内若到达 FC06, 该写成为"屏障", 提前关窗。
   - 一批读按 Unit ID 分组, 把地址重叠或相邻的区间合并成连续段, 每段按
     单次最多 125 个寄存器切块, 依次向上游 FC03; 全部成功后按各客户端
     原始 TID 回送各自切片。
   - 若某个合读块收到异常码 02(非法地址), 立即把该组拆成原始的逐个读请求
     重发: 能单读成功的请求照常取数, 确实非法的请求把 02 回给对应客户端。
   - 只有整批读(含拆读重试)全部落地后, 才派发屏障写; 写的应答回来后才继续
     处理队列中更晚的请求(包括写之后到达的读)。
3. 上游同一时刻只有一个在飞事务(ModbusTcpClient 内置锁 + 调度串行),
   因此本地从站/真实 PLC 看到的实收顺序就是网关派发顺序, 可被 /slave/order 核对。
"""

from __future__ import annotations

import asyncio
import itertools
import struct
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any

from .modbus import (
    EXC_GATEWAY_TARGET_NO_RESPONSE,
    EXC_ILLEGAL_DATA_ADDRESS,
    EXC_ILLEGAL_DATA_VALUE,
    EXC_ILLEGAL_FUNCTION,
    FC_READ_HOLDING,
    FC_WRITE_SINGLE,
    MAX_READ_REGS,
    ModbusError,
    ModbusTcpClient,
    ProtocolError,
    build_exception_pdu,
    build_frame,
    build_read_response_pdu,
    build_write_response_pdu,
    read_frame,
)

# 下游 FC03 请求数量合法范围
MIN_QTY = 1


@dataclass
class ClientRequest:
    """一个下游客户端请求(已通过基本合法性检查)。"""

    seq: int
    conn_id: int
    writer: asyncio.StreamWriter
    write_lock: asyncio.Lock
    tid: int  # 客户端原始事务号, 响应必须原样带回
    unit: int
    fc: int
    addr: int
    qty: int = 0          # FC03
    value: int = 0        # FC06
    arrived_wall: float = field(default_factory=time.time)

    @property
    def kind(self) -> str:
        return "read" if self.fc == FC_READ_HOLDING else "write"


class EventLog:
    """网关派发事件环形日志, 供 FastAPI /gateway/events 与自测核对。"""

    def __init__(self, capacity: int = 1000):
        self._events: deque[dict[str, Any]] = deque(maxlen=capacity)
        self._id = itertools.count(1)

    def add(self, kind: str, **fields: Any) -> dict[str, Any]:
        ev = {
            "id": next(self._id),
            "wall": round(time.time(), 6),
            "kind": kind,
            **fields,
        }
        self._events.append(ev)
        return ev

    def all(self) -> list[dict[str, Any]]:
        return list(self._events)

    def since(self, after_id: int) -> list[dict[str, Any]]:
        return [e for e in self._events if e["id"] > after_id]

    def last_id(self) -> int:
        return self._events[-1]["id"] if self._events else 0


@dataclass
class ReadComponent:
    """同一 Unit 下地址重叠/相邻合并出的连续区间 [lo, hi)(寄存器地址, 右开)。"""

    unit: int
    lo: int
    hi: int
    chunks: list[tuple[int, int]]          # 实际向上游发送的 (start, qty), qty<=125
    members: list[ClientRequest]           # 属于该合并段的原始读请求(按接单顺序)


def plan_read_components(
    batch: list[ClientRequest], max_regs: int = MAX_READ_REGS
) -> list[ReadComponent]:
    """把一批读请求规划为若干合读组件。

    规则: 同 Unit; 地址区间重叠或相邻(prev_end == next_start, 整数寄存器
    无空洞)才合并; 合并后的连续区间按 max_regs 切块发上游。
    组件按区间起点排序; 成员保持网关接单(seq)顺序。
    """
    components: list[ReadComponent] = []
    by_unit: dict[int, list[ClientRequest]] = {}
    for req in batch:
        by_unit.setdefault(req.unit, []).append(req)

    for unit, reqs in by_unit.items():
        intervals = sorted(
            ((r.addr, r.addr + r.qty, r) for r in reqs),
            key=lambda x: (x[0], x[1]),
        )
        # 找出重叠/相邻的连通段
        groups: list[list[tuple[int, int, ClientRequest]]] = []
        cur: list[tuple[int, int, ClientRequest]] = []
        cur_lo = cur_hi = 0
        for lo, hi, req in intervals:
            if not cur:
                cur = [(lo, hi, req)]
                cur_lo, cur_hi = lo, hi
            elif lo <= cur_hi:  # 重叠(lo < cur_hi)或相邻(lo == cur_hi)
                cur.append((lo, hi, req))
                if hi > cur_hi:
                    cur_hi = hi
            else:
                groups.append(cur)
                cur = [(lo, hi, req)]
                cur_lo, cur_hi = lo, hi
        if cur:
            groups.append(cur)

        seq_order = {id(r): i for i, r in enumerate(reqs)}
        for group in groups:
            lo = min(item[0] for item in group)
            hi = max(item[1] for item in group)
            chunks: list[tuple[int, int]] = []
            s = lo
            while s < hi:
                q = min(max_regs, hi - s)
                chunks.append((s, q))
                s += q
            members = [item[2] for item in sorted(group, key=lambda it: seq_order[id(it[2])])]
            components.append(
                ReadComponent(unit=unit, lo=lo, hi=hi, chunks=chunks, members=members)
            )

    components.sort(key=lambda c: (c.unit, c.lo))
    return components


async def send_response(
    writer: asyncio.StreamWriter,
    write_lock: asyncio.Lock,
    tid: int,
    unit: int,
    pdu: bytes,
) -> bool:
    """在客户端连接上回送一帧(用客户端原始 TID)。返回是否写入成功。"""
    frame = build_frame(tid, unit, pdu)
    try:
        async with write_lock:
            writer.write(frame)
            await writer.drain()
        return True
    except (OSError, ConnectionError, RuntimeError):
        return False


class CoalescingScheduler:
    """单派发协程 + 合读短窗 + 写屏障 + 拆读恢复。"""

    def __init__(
        self,
        upstream: ModbusTcpClient,
        events: EventLog,
        *,
        window_ms: float = 20.0,
        max_regs: int = MAX_READ_REGS,
    ):
        self.upstream = upstream
        self.events = events
        self.window = max(0.0, window_ms / 1000.0)
        self.max_regs = max_regs
        self.queue: asyncio.Queue[ClientRequest] = asyncio.Queue()
        self._task: asyncio.Task[None] | None = None
        self._stopping = False

    def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name="gw-scheduler")

    async def stop(self) -> None:
        self._stopping = True
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except (asyncio.CancelledError, Exception):
                pass
            self._task = None

    def accept(self, req: ClientRequest) -> None:
        self.queue.put_nowait(req)

    # ---- 主派发循环 -------------------------------------------------------

    async def _run(self) -> None:
        while not self._stopping:
            try:
                first = await self.queue.get()
            except asyncio.CancelledError:
                raise
            except Exception:
                continue
            try:
                if first.fc == FC_WRITE_SINGLE:
                    await self._handle_write(first)
                    continue

                # 读: 打开合读短窗, 收集窗内后续请求
                batch: list[ClientRequest] = [first]
                barrier_write: ClientRequest | None = None
                if self.window > 0:
                    deadline = asyncio.get_running_loop().time() + self.window
                    while True:
                        remaining = deadline - asyncio.get_running_loop().time()
                        if remaining <= 0:
                            break
                        try:
                            nxt = await asyncio.wait_for(
                                self.queue.get(), timeout=remaining
                            )
                        except asyncio.TimeoutError:
                            break
                        if nxt.fc == FC_WRITE_SINGLE:
                            # 写在短窗内到达 => 屏障: 先完成本批读, 再派发该写
                            barrier_write = nxt
                            break
                        batch.append(nxt)

                await self._handle_read_batch(batch)
                if barrier_write is not None:
                    await self._handle_write(barrier_write)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # 派发循环不能因单个请求异常而退出
                self.events.add("scheduler_error", error=repr(exc))

    # ---- 写 ---------------------------------------------------------------

    async def _handle_write(self, req: ClientRequest) -> None:
        self.events.add(
            "dispatch_write",
            seq=req.seq,
            conn=req.conn_id,
            tid=req.tid,
            unit=req.unit,
            addr=req.addr,
            value=req.value,
        )
        try:
            await self.upstream.write_single_register(req.addr, req.value, req.unit)
            self.events.add(
                "upstream_write_ok",
                seq=req.seq,
                upstream_tid=self.upstream.last_tid,
                addr=req.addr,
                value=req.value,
            )
            ok = await send_response(
                req.writer, req.write_lock, req.tid, req.unit,
                build_write_response_pdu(req.addr, req.value),
            )
            self.events.add("reply_write", seq=req.seq, delivered=ok)
        except ModbusError as exc:
            self.events.add(
                "upstream_write_exception",
                seq=req.seq,
                code=exc.code,
                upstream_tid=self.upstream.last_tid,
            )
            await send_response(
                req.writer, req.write_lock, req.tid, req.unit,
                build_exception_pdu(FC_WRITE_SINGLE, exc.code),
            )
        except Exception as exc:
            self.events.add(
                "upstream_write_failed", seq=req.seq, error=repr(exc)
            )
            await send_response(
                req.writer, req.write_lock, req.tid, req.unit,
                build_exception_pdu(FC_WRITE_SINGLE, EXC_GATEWAY_TARGET_NO_RESPONSE),
            )

    # ---- 读批次 -----------------------------------------------------------

    async def _handle_read_batch(self, batch: list[ClientRequest]) -> None:
        components = plan_read_components(batch, self.max_regs)
        merged = [c for c in components if len(c.members) > 1]
        self.events.add(
            "read_batch",
            seq_list=[r.seq for r in batch],
            conn_list=[r.conn_id for r in batch],
            batch_size=len(batch),
            merged=bool(merged),
            merged_member_seqs=[m.seq for c in merged for m in c.members],
            components=[
                {
                    "unit": c.unit,
                    "start": c.lo,
                    "end": c.hi,
                    "span": c.hi - c.lo,
                    "chunks": c.chunks,
                    "member_seqs": [m.seq for m in c.members],
                    "member_ranges": [
                        {"seq": m.seq, "addr": m.addr, "qty": m.qty, "tid": m.tid}
                        for m in c.members
                    ],
                }
                for c in components
            ],
        )
        for comp in components:
            await self._handle_component(comp)

    async def _handle_component(self, comp: ReadComponent) -> None:
        # 先尝试整块合读(可能切成多个 <=125 的上游读)
        buffer: dict[int, int] = {}
        try:
            for start, qty in comp.chunks:
                self.events.add(
                    "coalesced_upstream_read",
                    unit=comp.unit,
                    addr=start,
                    qty=qty,
                    chunk_count=len(comp.chunks),
                    member_seqs=[m.seq for m in comp.members],
                )
                regs = await self.upstream.read_holding_registers(start, qty, comp.unit)
                self.events.add(
                    "coalesced_upstream_read_ok",
                    unit=comp.unit,
                    addr=start,
                    qty=qty,
                    upstream_tid=self.upstream.last_tid,
                )
                for i, value in enumerate(regs):
                    buffer[start + i] = value
        except ModbusError as exc:
            if exc.code == EXC_ILLEGAL_DATA_ADDRESS:
                # 合读报非法地址: 在后续写入前拆读, 逐个原始请求重试
                self.events.add(
                    "coalesce_illegal_address_split",
                    unit=comp.unit,
                    component_start=comp.lo,
                    component_end=comp.hi,
                    failed_chunk=next(
                        (ch for ch in comp.chunks if ch[0] not in buffer),
                        comp.chunks[0],
                    ),
                    code=exc.code,
                    member_seqs=[m.seq for m in comp.members],
                )
                await self._split_retry(comp.members)
                return
            self.events.add(
                "coalesced_read_exception",
                unit=comp.unit,
                code=exc.code,
                member_seqs=[m.seq for m in comp.members],
            )
            for req in comp.members:
                await send_response(
                    req.writer, req.write_lock, req.tid, req.unit,
                    build_exception_pdu(FC_READ_HOLDING, exc.code),
                )
            return
        except Exception as exc:
            self.events.add(
                "coalesced_read_failed",
                unit=comp.unit,
                error=repr(exc),
                member_seqs=[m.seq for m in comp.members],
            )
            for req in comp.members:
                await send_response(
                    req.writer, req.write_lock, req.tid, req.unit,
                    build_exception_pdu(
                        FC_READ_HOLDING, EXC_GATEWAY_TARGET_NO_RESPONSE
                    ),
                )
            return

        # 合读全部成功: 按各客户端原始区间切片, 用各自原始 TID 回送
        for req in comp.members:
            try:
                data = [buffer[req.addr + i] for i in range(req.qty)]
            except KeyError:
                self.events.add("slice_error", seq=req.seq)
                await send_response(
                    req.writer, req.write_lock, req.tid, req.unit,
                    build_exception_pdu(FC_READ_HOLDING, EXC_SLAVE_DEVICE_FAILURE),
                )
                continue
            ok = await send_response(
                req.writer, req.write_lock, req.tid, req.unit,
                build_read_response_pdu(data),
            )
            self.events.add(
                "reply_read",
                seq=req.seq,
                tid=req.tid,
                addr=req.addr,
                qty=req.qty,
                delivered=ok,
                source="coalesced",
            )

    async def _split_retry(self, members: list[ClientRequest]) -> None:
        """拆读: 按接单顺序把每个原始读请求单独发往上游并回送各自结果。"""
        for req in members:
            self.events.add(
                "split_upstream_read",
                seq=req.seq,
                tid=req.tid,
                unit=req.unit,
                addr=req.addr,
                qty=req.qty,
            )
            try:
                data = await self.upstream.read_holding_registers(
                    req.addr, req.qty, req.unit
                )
                self.events.add(
                    "split_upstream_read_ok",
                    seq=req.seq,
                    upstream_tid=self.upstream.last_tid,
                    addr=req.addr,
                    qty=req.qty,
                )
                ok = await send_response(
                    req.writer, req.write_lock, req.tid, req.unit,
                    build_read_response_pdu(data),
                )
                self.events.add(
                    "reply_read",
                    seq=req.seq,
                    tid=req.tid,
                    addr=req.addr,
                    qty=req.qty,
                    delivered=ok,
                    source="split",
                )
            except ModbusError as exc:
                self.events.add(
                    "split_upstream_read_exception",
                    seq=req.seq,
                    code=exc.code,
                    upstream_tid=self.upstream.last_tid,
                )
                await send_response(
                    req.writer, req.write_lock, req.tid, req.unit,
                    build_exception_pdu(FC_READ_HOLDING, exc.code),
                )
            except Exception as exc:
                self.events.add(
                    "split_upstream_read_failed", seq=req.seq, error=repr(exc)
                )
                await send_response(
                    req.writer, req.write_lock, req.tid, req.unit,
                    build_exception_pdu(
                        FC_READ_HOLDING, EXC_GATEWAY_TARGET_NO_RESPONSE
                    ),
                )


class GatewayServer:
    """下游 Modbus TCP 服务端 + 调度器 + 上游客户端的组装。"""

    def __init__(
        self,
        listen_host: str,
        listen_port: int,
        upstream_host: str,
        upstream_port: int,
        *,
        window_ms: float = 20.0,
        max_regs: int = MAX_READ_REGS,
    ):
        self.listen_host = listen_host
        self.listen_port = listen_port
        self.upstream = ModbusTcpClient(upstream_host, upstream_port)
        self.events = EventLog()
        self.scheduler = CoalescingScheduler(
            self.upstream, self.events, window_ms=window_ms, max_regs=max_regs
        )
        self._server: asyncio.AbstractServer | None = None
        self._conn_counter = itertools.count(1)

    async def start(self) -> asyncio.AbstractServer:
        self.scheduler.start()
        self._server = await asyncio.start_server(
            self._handle_client, self.listen_host, self.listen_port
        )
        self.events.add(
            "gateway_start",
            listen=f"{self.listen_host}:{self.listen_port}",
            upstream=f"{self.upstream.host}:{self.upstream.port}",
            window_ms=self.scheduler.window * 1000,
            max_regs=self.scheduler.max_regs,
        )
        return self._server

    async def serve_forever(self) -> None:
        await self.start()
        assert self._server is not None
        async with self._server:
            await self._server.serve_forever()

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            try:
                await self._server.wait_closed()
            except Exception:
                pass
        await self.scheduler.stop()
        await self.upstream.close()

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        conn_id = next(self._conn_counter)
        write_lock = asyncio.Lock()
        peer = writer.get_extra_info("peername")
        self.events.add("client_connect", conn=conn_id, peer=str(peer))
        try:
            while True:
                try:
                    tid, unit, pdu = await read_frame(reader)
                except asyncio.IncompleteReadError:
                    break
                except ProtocolError as exc:
                    self.events.add("bad_frame", conn=conn_id, error=str(exc))
                    break
                if not pdu:
                    break
                fc = pdu[0]

                if fc == FC_READ_HOLDING and len(pdu) == 5:
                    addr, qty = struct.unpack(">HH", pdu[1:5])
                    if not (MIN_QTY <= qty <= MAX_READ_REGS):
                        self.events.add(
                            "reject_read_qty",
                            conn=conn_id, tid=tid, addr=addr, qty=qty,
                        )
                        await send_response(
                            writer, write_lock, tid, unit,
                            build_exception_pdu(FC_READ_HOLDING, EXC_ILLEGAL_DATA_VALUE),
                        )
                        continue
                    req = ClientRequest(
                        seq=-1, conn_id=conn_id, writer=writer,
                        write_lock=write_lock, tid=tid, unit=unit,
                        fc=fc, addr=addr, qty=qty,
                    )
                    self._admit(req)

                elif fc == FC_WRITE_SINGLE and len(pdu) == 5:
                    addr, value = struct.unpack(">HH", pdu[1:5])
                    req = ClientRequest(
                        seq=-1, conn_id=conn_id, writer=writer,
                        write_lock=write_lock, tid=tid, unit=unit,
                        fc=fc, addr=addr, value=value,
                    )
                    self._admit(req)

                else:
                    # 需求: 只转发功能码 03 和 06; 其余在网关直接拒绝, 不上游
                    self.events.add(
                        "reject_unsupported_fc",
                        conn=conn_id, tid=tid, fc=fc, pdu_len=len(pdu),
                    )
                    await send_response(
                        writer, write_lock, tid, unit,
                        build_exception_pdu(fc, EXC_ILLEGAL_FUNCTION),
                    )
        except (ConnectionError, OSError, asyncio.CancelledError):
            pass
        except Exception as exc:
            self.events.add("connection_error", conn=conn_id, error=repr(exc))
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except (OSError, ConnectionError):
                pass
            self.events.add("client_disconnect", conn=conn_id)

    def _admit(self, req: ClientRequest) -> None:
        # seq 在事件日志里由网关统一分配; ClientRequest.seq 用调度器侧计数
        req.seq = self.scheduler_next_seq()
        self.events.add(
            "accept",
            seq=req.seq,
            conn=req.conn_id,
            tid=req.tid,
            unit=req.unit,
            fc=req.fc,
            request_kind=req.kind,
            addr=req.addr,
            qty=req.qty,
            value=req.value,
        )
        self.scheduler.accept(req)

    def scheduler_next_seq(self) -> int:
        if not hasattr(self, "_seq_counter"):
            self._seq_counter = itertools.count(0)
        return next(self._seq_counter)
