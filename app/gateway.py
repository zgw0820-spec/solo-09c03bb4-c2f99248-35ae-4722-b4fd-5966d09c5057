"""Modbus TCP 网关: 只转发 FC03/FC06, 短窗合读, 非法地址拆读, 每连接背压保护。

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

每连接背压保护(本模块另一核心约定):
- 每条下游连接维护独立的"接单名额"(inflight cap): 一个请求从 _admit 接单起
  占用一个名额, 直到它的回包在该连接上完整发送(drain 成功)或连接被关闭才释放。
- 名额满时的策略(可配):
  * wait: 读循环等待名额空出(可配等待超时), 等待期间不读新帧 => 天然 TCP 背压;
  * close: 直接关闭这条连接, 新请求不接单(未接单的写绝不会送到 PLC)。
- 回包发送在每连接独立的 sender 协程里完成, 与调度协程解耦: 一条连接回包
  卡住(客户端不收)只会占满它自己的名额, 不会阻塞调度器和其他连接的读写。
- 回包发送超过 reply_timeout 视为卡死: 只关闭本连接(其他连接不受影响);
  已接单的请求仍按原有合读/拆读/写屏障规则继续派发到上游, 只是回包投递失败。
- 各连接的回包始终携带客户端的原始事务号(TID)。
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import os
import socket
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
    EXC_SLAVE_DEVICE_FAILURE,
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

# 名额满时的两种策略
ADMIT_POLICY_WAIT = "wait"
ADMIT_POLICY_CLOSE = "close"
ADMIT_POLICIES = (ADMIT_POLICY_WAIT, ADMIT_POLICY_CLOSE)


@dataclass
class ClientRequest:
    """一个下游客户端请求(已通过基本合法性检查并已接单)。"""

    seq: int
    conn_id: int
    conn: "DownstreamConn"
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

    def __init__(self, capacity: int = 10000):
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
    """在客户端连接上直接回送一帧(用客户端原始 TID)。返回是否写入成功。

    仅用于"未接单"的网关本地拒绝(非法 FC/非法 qty), 这类响应不占接单名额;
    已接单请求的回包一律走 DownstreamConn.schedule_reply(带超时与名额释放)。
    """
    frame = build_frame(tid, unit, pdu)
    try:
        async with write_lock:
            writer.write(frame)
            await writer.drain()
        return True
    except (OSError, ConnectionError, RuntimeError):
        return False


@dataclass
class _ReplyJob:
    """一条待发送的下游回包(sender 协程消费)。"""

    frame: bytes
    req: ClientRequest
    reply_kind: str           # read / write / exception
    source: str               # coalesced / split / write / ...
    detail: dict[str, Any]


class DownstreamConn:
    """一条下游 Modbus 连接的背压状态: 接单名额 + 独立回包 sender 协程。

    名额语义: admit() 成功即占名额; 回包由 sender 完整发出(drain 成功)后释放;
    连接关闭时所有未释放名额一次性释放, 并丢弃队列中尚未发出的回包。
    """

    def __init__(
        self,
        conn_id: int,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        events: EventLog,
        *,
        max_inflight: int,
        admit_policy: str,
        acquire_timeout: float,
        reply_timeout: float,
    ):
        self.conn_id = conn_id
        self.reader = reader
        self.writer = writer
        self.write_lock = asyncio.Lock()
        self.events = events
        self.max_inflight = max(1, int(max_inflight))
        self.admit_policy = admit_policy
        self.acquire_timeout = acquire_timeout  # <=0 表示无限等待
        self.reply_timeout = reply_timeout
        self.inflight = 0
        self._slots = asyncio.Semaphore(self.max_inflight)
        self._reply_q: asyncio.Queue[_ReplyJob] = asyncio.Queue()
        self._sender_task: asyncio.Task[None] | None = None
        self._handler_task: asyncio.Task[None] | None = None
        self._closed = False
        self._close_lock = asyncio.Lock()

    # ---- 生命周期 ---------------------------------------------------------

    def start(self) -> None:
        self._sender_task = asyncio.create_task(
            self._sender_loop(), name=f"gw-conn{self.conn_id}-sender"
        )

    def attach_handler(self, task: asyncio.Task[None]) -> None:
        self._handler_task = task

    @property
    def closed(self) -> bool:
        return self._closed

    async def shutdown(self, reason: str) -> None:
        """关闭连接: 停读循环、丢弃未发回包、释放全部名额。幂等。"""
        async with self._close_lock:
            if self._closed:
                return
            self._closed = True
        self.events.add(
            "connection_closed",
            conn=self.conn_id,
            reason=reason,
            inflight_discarded=self.inflight,
        )
        # 读循环可能正在等待名额: 取消它, 避免泄漏
        if self._handler_task is not None:
            self._handler_task.cancel()
        try:
            self.writer.close()
            with contextlib.suppress(OSError, ConnectionError):
                await self.writer.wait_closed()
        except (OSError, ConnectionError):
            pass
        # 排空回包队列: 这些回包永远发不出去, 释放对应名额并记录投递失败
        dropped = 0
        while True:
            try:
                job = self._reply_q.get_nowait()
            except asyncio.QueueEmpty:
                break
            dropped += 1
            self._release_slot()
            self._emit_delivery(job, delivered=False, outcome="dropped_on_close",
                                elapsed_ms=None)
        if self._sender_task is not None:
            # sender 若正卡在 drain(超时等待中), 让它自行收尾退出。
            # 注意: 若 shutdown 由 sender 自身调用(回包超时路径), 不能 await 自己,
            # 否则任务自等待永久挂起; 仅在外部调用时才 join。
            current = asyncio.current_task()
            if current is not self._sender_task:
                self._sender_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await self._sender_task
                self._sender_task = None
            else:
                # 自调用: 标记取消, 让 sender 协程从当前 await 醒来后自然退出
                self._sender_task.cancel()
                self._sender_task = None
        if dropped:
            self.events.add(
                "replies_dropped", conn=self.conn_id, count=dropped, reason=reason
            )

    # ---- 接单名额 ---------------------------------------------------------

    async def admit(
        self, req: ClientRequest, *, fc: int, addr: int, qty: int, value: int
    ) -> bool:
        """尝试为请求占用一个本连接名额。

        返回 True 表示已接单(调用方随后入调度队列); False 表示额满且按策略
        关闭了连接(请求未接单, 绝不能送到 PLC)。
        """
        if self._closed:
            return False
        if self._slots.locked() and self.inflight >= self.max_inflight and \
                self.admit_policy == ADMIT_POLICY_CLOSE:
            self.events.add(
                "admit_cap_full_close",
                conn=self.conn_id,
                tid=req.tid,
                fc=fc,
                addr=addr,
                qty=qty,
                value=value,
                inflight=self.inflight,
                max_inflight=self.max_inflight,
            )
            if fc == FC_WRITE_SINGLE:
                # 关键证据: 未接单的写不能送到 PLC
                self.events.add(
                    "unadmitted_write_not_forwarded",
                    conn=self.conn_id, tid=req.tid, addr=addr, value=value,
                    reason="inflight_cap_full",
                )
            await self.shutdown("inflight_cap_full_policy_close")
            return False

        # wait 策略, 或仍有空闲名额: 获取名额(可能等待)
        if self.admit_policy == ADMIT_POLICY_WAIT and self.acquire_timeout > 0:
            try:
                await asyncio.wait_for(self._slots.acquire(), timeout=self.acquire_timeout)
            except asyncio.TimeoutError:
                self.events.add(
                    "admit_wait_timeout_close",
                    conn=self.conn_id,
                    tid=req.tid,
                    fc=fc,
                    addr=addr,
                    qty=qty,
                    value=value,
                    inflight=self.inflight,
                    wait_timeout_s=self.acquire_timeout,
                )
                if fc == FC_WRITE_SINGLE:
                    self.events.add(
                        "unadmitted_write_not_forwarded",
                        conn=self.conn_id, tid=req.tid, addr=addr, value=value,
                        reason="admit_wait_timeout",
                    )
                await self.shutdown("admit_wait_timeout")
                return False
        else:
            await self._slots.acquire()
        if self._closed:  # 等待期间连接被 sender 超时关闭
            self._slots.release()
            return False
        self.inflight += 1
        return True

    def _release_slot(self) -> None:
        if self.inflight > 0:
            self.inflight -= 1
            self._slots.release()

    # ---- 回包发送 ---------------------------------------------------------

    def schedule_reply(
        self,
        req: ClientRequest,
        pdu: bytes,
        reply_kind: str,
        source: str,
        **detail: Any,
    ) -> None:
        """调度器把已接单请求的回包入本连接 sender 队列(不阻塞调度协程)。"""
        if self._closed:
            # 连接已关: 回包无人接收, 直接释放名额(请求仍已完成上游派发)
            self._release_slot()
            self._emit_delivery(
                _ReplyJob(build_frame(req.tid, req.unit, pdu), req, reply_kind,
                          source, detail),
                delivered=False, outcome="conn_closed_before_enqueue", elapsed_ms=None,
            )
            return
        self._reply_q.put_nowait(
            _ReplyJob(build_frame(req.tid, req.unit, pdu), req, reply_kind,
                      source, detail)
        )

    async def _sender_loop(self) -> None:
        while True:
            job = await self._reply_q.get()
            if self._closed:
                self._release_slot()
                self._emit_delivery(job, delivered=False, outcome="conn_closed",
                                    elapsed_ms=None)
                continue
            t0 = time.perf_counter()
            delivered = False
            outcome = "sent"
            try:
                async with self.write_lock:
                    self.writer.write(job.frame)
                    await asyncio.wait_for(
                        self.writer.drain(), timeout=self.reply_timeout
                    )
                delivered = True
            except asyncio.TimeoutError:
                outcome = "reply_send_timeout"
                elapsed = round((time.perf_counter() - t0) * 1000, 2)
                self.events.add(
                    "reply_send_timeout",
                    conn=self.conn_id,
                    seq=job.req.seq,
                    tid=job.req.tid,
                    fc=job.req.fc,
                    addr=job.req.addr,
                    qty=job.req.qty,
                    reply_timeout_s=self.reply_timeout,
                    elapsed_ms=elapsed,
                )
                self._emit_delivery(job, delivered=False, outcome=outcome,
                                    elapsed_ms=elapsed)
                self._release_slot()
                # 回包超时只断开本连接; 已接单请求的上游派发不受影响
                await self.shutdown("reply_send_timeout")
                continue
            except (OSError, ConnectionError, RuntimeError) as exc:
                outcome = "send_error"
                self.events.add(
                    "reply_send_error",
                    conn=self.conn_id,
                    seq=job.req.seq,
                    tid=job.req.tid,
                    error=repr(exc),
                )
                self._emit_delivery(job, delivered=False, outcome=outcome,
                                    elapsed_ms=round((time.perf_counter() - t0) * 1000, 2))
                self._release_slot()
                await self.shutdown("reply_send_error")
                continue
            elapsed = round((time.perf_counter() - t0) * 1000, 2)
            self._emit_delivery(job, delivered=True, outcome=outcome, elapsed_ms=elapsed)
            self._release_slot()

    def _emit_delivery(
        self, job: _ReplyJob, *, delivered: bool, outcome: str,
        elapsed_ms: float | None,
    ) -> None:
        req = job.req
        fields: dict[str, Any] = dict(
            seq=req.seq,
            conn=self.conn_id,
            tid=req.tid,
            fc=req.fc,
            addr=req.addr,
            qty=req.qty,
            value=req.value,
            delivered=delivered,
            outcome=outcome,
            source=job.source,
            elapsed_ms=elapsed_ms,
        )
        fields.update(job.detail)
        self.events.add(f"reply_{job.reply_kind}", **fields)


class CoalescingScheduler:
    """单派发协程 + 合读短窗 + 写屏障 + 拆读恢复。

    调度协程只做上游事务与回包"入队"; 实际下游写由每连接 sender 协程完成,
    因此某个连接回包卡住不会阻塞调度器, 其他连接的读写照常推进。
    """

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

    # ---- 回包入队(不直接写 socket) ----------------------------------------

    def _reply(
        self,
        req: ClientRequest,
        pdu: bytes,
        reply_kind: str,
        source: str,
        **detail: Any,
    ) -> None:
        req.conn.schedule_reply(req, pdu, reply_kind, source, **detail)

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
            self._reply(
                req,
                build_write_response_pdu(req.addr, req.value),
                "write",
                "write_ok",
            )
        except ModbusError as exc:
            self.events.add(
                "upstream_write_exception",
                seq=req.seq,
                code=exc.code,
                upstream_tid=self.upstream.last_tid,
            )
            self._reply(
                req,
                build_exception_pdu(FC_WRITE_SINGLE, exc.code),
                "write",
                "write_exception",
                exception_code=exc.code,
            )
        except Exception as exc:
            self.events.add(
                "upstream_write_failed", seq=req.seq, error=repr(exc)
            )
            self._reply(
                req,
                build_exception_pdu(FC_WRITE_SINGLE, EXC_GATEWAY_TARGET_NO_RESPONSE),
                "write",
                "write_failed",
                exception_code=EXC_GATEWAY_TARGET_NO_RESPONSE,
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
                self._reply(
                    req,
                    build_exception_pdu(FC_READ_HOLDING, exc.code),
                    "read",
                    "coalesced_exception",
                    exception_code=exc.code,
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
                self._reply(
                    req,
                    build_exception_pdu(
                        FC_READ_HOLDING, EXC_GATEWAY_TARGET_NO_RESPONSE
                    ),
                    "read",
                    "coalesced_failed",
                    exception_code=EXC_GATEWAY_TARGET_NO_RESPONSE,
                )
            return

        # 合读全部成功: 按各客户端原始区间切片, 用各自原始 TID 回送
        for req in comp.members:
            try:
                data = [buffer[req.addr + i] for i in range(req.qty)]
            except KeyError:
                self.events.add("slice_error", seq=req.seq)
                self._reply(
                    req,
                    build_exception_pdu(FC_READ_HOLDING, EXC_SLAVE_DEVICE_FAILURE),
                    "read",
                    "slice_error",
                    exception_code=EXC_SLAVE_DEVICE_FAILURE,
                )
                continue
            self._reply(
                req,
                build_read_response_pdu(data),
                "read",
                "coalesced",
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
                self._reply(
                    req,
                    build_read_response_pdu(data),
                    "read",
                    "split",
                )
            except ModbusError as exc:
                self.events.add(
                    "split_upstream_read_exception",
                    seq=req.seq,
                    code=exc.code,
                    upstream_tid=self.upstream.last_tid,
                )
                self._reply(
                    req,
                    build_exception_pdu(FC_READ_HOLDING, exc.code),
                    "read",
                    "split_exception",
                    exception_code=exc.code,
                )
            except Exception as exc:
                self.events.add(
                    "split_upstream_read_failed", seq=req.seq, error=repr(exc)
                )
                self._reply(
                    req,
                    build_exception_pdu(
                        FC_READ_HOLDING, EXC_GATEWAY_TARGET_NO_RESPONSE
                    ),
                    "read",
                    "split_failed",
                    exception_code=EXC_GATEWAY_TARGET_NO_RESPONSE,
                )


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    return float(raw)


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    return int(raw)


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
        max_inflight: int | None = None,
        admit_policy: str | None = None,
        acquire_timeout: float | None = None,
        reply_timeout: float | None = None,
        downstream_sndbuf: int | None = None,
        downstream_write_high_watermark: int | None = None,
    ):
        self.listen_host = listen_host
        self.listen_port = listen_port
        # 每连接接单上限; 默认 512(容纳回包背压演示的 400 个在途请求, 便于先
        # 观察回包发送超时; 生产可调小到 16/32, 额满改由 wait/close 策略处理)
        self.max_inflight = max(
            1, _env_int("GATEWAY_MAX_INFLIGHT", 512)
            if max_inflight is None else int(max_inflight)
        )
        # 额满策略: wait(等名额空出) / close(断开本连接)
        self.admit_policy = (
            os.getenv("GATEWAY_ADMIT_POLICY", ADMIT_POLICY_WAIT).strip().lower()
            if admit_policy is None else admit_policy
        )
        if self.admit_policy not in ADMIT_POLICIES:
            raise ValueError(
                f"admit_policy must be one of {ADMIT_POLICIES}, got {self.admit_policy!r}"
            )
        # wait 策略下的名额获取超时(秒); <=0 表示无限等待
        self.acquire_timeout = max(
            0.0,
            _env_float("GATEWAY_ADMIT_ACQUIRE_TIMEOUT_S", 30.0)
            if acquire_timeout is None else float(acquire_timeout),
        )
        # 回包发送超时(秒): drain 超过该时间只断开本连接
        self.reply_timeout = max(
            0.05,
            _env_float("GATEWAY_REPLY_TIMEOUT_S", 10.0)
            if reply_timeout is None else float(reply_timeout),
        )
        # 仅用于试验/自测的传输层调参(0 表示不调整, 保持系统默认)
        self.downstream_sndbuf = (
            _env_int("GATEWAY_DOWNSTREAM_SNDBUF", 0)
            if downstream_sndbuf is None else int(downstream_sndbuf)
        )
        self.downstream_write_high_watermark = (
            _env_int("GATEWAY_DOWNSTREAM_WRITE_HIGH_WATERMARK", 0)
            if downstream_write_high_watermark is None
            else int(downstream_write_high_watermark)
        )

        self.upstream = ModbusTcpClient(upstream_host, upstream_port)
        self.events = EventLog()
        self.scheduler = CoalescingScheduler(
            self.upstream, self.events, window_ms=window_ms, max_regs=max_regs
        )
        self._server: asyncio.AbstractServer | None = None
        self._conn_counter = itertools.count(1)
        self._seq_counter = itertools.count(0)
        self._conns: dict[int, DownstreamConn] = {}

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
            max_inflight_per_conn=self.max_inflight,
            admit_policy=self.admit_policy,
            admit_acquire_timeout_s=self.acquire_timeout,
            reply_timeout_s=self.reply_timeout,
            downstream_sndbuf=self.downstream_sndbuf,
            downstream_write_high_watermark=self.downstream_write_high_watermark,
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
        for conn in list(self._conns.values()):
            with contextlib.suppress(Exception):
                await conn.shutdown("gateway_stop")
        self._conns.clear()
        await self.scheduler.stop()
        await self.upstream.close()

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        conn_id = next(self._conn_counter)
        peer = writer.get_extra_info("peername")
        self._tune_transport(writer)
        conn = DownstreamConn(
            conn_id,
            reader,
            writer,
            self.events,
            max_inflight=self.max_inflight,
            admit_policy=self.admit_policy,
            acquire_timeout=self.acquire_timeout,
            reply_timeout=self.reply_timeout,
        )
        self._conns[conn_id] = conn
        self.events.add(
            "client_connect",
            conn=conn_id,
            peer=str(peer),
            max_inflight=self.max_inflight,
            admit_policy=self.admit_policy,
        )
        handler_task = asyncio.current_task()
        assert handler_task is not None
        conn.attach_handler(handler_task)
        conn.start()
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
                            writer, conn.write_lock, tid, unit,
                            build_exception_pdu(FC_READ_HOLDING, EXC_ILLEGAL_DATA_VALUE),
                        )
                        continue
                    req = ClientRequest(
                        seq=-1, conn_id=conn_id, conn=conn, writer=writer,
                        write_lock=conn.write_lock, tid=tid, unit=unit,
                        fc=fc, addr=addr, qty=qty,
                    )
                    if not await conn.admit(
                        req, fc=fc, addr=addr, qty=qty, value=0
                    ):
                        # 额满且策略要求断开: 未接单, 不上游
                        break
                    self._admit(req)

                elif fc == FC_WRITE_SINGLE and len(pdu) == 5:
                    addr, value = struct.unpack(">HH", pdu[1:5])
                    req = ClientRequest(
                        seq=-1, conn_id=conn_id, conn=conn, writer=writer,
                        write_lock=conn.write_lock, tid=tid, unit=unit,
                        fc=fc, addr=addr, value=value,
                    )
                    if not await conn.admit(
                        req, fc=fc, addr=addr, qty=0, value=value
                    ):
                        # 关键: 未接单的写不能送到 PLC
                        self.events.add(
                            "unadmitted_write_not_forwarded",
                            conn=conn_id, tid=tid, addr=addr, value=value,
                        )
                        break
                    self._admit(req)

                else:
                    # 需求: 只转发功能码 03 和 06; 其余在网关直接拒绝, 不上游
                    self.events.add(
                        "reject_unsupported_fc",
                        conn=conn_id, tid=tid, fc=fc, pdu_len=len(pdu),
                    )
                    await send_response(
                        writer, conn.write_lock, tid, unit,
                        build_exception_pdu(fc, EXC_ILLEGAL_FUNCTION),
                    )
        except asyncio.CancelledError:
            # 连接被背压保护关闭时读循环会被取消
            pass
        except (ConnectionError, OSError):
            pass
        except Exception as exc:
            self.events.add("connection_error", conn=conn_id, error=repr(exc))
        finally:
            if not conn.closed:
                await conn.shutdown("client_gone" if writer.is_closing()
                                    else "handler_exit")
            self._conns.pop(conn_id, None)
            self.events.add("client_disconnect", conn=conn_id,
                            inflight_left=conn.inflight)

    def _tune_transport(self, writer: asyncio.StreamWriter) -> None:
        """试验/自测用: 收紧下游 TCP 发送缓冲与 asyncio 写水位, 便于确定性复现背压。

        生产默认两个值都为 0(不调整), 行为与系统默认完全一致。
        """
        transport = writer.transport
        sock = writer.get_extra_info("socket")
        if self.downstream_sndbuf and sock is not None:
            with contextlib.suppress(OSError):
                sock.setsockopt(
                    socket.SOL_SOCKET,
                    socket.SO_SNDBUF,
                    self.downstream_sndbuf,
                )
        if self.downstream_write_high_watermark:
            with contextlib.suppress(Exception):
                transport.set_write_buffer_limits(
                    high=self.downstream_write_high_watermark
                )

    def _admit(self, req: ClientRequest) -> None:
        # seq 由网关统一分配(全局单调), 事件顺序即接单顺序
        req.seq = next(self._seq_counter)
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
            inflight_on_conn=req.conn.inflight,
        )
        self.scheduler.accept(req)
