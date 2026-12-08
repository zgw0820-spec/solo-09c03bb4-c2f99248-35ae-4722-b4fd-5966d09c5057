"""极简 Modbus TCP 协议层(仅标准库)。

只实现网关需要的功能码:
- 0x03 Read Holding Registers
- 0x06 Write Single Register

帧格式(Modbus TCP, 大端):
    MBAP: Transaction ID u16 | Protocol ID u16(=0) | Length u16 | Unit ID u8
    PDU : Function Code u8 [+ 数据]
Length = Unit ID(1) + PDU 长度。
"""

from __future__ import annotations

import asyncio
import itertools
import struct
from dataclasses import dataclass

PROTOCOL_ID = 0
FC_READ_HOLDING = 0x03
FC_WRITE_SINGLE = 0x06

# Modbus 规范: 单次 FC03 最多读 125 个保持寄存器
MAX_READ_REGS = 125

# 常用异常码
EXC_ILLEGAL_FUNCTION = 0x01
EXC_ILLEGAL_DATA_ADDRESS = 0x02
EXC_ILLEGAL_DATA_VALUE = 0x03
EXC_SLAVE_DEVICE_FAILURE = 0x04
EXC_GATEWAY_PATH_UNAVAILABLE = 0x0A
EXC_GATEWAY_TARGET_NO_RESPONSE = 0x0B


class ModbusError(Exception):
    """从站/上游返回了 Modbus 异常响应。"""

    def __init__(self, code: int, fc: int | None = None):
        self.code = code
        self.fc = fc
        super().__init__(f"Modbus exception code 0x{code:02X} (fc={fc})")


class ProtocolError(Exception):
    """帧格式非法(协议号错、长度错、截断等)。"""


class UpstreamUnavailable(Exception):
    """上游 PLC 连接失败/超时, 重连后仍不可用。"""


def build_frame(tid: int, unit: int, pdu: bytes) -> bytes:
    """组装完整 MBAP+PDU 帧。"""
    length = 1 + len(pdu)  # Unit ID + PDU
    return struct.pack(">HHHB", tid & 0xFFFF, PROTOCOL_ID, length, unit & 0xFF) + pdu


def build_read_request_pdu(addr: int, qty: int) -> bytes:
    if not (1 <= qty <= MAX_READ_REGS):
        raise ValueError(f"read quantity must be 1..{MAX_READ_REGS}, got {qty}")
    return struct.pack(">BHH", FC_READ_HOLDING, addr & 0xFFFF, qty)


def build_write_request_pdu(addr: int, value: int) -> bytes:
    return struct.pack(">BHH", FC_WRITE_SINGLE, addr & 0xFFFF, value & 0xFFFF)


def build_exception_pdu(fc: int, code: int) -> bytes:
    return bytes([(fc | 0x80) & 0xFF, code & 0xFF])


def build_read_response_pdu(registers: list[int] | bytes) -> bytes:
    if isinstance(registers, (list, tuple)):
        payload = b"".join(struct.pack(">H", int(v) & 0xFFFF) for v in registers)
    else:
        payload = bytes(registers)
    if len(payload) % 2 != 0:
        raise ValueError("register payload must be even length")
    return bytes([FC_READ_HOLDING, len(payload)]) + payload


def build_write_response_pdu(addr: int, value: int) -> bytes:
    return struct.pack(">BHH", FC_WRITE_SINGLE, addr & 0xFFFF, value & 0xFFFF)


async def read_frame(reader: asyncio.StreamReader) -> tuple[int, int, bytes]:
    """读取一个完整 Modbus TCP 帧。

    返回 (transaction_id, unit_id, pdu)。
    连接对端正常关闭时抛 asyncio.IncompleteReadError; 帧非法抛 ProtocolError。

    线格式: 前 6 字节为 TID(2)+PID(2)+Length(2); Length = Unit ID(1) + PDU 长度,
    其后紧跟 length 字节(首字节 Unit ID, 其余为 PDU)。
    """
    prefix = await reader.readexactly(6)
    tid, pid, length = struct.unpack(">HHH", prefix)
    if pid != PROTOCOL_ID:
        raise ProtocolError(f"unsupported Modbus protocol id {pid}")
    # length 至少包含 Unit ID + 功能码; Modbus TCP PDU 上限 253 字节 => length <= 254
    if length < 2 or length > 254:
        raise ProtocolError(f"illegal MBAP length {length}")
    body = await reader.readexactly(length)
    return tid, body[0], body[1:]


def parse_read_response(pdu: bytes) -> list[int]:
    """解析 FC03 成功响应 PDU 为寄存器值列表; 异常响应抛 ModbusError。"""
    if not pdu:
        raise ProtocolError("empty PDU")
    fc = pdu[0]
    if fc & 0x80:
        code = pdu[1] if len(pdu) > 1 else 0
        raise ModbusError(code, fc & 0x7F)
    if fc != FC_READ_HOLDING:
        raise ProtocolError(f"expected FC03 response, got FC0x{fc:02X}")
    if len(pdu) < 2:
        raise ProtocolError("short FC03 response")
    byte_count = pdu[1]
    if byte_count != len(pdu) - 2 or byte_count % 2 != 0:
        raise ProtocolError(
            f"bad FC03 byte count {byte_count} for PDU length {len(pdu)}"
        )
    return list(struct.unpack(f">{byte_count // 2}H", pdu[2:2 + byte_count]))


def parse_write_response(pdu: bytes, addr: int, value: int) -> None:
    if not pdu:
        raise ProtocolError("empty PDU")
    fc = pdu[0]
    if fc & 0x80:
        code = pdu[1] if len(pdu) > 1 else 0
        raise ModbusError(code, fc & 0x7F)
    if fc != FC_WRITE_SINGLE or len(pdu) != 5:
        raise ProtocolError(f"bad FC06 response PDU: {pdu!r}")
    ra, rv = struct.unpack(">HH", pdu[1:5])
    if (ra, rv) != ((addr & 0xFFFF), (value & 0xFFFF)):
        raise ProtocolError(
            f"FC06 echo mismatch: expected ({addr},{value}), got ({ra},{rv})"
        )


@dataclass
class TransactionResult:
    tid: int
    unit: int
    pdu: bytes


class ModbusTcpClient:
    """串行化的异步 Modbus TCP 客户端。

    网关调度器保证同一时刻只有一个上游事务在飞, 因此这里用一把锁串行化,
    既保证从站看到的实收顺序与网关派发顺序一致, 也简化了事务号匹配。
    传输层错误会重连并重试一次; Modbus 异常响应(如非法地址)直接上抛。
    """

    def __init__(
        self,
        host: str,
        port: int,
        *,
        connect_timeout: float = 5.0,
        response_timeout: float = 5.0,
        retry_on_transport_error: bool = True,
    ):
        self.host = host
        self.port = port
        self.connect_timeout = connect_timeout
        self.response_timeout = response_timeout
        self.retry_on_transport_error = retry_on_transport_error
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._lock = asyncio.Lock()
        self._tid_counter = itertools.count(1)
        self.last_tid: int = 0
        self.last_unit: int = 1

    async def connect(self) -> None:
        if self._writer is not None and not self._writer.is_closing():
            return
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(self.host, self.port),
            timeout=self.connect_timeout,
        )
        self._reader, self._writer = reader, writer

    async def close(self) -> None:
        if self._writer is not None:
            try:
                self._writer.close()
                await self._writer.wait_closed()
            except (OSError, ConnectionError):
                pass
        self._reader = None
        self._writer = None

    async def _drop_connection(self) -> None:
        await self.close()

    async def _transaction(self, unit: int, pdu: bytes, expect_fc: int) -> bytes:
        """发送一个事务并返回响应 PDU。调用方需持有 self._lock。"""
        assert self._reader is not None and self._writer is not None
        tid = next(self._tid_counter) & 0xFFFF
        self.last_tid = tid
        self.last_unit = unit
        frame = build_frame(tid, unit, pdu)
        self._writer.write(frame)
        await self._writer.drain()
        tid_r, _unit_r, resp_pdu = await asyncio.wait_for(
            read_frame(self._reader), timeout=self.response_timeout
        )
        if tid_r != tid:
            # 串行锁下不应出现; 出现说明帧错位, 丢弃连接以便重连
            await self._drop_connection()
            raise ProtocolError(f"transaction id mismatch: sent {tid}, got {tid_r}")
        if resp_pdu and (resp_pdu[0] & 0x80):
            code = resp_pdu[1] if len(resp_pdu) > 1 else 0
            raise ModbusError(code, resp_pdu[0] & 0x7F)
        if not resp_pdu or resp_pdu[0] != expect_fc:
            raise ProtocolError(
                f"unexpected response FC 0x{(resp_pdu[0] if resp_pdu else 0):02X}"
            )
        return resp_pdu

    async def _call(self, unit: int, pdu: bytes, expect_fc: int) -> bytes:
        async with self._lock:
            attempts = 2 if self.retry_on_transport_error else 1
            last_exc: Exception | None = None
            for attempt in range(1, attempts + 1):
                try:
                    await self.connect()
                    return await self._transaction(unit, pdu, expect_fc)
                except ModbusError:
                    # 从站明确应答(含非法地址), 不是传输故障, 不重试
                    raise
                except (
                    asyncio.IncompleteReadError,
                    asyncio.TimeoutError,
                    OSError,
                    ConnectionError,
                    ProtocolError,
                ) as exc:
                    last_exc = exc
                    await self._drop_connection()
                    if attempt >= attempts:
                        break
                    await asyncio.sleep(0.05)
            raise UpstreamUnavailable(
                f"upstream {self.host}:{self.port} transaction failed: {last_exc!r}"
            ) from last_exc

    async def read_holding_registers(
        self, addr: int, qty: int, unit: int = 1
    ) -> list[int]:
        pdu = build_read_request_pdu(addr, qty)
        resp = await self._call(unit, pdu, FC_READ_HOLDING)
        return parse_read_response(resp)

    async def write_single_register(
        self, addr: int, value: int, unit: int = 1
    ) -> None:
        pdu = build_write_request_pdu(addr, value)
        resp = await self._call(unit, pdu, FC_WRITE_SINGLE)
        parse_write_response(resp, addr, value)
