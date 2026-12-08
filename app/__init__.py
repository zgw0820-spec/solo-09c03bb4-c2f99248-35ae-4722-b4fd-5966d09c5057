"""Modbus TCP 合读网关 + 本地从站 + FastAPI 试验入口。

模块划分:
- modbus:  MBAP/PDU 编解码与异步 Modbus TCP 客户端(仅标准库)
- gateway: 网关侧 Modbus 服务端、接单队列、短窗合读调度器、非法地址拆读
- slave:   本地 PLC 从站(寄存器表 + 实收顺序日志 + 管理 HTTP)
- trial:   FastAPI 试发用的并发/流水线客户端
- api:     FastAPI 入口
"""

__version__ = "1.0.0"
