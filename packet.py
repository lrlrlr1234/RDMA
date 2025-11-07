"""
2.4 Packet / 控制报文结构（代码实现）

统一规范：
- 时间单位统一微秒（*_us）。
- 大小统一字节（*_B）。
- 速率统一 bps（*_bps）。

本模块只定义数据与控制帧的数据结构，不依赖 Sim / Routing / 拓扑。
下游模块（Link/Port/Queue、Host/Flow、Switch/Forwarder）以这些类为载体传递信息。
"""
from __future__ import annotations
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

# ---------------------------------------------------------------------------
# 公共帧基类（含统一时间戳打点）
# ---------------------------------------------------------------------------
@dataclass
class Frame:
    """通用帧头（数据/控制报文都继承它）。"""
    ptype: str = field(init=False, default="")                              # 'DATA' | 'ACK' | 'CNP' | 'ROCC_FB'
    size_B: int = 64                        # 缺省控制帧 64B；数据包覆盖为 MTU/实际大小
    prio: int = 0                           # 0 为最高优先级（与队列映射保持一致）
    flow_id: Any = None                     # 所属流 ID（控制帧可能聚合，按需使用）
    src_id: Any = None                      # 源节点（可选）
    dst_id: Any = None                      # 目的节点（可选）
    path: Optional[List[Any]] = None        # 源端选定的整条路径（可选）
    path_id: Optional[int] = None           # 路径索引（配合 ECMP/flowlet）
    ecn_ce: bool = False                    # 仅对 DATA 有意义；控制帧置 False 即可

    # 时间戳（µs）
    send_ts_us: Optional[float] = None      # 真正离开端口（开始上线传输）
    enq_ts_us: Optional[float] = None       # 入队时间（可选）
    rx_ts_us: Optional[float] = None        # 送达上层（Host/Switch）的时间

    # 便捷打点
    def stamp_send(self, ts_us: float) -> None:
        self.send_ts_us = ts_us
    def stamp_enqueue(self, ts_us: float) -> None:
        self.enq_ts_us = ts_us
    def stamp_rx(self, ts_us: float) -> None:
        self.rx_ts_us = ts_us

# ---------------------------------------------------------------------------
# 数据包（DATA）
# ---------------------------------------------------------------------------
@dataclass
class Packet(Frame):
    seq: int = 0                             # 序号（可选）
    # INT（In-band Network Telemetry）元数据（可选，仅当启用INT时使用）
    int_metadata: Optional[List[Dict[str, Any]]] = field(default=None)  # INT元数据列表
    def __post_init__(self):
        # 将 ptype 固定为 DATA；若未指定 size_B，则保留传入值
        self.ptype = 'DATA'

# ---------------------------------------------------------------------------
# ACK（聚合回显时间戳）
# ---------------------------------------------------------------------------
@dataclass
class Ack(Frame):
    echo_ts_us: float = 0.0                  # 回显的发送时间戳（用于 RTT 计算）
    ecn_marks: int = 0                       # 聚合的 CE 标记个数（可选）
    pkts: int = 1                            # 聚合确认的包数（或段数）
    bytes_B: int = 0                         # 聚合确认的字节数（可选）
    def __post_init__(self):
        self.ptype = 'ACK'
        if self.size_B is None:
            self.size_B = 64

# ---------------------------------------------------------------------------
# CNP（DCQCN 控制帧）
# ---------------------------------------------------------------------------
@dataclass
class Cnp(Frame):
    ce_count: int = 1                        # 聚合的 CE 计数
    def __post_init__(self):
        self.ptype = 'CNP'
        if self.size_B is None:
            self.size_B = 64

# ---------------------------------------------------------------------------
# RoCC 反馈（从交换机拥塞点下发的公平速率）
# ---------------------------------------------------------------------------
@dataclass
class RoCCFeedback(Frame):
    cp_id: Any = None                        # 拥塞点标识（如 'S12:port3'）
    fair_rate_bps: float = 0.0               # 建议的公平速率上限
    ttl_us: float = 0.0                      # 过期时间（相对接收时刻）
    def __post_init__(self):
        self.ptype = 'ROCC_FB'
        if self.size_B is None:
            self.size_B = 64
