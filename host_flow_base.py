"""
Host / Flow / Sender 模块（集成 Sim / Routing / Link-Port-Queue / Packet）

统一规范：
- 时间：统一微秒（*_us）。
- 大小：统一字节（*_B）。
- 速率：统一 bps（*_bps）。

解耦关系：
- 依赖 Sim：用于调度发送尝试、AI tick 等（通过注入 sim）。
- 依赖 Routing：源端选路（通过注入 RouteTable 实例，不直接依赖拓扑构建函数）。
- 依赖 数据平面 Port：通过注入主机的出端口（NIC → ToR），用 `port.enqueue(frame, prio)` 发送。
- 依赖 Packet：使用 Frame/Packet/Ack/Cnp/RoCCFeedback 作为载体。
- 不直接依赖 fat-tree 构建模块；拓扑由外层创建并连线。

注意：本文件只实现发送端/主机侧的最小可用逻辑，并在接收端主机上自动生成 ACK（简化聚合）。
后续可替换为“Receiver/Aggregator 模块”做 ACK/CNP 聚合与延迟策略。
"""
from __future__ import annotations
from dataclasses import dataclass, field
from typing import Any, Dict, Optional, Callable, List, Tuple, TYPE_CHECKING

# 依赖外部模块（文件名以用户当前画布为准）
from packet import Frame, Packet, Ack, Cnp, RoCCFeedback  # 注意大小写：与画布中文件名一致

# 类型提示（避免强耦合）
if TYPE_CHECKING:
    from sim import Sim
    from routing import RouteTable
    from Link_Port_Queue import Port
# ---------------------------------------------------------------------------
# 拥塞控制统一接口（最小实现，可替换为你在 2.6 的完整实现）
# ---------------------------------------------------------------------------
@dataclass
class CongestionController:
    R_min_bps: float
    R_max_bps: float
    R_init_bps: float
    R_bps: float = field(init=False)
    def __post_init__(self):
        self.R_bps = self.clamp(self.R_init_bps)
    def on_ack(self, rtt_us: float, **kw) -> float:
        return self.R_bps
    def on_cnp(self, **kw) -> float:
        return self.R_bps
    def on_bytes(self, now_us: float, acked_bytes: int, **kw) -> float:
        return self.R_bps
    def clamp(self, R: float) -> float:
        return max(self.R_min_bps, min(self.R_max_bps, R))
"""切割字段,按照上游发送的速率按字段发送"""

@dataclass
class AIMDController(CongestionController):
    Ai_bps: float = 10e6   # Additive increase per RTT（近似）
    Md: float = 0.8        # Multiplicative decrease（用于ACK触发的减速）
    base_rtt_us: float = 50.0
    target_rtt_us: float = 100.0
    cnp_md: float = 0.75   # CNP触发的Multiplicative decrease（通常比ACK的MD更激进）
    
    def on_ack(self, rtt_us: float, **kw) -> float:
        """基于RTT的AIMD：RTT超过阈值时触发MD，否则AI。"""
        if rtt_us <= self.target_rtt_us:
            self.R_bps = self.clamp(self.R_bps + self.Ai_bps)
        else:
            self.R_bps = self.clamp(self.R_bps * self.Md)
        return self.R_bps
    
    def on_cnp(self, **kw) -> float:
        """CNP触发立即的Multiplicative Decrease（MD）。
        
        这是DCQCN等算法的标准行为：
        - 收到CNP时立即降低速率（乘法递减）
        - 不停止发送，只是减速
        - CNP的MD通常比ACK的MD更激进（如0.75 vs 0.8）
        """
        cnp = kw.get('cnp')  # 从kwargs获取CNP对象
        # 根据CNP的ce_count决定减速强度（可扩展）
        md_factor = self.cnp_md
        # 如果CNP携带多个CE标记，可以进一步减速（可选）
        if cnp and hasattr(cnp, 'ce_count'):
            # md_factor = self.cnp_md ** min(cnp.ce_count, 3)  # 最多应用3次
            pass
        
        self.R_bps = self.clamp(self.R_bps * md_factor)
        return self.R_bps
"""速率控制器,AIMD算法"""

# ---------------------------------------------------------------------------
# Flow（发送端状态机）
# ---------------------------------------------------------------------------
@dataclass
class Flow:
    sim: Sim
    route: RouteTable
    port: Port                 # 主机出端口（Host → ToR）
    src_id: Any
    dst_id: Any
    total_B: int
    prio: int
    flow_id: Any
    ctrl: CongestionController
    mss_B: int = 1500
    ack_bytes_gran: int = 0    # 0=按包 ACK；>0=聚合到 gran 后控制器 on_bytes
    metrics: Optional[Any] = None  # MetricsCollector（用于记录指标）

    # 内部状态
    sent_B: int = 0
    acked_B: int = 0
    ce_marks: int = 0
    last_send_ts_us: float = 0.0
    next_send_eid: Optional[int] = None
    ai_tick_eid: Optional[int] = None
    path: Optional[List[Any]] = None
    path_id: Optional[int] = None
    done: bool = False
    
    # 吞吐量统计（用于记录到Metrics）
    _last_record_ts_us: float = field(init=False, default=0.0)
    _last_record_acked_B: int = field(init=False, default=0)

    def start(self) -> None:
        # 选路：一致性哈希（flow_id）
        self.path = self.route.choose_path(self.src_id, self.dst_id, flow_id=self.flow_id)
        # 初始化吞吐量统计时间戳
        now = self.sim.now
        self._last_record_ts_us = now
        self._last_record_acked_B = 0
        
        # ========== Metrics 采集 ==========
        if self.metrics:
            # 记录初始速率
            self.metrics.record_rate(self.flow_id, self.ctrl.R_bps, now)
        
        # 首次发送尝试
        self.try_send()
        # 可选：周期 AI 触发（如 DCQCN），这里用 50us 作为默认示例
        # self.ai_tick_eid = self.sim.schedule_every(50.0, self.on_ai_tick)

    def _make_packet(self, size_B: int) -> Packet:
        pkt = Packet(flow_id=self.flow_id, size_B=size_B, prio=self.prio, src_id=self.src_id, dst_id=self.dst_id,
                     path=self.path, path_id=self.path_id)
        return pkt

    def try_send(self) -> None:
        """真正的 pacing 机制：每次只发送一个包，然后根据速率调度下一次发送。
        
        这样可以确保按速率均匀发送，避免突发发送。
        """
        if self.done:
            return
        
        # 检查是否还有数据要发送
        if self.sent_B >= self.total_B:
            return
        
        # 准备发送一个包
        size_B = min(self.mss_B, self.total_B - self.sent_B)
        pkt = self._make_packet(size_B)
        
        # 尝试入队
        ok = self.port.enqueue(pkt, prio=self.prio)
        if not ok:
            # 队列满，稍后重试（下一拍），避免忙等
            self.next_send_eid = self.sim.schedule_next_tick(self.try_send)
            return
        
        # 成功发送一个包
        now = self.sim.now
        self.last_send_ts_us = now
        self.sent_B += size_B
        
        # 检查是否完成
        if self.sent_B >= self.total_B:
            # 所有数据已发送，等待 ACK
            self.next_send_eid = None
            return
        
        # 计算下一个包的发送时间（真正的 pacing）
        # 根据当前速率计算发送这个包所需的时间
        interval_us = (size_B * 8) / max(1.0, self.ctrl.R_bps) * 1e6
        
        # 调度下一次发送（真正的 pacing：按速率均匀发送）
        next_send_time = now + interval_us
        self.next_send_eid = self.sim.schedule_at(next_send_time, self.try_send)

    def on_ack(self, ack: Ack) -> None:
        """处理ACK：更新速率并调整pacing（如果需要）。
        
        速率变化时的策略：
        - 速率大幅下降（< 0.8）：立即重新调度（类似CNP）
        - 速率小幅变化：保持当前调度，下次发送时自然按新速率计算
        """
        now = self.sim.now
        # RTT 计算：当前时刻 - 回显发送时间戳
        rtt_us = max(0.0, now - (ack.echo_ts_us or 0.0))
        # 统计 ECN marks（如果接收端填了）
        self.ce_marks += int(ack.ecn_marks or 0)
        # 聚合字节
        acked_bytes = int(ack.bytes_B or 0)
        old_acked_B = self.acked_B
        self.acked_B += acked_bytes
        
        # 速率更新
        oldR = self.ctrl.R_bps
        newR = self.ctrl.on_ack(rtt_us=rtt_us, ack=ack, now_us=now)
        
        # ========== Metrics 采集 ==========
        if self.metrics:
            # 记录 RTT
            self.metrics.record_rtt(self.flow_id, rtt_us, now)
            # 记录速率
            self.metrics.record_rate(self.flow_id, newR, now)
            # 记录吞吐量（基于ACK确认的字节数和时间间隔）
            if self._last_record_ts_us > 0:
                interval_us = now - self._last_record_ts_us
                if interval_us > 0:
                    bytes_delta = self.acked_B - self._last_record_acked_B
                    if bytes_delta > 0:
                        self.metrics.record_throughput(self.flow_id, bytes_delta, interval_us)
            self._last_record_ts_us = now
            self._last_record_acked_B = self.acked_B
        
        # 如果速率大幅下降（>20%），立即重新调度（类似CNP处理）
        # 这样可以更快响应拥塞，避免在已调度的未来时间点仍然用旧速率发送
        if newR > 0 and oldR > 0:
            rate_ratio = newR / oldR
            # 速率大幅下降时重新调度
            if rate_ratio < 0.8 and self.next_send_eid is not None:
                self.sim.cancel(self.next_send_eid)
                self.next_send_eid = None
                # 立即触发一次try_send，使用新的速率
                self.try_send()
        
        if self.acked_B >= self.total_B:
            self.done = True

    def on_cnp(self, cnp: Cnp) -> None:
        """处理CNP：触发立即减速（Multiplicative Decrease）。
        
        收到CNP后：
        1. 立即调用控制器的on_cnp降低速率
        2. 取消下一次发送调度，重新按新速率调度（确保及时响应）
        需再仔细考虑一下这个机制
        """
        now = self.sim.now
        oldR = self.ctrl.R_bps
        newR = self.ctrl.on_cnp(cnp=cnp, now_us=now)
        
        # ========== Metrics 采集 ==========
        if self.metrics:
            # 记录速率变化（CNP触发后）
            self.metrics.record_rate(self.flow_id, newR, now)
        
        # 如果速率变化，取消下一次发送并重新调度（立即响应）
        if newR != oldR and self.next_send_eid is not None:
            self.sim.cancel(self.next_send_eid)
            self.next_send_eid = None
            # 立即触发一次try_send，使用新的速率
            self.try_send()

    def on_rocc_feedback(self, fb: RoCCFeedback) -> None:
        # 交换机下发的公平速率上限，取 min 限幅
        if fb.fair_rate_bps > 0:
            self.ctrl.R_bps = min(self.ctrl.R_bps, fb.fair_rate_bps)

    def on_ai_tick(self) -> None:
        # 供 DCQCN 等按字节/周期增加使用；这里给出占位
        self.ctrl.on_bytes(now_us=self.sim.now, acked_bytes=self.acked_B)

# ---------------------------------------------------------------------------
# ACK 聚合器
# ---------------------------------------------------------------------------
@dataclass
class AckAggregator:
    """ACK聚合器：在一个时间窗口或字节/包数阈值内聚合多个包的确认信息。
    
    策略：
    - 时间窗口：max_delay_us 内收到的包聚合到一个ACK
    - 字节阈值：累计 bytes_threshold_B 后立即发送ACK
    - 包数阈值：累计 pkts_threshold 后立即发送ACK
    - 任一条件满足即发送ACK
    """
    sim: Sim
    max_delay_us: float = 10.0        # 最大延迟（微秒），超时强制发送
    bytes_threshold_B: int = 65536   # 字节数阈值（0=禁用）
    pkts_threshold: int = 4          # 包数阈值（0=禁用）
    
    # 每个流的聚合状态：flow_id -> (pending_pkts, pending_bytes, pending_ecn, earliest_ts, timer_eid, timeout_callback)
    _pending: Dict[Any, Tuple[List[Packet], int, int, float, Optional[int], Optional[Callable[[Any], None]]]] = field(default_factory=dict)
    
    def _schedule_timeout(self, flow_id: Any, timeout_callback: Callable[[Any], None]) -> None:
        """为流安排超时发送ACK。
        
        :param timeout_callback: 超时时调用的回调函数，参数为flow_id
        """
        if flow_id in self._pending:
            pkts, bytes_B, ecn, ts, old_eid, _ = self._pending[flow_id]
            if old_eid is not None:
                self.sim.cancel(old_eid)
            
            def _timeout_send():
                timeout_callback(flow_id)
            eid = self.sim.schedule_after(self.max_delay_us, _timeout_send)
            # 更新状态
            self._pending[flow_id] = (pkts, bytes_B, ecn, ts, eid, timeout_callback)
    
    def add_packet(self, pkt: Packet) -> bool:
        """添加一个待确认的包。
        
        :return: True 表示已触发ACK发送（达到阈值），False 表示等待聚合
        """
        flow_id = pkt.flow_id
        
        # 初始化或更新聚合状态（需要一个回调，由调用者提供）
        # 注意：这里不直接安排超时，由外部通过_schedule_timeout_with_callback设置
        if flow_id not in self._pending:
            self._pending[flow_id] = ([], 0, 0, self.sim.now, None, None)
        
        pkts, bytes_B, ecn_marks, earliest_ts, timer_eid, callback = self._pending[flow_id]
        
        # 添加包
        pkts.append(pkt)
        bytes_B += pkt.size_B
        if pkt.ecn_ce:
            ecn_marks += 1
        
        # 更新最早时间戳（用于RTT计算）
        earliest_ts = min(earliest_ts, pkt.send_ts_us or self.sim.now)
        
        # 更新状态
        self._pending[flow_id] = (pkts, bytes_B, ecn_marks, earliest_ts, timer_eid, callback)
        
        # 检查是否达到阈值
        should_flush = False
        if self.bytes_threshold_B > 0 and bytes_B >= self.bytes_threshold_B:
            should_flush = True
        elif self.pkts_threshold > 0 and len(pkts) >= self.pkts_threshold:
            should_flush = True
        
        if should_flush:
            self._flush_ack(flow_id)
            return True
        else:
            # 注意：超时由外部通过_schedule_timeout_with_callback设置
            return False
    
    def _flush_ack(self, flow_id: Any) -> Optional[Ack]:
        """发送聚合的ACK并清空缓冲区。
        
        :return: 生成的ACK包（如果成功），None（如果流不存在或缓冲区为空）
        """
        if flow_id not in self._pending:
            return None
        
        pkts, bytes_B, ecn_marks, earliest_ts, timer_eid, _ = self._pending[flow_id]
        
        # 取消超时定时器
        if timer_eid is not None:
            self.sim.cancel(timer_eid)
        
        # 清空状态
        del self._pending[flow_id]
        
        if not pkts:
            return None
        
        # 使用第一个包的源信息
        first_pkt = pkts[0]
        
        # 创建聚合ACK
        # ACK使用高优先级（0），确保控制帧优先传输
        ack = Ack(
            flow_id=flow_id,
            prio=0,  # 控制帧使用最高优先级
            echo_ts_us=earliest_ts,  # 最早的时间戳用于RTT计算
            ecn_marks=ecn_marks,
            pkts=len(pkts),
            bytes_B=bytes_B,
            src_id=None,  # 由调用者设置
            dst_id=first_pkt.src_id
        )
        return ack
    
    def flush_all(self) -> List[Ack]:
        """清空所有流的待发送ACK（通常用于关闭时）。"""
        acks = []
        for flow_id in list(self._pending.keys()):
            ack = self._flush_ack(flow_id)
            if ack:
                acks.append(ack)
        return acks


# ---------------------------------------------------------------------------
# Host（单网口简化模型）
# ---------------------------------------------------------------------------
@dataclass
class Host:
    sim: Sim
    host_id: Any
    port: Port                 # 连接 ToR 的出/入端口
    route: RouteTable
    alg_factory: Callable[[str], CongestionController]  # 根据算法名生成控制器
    default_alg: str = "aimd"
    default_mss_B: int = 1500
    default_data_prio: int = 1  # 默认数据包优先级（低优先级，假设2档优先级时）
    metrics: Optional[Any] = None  # MetricsCollector（用于记录指标）
    # ACK聚合配置
    ack_aggregate_enabled: bool = True      # 是否启用ACK聚合
    ack_max_delay_us: float = 10.0         # ACK聚合最大延迟（微秒）
    ack_bytes_threshold_B: int = 65536     # ACK聚合字节数阈值（0=禁用）
    ack_pkts_threshold: int = 4            # ACK聚合包数阈值（0=禁用）

    # Flow 表
    flows: Dict[Any, Flow] = field(default_factory=dict)
    # ACK聚合器
    _ack_aggregator: Optional[AckAggregator] = field(default=None, init=False)
    
    def __post_init__(self) -> None:
        """初始化ACK聚合器（如果启用）。"""
        if self.ack_aggregate_enabled:
            self._ack_aggregator = AckAggregator(
                sim=self.sim,
                max_delay_us=self.ack_max_delay_us,
                bytes_threshold_B=self.ack_bytes_threshold_B,
                pkts_threshold=self.ack_pkts_threshold
            )

    # ---------------------- 对外 API ----------------------
    def start_flow(self, dst: Any, size_B: int, prio: Optional[int] = None, alg: Optional[str] = None, 
                    flow_id: Optional[Any] = None, metrics: Optional[Any] = None) -> Flow:
        """启动一条流。
        
        :param prio: 数据包优先级（None时使用default_data_prio，通常为1=低优先级）
        :param metrics: 可选的MetricsCollector，用于记录指标（如果不提供，使用Host的metrics）
        """
        fid = flow_id if flow_id is not None else (self.host_id, dst, len(self.flows) + 1)
        ctrl = self.alg_factory(alg or self.default_alg)
        # 使用传入的优先级或默认数据包优先级（低优先级）
        data_prio = prio if prio is not None else self.default_data_prio
        # 使用传入的metrics或Host的metrics
        flow_metrics = metrics if metrics is not None else self.metrics
        f = Flow(sim=self.sim, route=self.route, port=self.port,
                 src_id=self.host_id, dst_id=dst, total_B=size_B,
                 prio=data_prio, flow_id=fid, ctrl=ctrl, mss_B=self.default_mss_B,
                 metrics=flow_metrics)  # 传入metrics引用
        self.flows[fid] = f
        f.start()
        return f

    # 由 Port 调用（帧送达主机）
    def on_rx(self, frm: Frame, port: Optional['Port'] = None) -> None:
        if isinstance(frm, Packet):
            # 我是目的地主机？发 ACK 回源
            if frm.dst_id == self.host_id:
                self._handle_data_packet(frm)
            else:
                # 非我目的地（可能是中转主机？正常不会发生）
                pass
        elif isinstance(frm, Ack):
            fl = self.flows.get(frm.flow_id)
            if fl:
                fl.on_ack(frm)
        elif isinstance(frm, Cnp):
            fl = self.flows.get(frm.flow_id)
            if fl:
                fl.on_cnp(frm)
        elif isinstance(frm, RoCCFeedback):
            fl = self.flows.get(frm.flow_id)
            if fl:
                fl.on_rocc_feedback(frm)

    # ---------------------- 内部工具 ----------------------
    def _handle_data_packet(self, pkt: Packet) -> None:
        """处理收到的数据包：立即ACK或聚合ACK。
        
        如果启用ACK聚合，则将包加入聚合缓冲区；
        否则立即发送ACK（向后兼容）。
        """
        if self._ack_aggregator is not None:
            # 使用ACK聚合
            # 确保设置了超时回调（首次添加包时）
            flow_id = pkt.flow_id
            if flow_id not in self._ack_aggregator._pending:
                # 首次收到这个流的包，设置超时回调
                self._ack_aggregator._schedule_timeout(flow_id, self._send_aggregated_ack)
            
            should_send = self._ack_aggregator.add_packet(pkt)
            if should_send:
                # 达到阈值，立即发送
                self._send_aggregated_ack(flow_id)
        else:
            # 立即发送ACK（旧行为）
            self._send_ack_for(pkt)
    
    def _send_ack_for(self, pkt: Packet) -> None:
        """立即为单个包发送ACK（向后兼容）。"""
        # ACK使用高优先级（0），确保控制帧优先传输
        ack = Ack(flow_id=pkt.flow_id, prio=0, echo_ts_us=(pkt.send_ts_us or 0.0), 
                  ecn_marks=int(pkt.ecn_ce), pkts=1, bytes_B=pkt.size_B,
                  src_id=self.host_id, dst_id=pkt.src_id)
        # 选择回程路径（独立选路，不依赖原路径逆向）
        path = self.route.choose_path(self.host_id, pkt.src_id, flow_id=pkt.flow_id)
        ack.path = path
        self.port.enqueue(ack, prio=ack.prio)
    
    def _send_aggregated_ack(self, flow_id: Any) -> None:
        """发送聚合的ACK（由聚合器触发）。"""
        if self._ack_aggregator is None:
            return
        
        ack = self._ack_aggregator._flush_ack(flow_id)
        if ack is None:
            return
        
        # 设置源地址
        ack.src_id = self.host_id
        # ACK使用高优先级（0），确保控制帧优先传输
        ack.prio = 0
        
        # 选择回程路径（使用第一个包的源地址）
        # 注意：聚合ACK中dst_id已在Aggregator中设置
        path = self.route.choose_path(self.host_id, ack.dst_id, flow_id=flow_id)
        ack.path = path
        
        # 发送ACK
        self.port.enqueue(ack, prio=ack.prio)

# ---------------------------------------------------------------------------
# 默认算法工厂（示例）
# ---------------------------------------------------------------------------

def default_alg_factory(name: Optional[str]) -> CongestionController:
    nm = (name or "aimd").lower()
    if nm in ("swift", "timely", "dcqcn", "rocc"):
        # 这里先用统一的 AIMD 作为占位；你可以替换成各自算法的控制器类
        return AIMDController(R_min_bps=10e6, R_max_bps=200e9, R_init_bps=5e9, Ai_bps=50e6, Md=0.9, target_rtt_us=100)
    # aimd / 默认
    return AIMDController(R_min_bps=10e6, R_max_bps=200e9, R_init_bps=5e9, Ai_bps=50e6, Md=0.9, target_rtt_us=100)

# ---------------------------------------------------------------------------
# 自检 Demo（可选）：两个主机背靠背发送一个 64KB 包并收到 ACK
# 需要：sim.py、link_port_queue_v2.py 已加载并把 Port.on_local_arrive 指到 host.on_rx
# ---------------------------------------------------------------------------
if __name__ == "__main__":  # pragma: no cover
    from sim import Sim
    from Link_Port_Queue import Link, Port as LPort, QueueConfig, ECNConfig, PFCConfig

    sim = Sim()
    qcfg = QueueConfig(capacity_B=1_048_576, scheduler="DRR", prio_levels=1)
    ecn  = ECNConfig(mode="off")
    pfc  = PFCConfig(enabled=False)

    # 两台主机直连（通过一条链路 + 两个端口）
    A_port = LPort(sim, node_id="H1", peer_id="H2", link=None, qcfg=qcfg, ecn=ecn, pfc=pfc)
    B_port = LPort(sim, node_id="H2", peer_id="H1", link=None, qcfg=qcfg, ecn=ecn, pfc=pfc)
    L = Link(link_bps=100e9, prop_us=2.0); L.attach(A_port, B_port)

    # 简单路由表：直接返回 [src, dst]
    class DummyRT:
        def choose_path(self, s, d, flow_id=None, path_id=None):
            return [s, d]
    rt = DummyRT()

    A = Host(sim, host_id="H1", port=A_port, route=rt, alg_factory=default_alg_factory)  # type: ignore[arg-type]
    B = Host(sim, host_id="H2", port=B_port, route=rt, alg_factory=default_alg_factory)  # type: ignore[arg-type]

    # 将端口到达回调连到 Host
    A_port.on_local_arrive = A.on_rx
    B_port.on_local_arrive = B.on_rx

    # 启动一条 64KB 流
    f = A.start_flow(dst="H2", size_B=64*1024, prio=0, alg="swift")

    sim.run_until(5000.0)

    print("Flow sent_B=", f.sent_B, "acked_B=", f.acked_B, "done=", f.done)
