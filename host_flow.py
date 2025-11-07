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

# 从统一接口导入拥塞控制算法
from CongestionController import (
    CongestionController,
    DCQCNController,
    AIMDController,
    SwiftController,
    TimelyController,
    RoCCEndpointController,
    RoCCCongestionPoint
)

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
    
    # FCT（Flow Completion Time）记录
    start_time_us: float = field(init=False, default=0.0)  # 流开始时间
    finish_time_us: float = field(init=False, default=0.0)  # 流完成时间
    
    # 收敛时间记录（速率稳定时间）
    convergence_time_us: Optional[float] = field(default=None, init=False)  # 速率收敛时间
    _rate_history: List[Tuple[float, float]] = field(default_factory=list, init=False)  # (时间戳, 速率) 历史
    _last_ecn_marks: int = field(default=0, init=False)  # 上次记录的ECN标记数（用于减少重复记录）
    
    # 吞吐量统计（用于记录到Metrics）
    _last_record_ts_us: float = field(init=False, default=0.0)
    _last_record_acked_B: int = field(init=False, default=0)

    def start(self) -> None:
        # 选路：一致性哈希（flow_id）
        # 注意：如果路由表很大，choose_path可能较慢
        self.path = self.route.choose_path(self.src_id, self.dst_id, flow_id=self.flow_id)
        # 初始化吞吐量统计时间戳
        now = self.sim.now
        self.start_time_us = now  # 记录流开始时间
        self._last_record_ts_us = now
        self._last_record_acked_B = 0
        
        # ========== Metrics 采集 ==========
        if self.metrics:
            # 记录初始速率
            self.metrics.record_rate(self.flow_id, self.ctrl.R_bps, now)
            # 记录流开始事件（用于FCT计算）
            self.metrics.record_flow_start(self.flow_id, now, self.total_B)
        
        # 启动控制器（统一接口，所有控制器都继承基类的start方法）
        # 注意：DCQCN会在这里调度定时器事件
        self.ctrl.start(self.sim)
        
        # 首次发送尝试
        # 注意：这会立即尝试发送数据包，可能调度事件
        self.try_send()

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
            # 记录ECN标记数量（仅记录变化，避免重复记录）
            # 注意：self.ce_marks在on_ack中已经更新（从ACK的ecn_marks累加）
            # 只在ECN标记数增加时记录（减少数据量）
            if self.ce_marks > self._last_ecn_marks and self.metrics:
                # 记录当前累计ECN标记数（可以用于分析）
                self.metrics.record_ecn_marks(self.flow_id, self.ce_marks, now)
                self._last_ecn_marks = self.ce_marks
            # 记录吞吐量（基于ACK确认的字节数和时间间隔）
            if self._last_record_ts_us > 0:
                interval_us = now - self._last_record_ts_us
                if interval_us > 0:
                    bytes_delta = self.acked_B - self._last_record_acked_B
                    if bytes_delta > 0:
                        self.metrics.record_throughput(self.flow_id, bytes_delta, interval_us)
            self._last_record_ts_us = now
            self._last_record_acked_B = self.acked_B
            
            # 跟踪速率历史用于收敛时间计算
            self._rate_history.append((now, newR))
            # 检查速率是否收敛（最近N个样本速率变化小于阈值）
            if len(self._rate_history) >= 10 and self.convergence_time_us is None:
                # 检查最近10个样本的速率变化
                recent_rates = [r for _, r in self._rate_history[-10:]]
                if len(recent_rates) >= 2:
                    max_rate = max(recent_rates)
                    min_rate = min(recent_rates)
                    if max_rate > 0:
                        rate_variance = (max_rate - min_rate) / max_rate
                        # 如果速率变化小于5%，认为已收敛
                        if rate_variance < 0.05:
                            self.convergence_time_us = now - self.start_time_us
                            self.metrics.record_convergence_time(self.flow_id, self.convergence_time_us, now)
        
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
            self.finish_time_us = now  # 记录流完成时间
            # 停止控制器（统一接口，所有控制器都继承基类的stop方法）
            self.ctrl.stop(self.sim)
            # 记录流完成事件（用于FCT计算）
            if self.metrics:
                fct_us = self.finish_time_us - self.start_time_us
                self.metrics.record_flow_finish(self.flow_id, self.finish_time_us, fct_us, self.total_B)

    def on_cnp(self, cnp: Cnp) -> None:
        """处理CNP：触发立即减速（Multiplicative Decrease）。
        
        收到CNP后：
        1. 立即调用控制器的on_cnp降低速率
        2. 取消下一次发送调度，重新按新速率调度（确保及时响应）
        
        注意：这种机制确保CNP能够快速响应拥塞，避免继续使用旧的（过高的）速率发送数据。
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
        """处理RoCC反馈：调用控制器的on_rocc_feedback方法。"""
        # 统一接口：on_rocc_feedback(cp_id, fair_rate_bps, ttl_us, now_us)
        if hasattr(self.ctrl, 'on_rocc_feedback'):
            self.ctrl.on_rocc_feedback(
                cp_id=fb.cp_id,
                fair_rate_bps=fb.fair_rate_bps,
                ttl_us=fb.ttl_us,
                now_us=self.sim.now
            )
            # 如果速率变化，可能需要重新调度（但RoCC通常只是上限，不影响当前调度）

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
    # 诊断统计
    _acks_sent: int = field(default=0, init=False)  # 发送的ACK数量
    _acks_received: int = field(default=0, init=False)  # 收到的ACK数量
    _data_packets_received: int = field(default=0, init=False)  # 收到的数据包数量
    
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
                self._data_packets_received += 1
                self._handle_data_packet(frm)
            else:
                # 非我目的地（可能是中转主机？正常不会发生）
                pass
        elif isinstance(frm, Ack):
            self._acks_received += 1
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
        if self.port.enqueue(ack, prio=ack.prio):
            self._acks_sent += 1
        # 如果入队失败（队列满），记录但不阻塞
    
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
        if self.port.enqueue(ack, prio=ack.prio):
            self._acks_sent += 1
        # 如果入队失败（队列满），记录但不阻塞

# ---------------------------------------------------------------------------
# 默认算法工厂（示例）
# ---------------------------------------------------------------------------

def default_alg_factory(name: Optional[str], cc_config: Optional[Any] = None) -> CongestionController:
    """拥塞控制算法工厂函数。
    
    支持的算法：
    - "aimd": AIMD算法（基于RTT的加性增乘性减）
    - "dcqcn": DCQCN算法（数据中心量化拥塞通知）
    - "swift": Swift算法（Facebook提出的快速拥塞控制）
    - "timely": Timely算法（Google提出的基于RTT斜率的拥塞控制）
    - "rocc": RoCC算法（Rate-of-Change Congestion Control，需要INT支持）
    
    :param name: 算法名称
    :param cc_config: 可选的CCAlgorithmConfig配置对象（用于RoCC等需要额外配置的算法）
    """
    nm = (name or "aimd").lower()
    
    # 基础参数
    Rmin = 10e6  # 最小速率10Mbps
    Rmax = 200e9  # 最大速率200Gbps
    init_rate = 5e9  # 初始速率5Gbps
    
    if nm == "dcqcn":
        # DCQCN算法：标准的DCQCN参数
        return DCQCNController(
            Rmin=Rmin,
            Rmax=Rmax,
            init_rate=init_rate,
            alpha=50e6,                # AI增量50Mbps
            beta=0.8,                  # MD因子0.8
            gamma=0.5,                 # CNP的MD因子0.5（更激进）
            timer_us=50.0,             # RI定时器50微秒
            byte_counter_B=51200,      # RIN阈值50KB
            gd=1.05,                   # 低速增长因子
            g_h=1.25,                  # 高速增长因子
            rate_h_bps=100e9           # 高速阈值100Gbps
        )
    elif nm == "swift":
        # Swift算法：基于RTT的快速拥塞控制
        return SwiftController(
            Rmin=Rmin,
            Rmax=Rmax,
            init_rate=init_rate,
            Ai_bps=50e6,               # AI增量50Mbps
            Md=0.8,                    # MD因子0.8
            target_rtt_us=50.0,        # 目标RTT 50微秒
            base_rtt_us=20.0,          # 基础RTT 20微秒
            cnp_md=0.7                 # CNP的MD因子0.7
        )
    elif nm == "timely":
        # Timely算法：基于RTT斜率的拥塞控制
        return TimelyController(
            Rmin=Rmin,
            Rmax=Rmax,
            init_rate=init_rate,
            Ai_bps=50e6,               # AI增量50Mbps
            Md=0.75,                   # MD因子0.75
            target_rtt_us=50.0,        # 目标RTT 50微秒
            base_rtt_us=20.0,          # 基础RTT 20微秒
            rtt_gradient_threshold=0.1,  # RTT梯度阈值0.1
            cnp_md=0.7                 # CNP的MD因子0.7
        )
    elif nm == "rocc":
        # RoCC算法：需要内层算法和RoCC CP支持
        # 默认使用AIMD作为内层算法
        inner_alg = AIMDController(
            Rmin=Rmin, Rmax=Rmax, init_rate=init_rate,
            Ai_bps=50e6, Md=0.9, target_rtt_us=100
        )
        # 如果提供了配置，使用配置的参数
        if cc_config and hasattr(cc_config, 'rocc_cp_config') and cc_config.rocc_cp_config:
            # 使用配置的参数（如果有）
            pass  # RoCC CP配置在Switch中处理
        return RoCCEndpointController(
            Rmin=Rmin,
            Rmax=Rmax,
            init_rate=init_rate,
            inner=inner_alg,            # 内层算法（AIMD）
            floor_bps=1e6,             # 最低速率下限1Mbps
            decay_us=0.0               # 衰减时间（当前未使用）
        )
    else:
        # aimd / 默认
        return AIMDController(
            Rmin=Rmin, Rmax=Rmax, init_rate=init_rate,
            Ai_bps=50e6, Md=0.9, target_rtt_us=100
        )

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
