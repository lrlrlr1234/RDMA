"""
Data Plane: Link / Port / Queue

统一规范（IMPORTANT）：
- 时间：统一使用微秒，变量名以 *_us 结尾（如 prop_us / pause_hold_us / next_tx_at_us）。
- 大小：统一使用字节，变量名以 *_B 结尾（如 mtu_B / capacity_B / quantum_B）。
- 速率：统一使用 bps（比特每秒），变量名以 *_bps 结尾（如 link_bps / rate_bps）。

解耦关系：
- 不直接导入 fat-tree 拓扑模块；外层（ExperimentRunner/Topology 构建器）负责创建 Port/Link 并连线。
- 不直接导入 Routing；交换机在做 forward() 时决定把包 enqueue 到哪一个 Port。
- 依赖 Sim：通过注入 sim（见 sim.py）实现事件调度与时间推进。

调度模型概览：
- egress Port.enqueue(pkt, prio) → 入队（可标记 ECN/RED、检测 PFC 阈值）→ 如果端口空闲且未被 PFC 暂停 → schedule_next_tick(_dequeue_once)
- _dequeue_once()：根据调度器（FIFO / SP / DRR）选择队列与包，计算序列化时延 ser_us = size_B * 8 / link_bps，
  安排在 now + ser_us 完成 → 完成时调用 link.deliver(to_peer_port, pkt)
- ingress Port.on_frame_arrive(pkt)：交给拥有者（Switch/Host）的 on_arrive 回调。

PFC/ECN（简化的一致实现）：
- ECN：阈值/RED 两种；入队时打 CE（pkt.ecn_ce=True）。
- PFC：按优先级队列触发 on/off；队列字节 ≥ pfc_on_B → 通过对端端口调用 on_pfc_pause(prio, True)；
        队列字节 ≤ pfc_off_B → 调用 on_pfc_pause(prio, False)。

注意：本模块提供了一个最小化的 Packet 占位实现，实际工程中请使用你的 2.4 Packet 结构。
"""
from __future__ import annotations
from dataclasses import dataclass, field
from typing import Any, Callable, Deque, Dict, List, Optional, Tuple
import collections
from packet import Frame, Packet, Ack, Cnp, RoCCFeedback

# --------------------------------- 配置体 ------------------------------------
@dataclass
class ECNConfig:
    mode: str = "off"           # "off" | "threshold" | "red"
    kmin_B: int = 0             # 阈值或 RED 低阈
    kmax_B: int = 0             # RED 高阈（>=kmin_B）
    pmax: float = 0.0           # RED 最大标记概率（0..1）
    w_q: float = 0.0            # RED queue EWMA 权重（0..1）

@dataclass
class PFCConfig:
    enabled: bool = False
    pfc_on_B: int = 0           # 触发阈值
    pfc_off_B: int = 0          # 恢复阈值 (< on)
    headroom_B: int = 0         # 端口保留空间（仅作为记录/指标使用）

@dataclass
class QueueConfig:
    capacity_B: int = 1_048_576      # 默认 1MB
    scheduler: str = "FIFO"          # "FIFO" | "SP" | "DRR"
    prio_levels: int = 2              # 默认2档优先级：0=控制帧(高), 1=数据帧(低)
    prio_order: Optional[List[int]] = None   # SP 顺序，0 为最高优先级；默认[0,1,...]
    drr_quantum_B: Optional[Dict[int, int]] = None  # DRR每优先级的quantum（信用额度，字节）
                                                    # 例如：{0: 8192, 1: 4096} 表示优先级0的带宽是1的2倍
                                                    # quantum越大，该优先级获得的带宽越多
                                                    # 默认：1514 (1个MTU)

# --------------------------------- Link --------------------------------------
@dataclass
class Link:
    link_bps: float                   # 链路容量（bps）
    prop_us: float                    # 单向传播时延（us）
    a: Optional["Port"] = field(init=False, default=None)
    b: Optional["Port"] = field(init=False, default=None)

    def attach(self, pa: "Port", pb: "Port") -> None:
        self.a, self.b = pa, pb
        pa._peer = pb; pb._peer = pa
        pa._link = self; pb._link = self

    def peer(self, p: "Port") -> Optional["Port"]:
        return self.b if p is self.a else self.a

# --------------------------------- Queue -------------------------------------
class Q:
    def __init__(self, prio: int, cfg: QueueConfig, ecn: ECNConfig, pfc: PFCConfig, rnd_uniform: Callable[[float, float], float]):
        self.prio = prio
        self.cfg = cfg
        self.ecn = ecn
        self.pfc = pfc
        self._rnd_uniform = rnd_uniform
        self._q: Deque[Frame] = collections.deque()
        self.bytes_B: int = 0
        # RED 状态
        self._ewma_B: float = 0.0
        # DRR 状态：deficit计数器（表示当前可用的信用额度，单位：字节）
        # - 每次轮询时，如果deficit不足，会增加quantum
        # - 发送包时，deficit减少包大小
        # - deficit可以为负数（表示"透支"，但通常会被限制）
        self.deficit_B: int = 0
        # PFC 状态
        self.pfc_paused: bool = False

    def __len__(self) -> int:
        return len(self._q)

    # ------------ ECN 标记 ------------
    def _maybe_mark_ecn(self, after_bytes_B: int, pkt: Frame) -> None:
    # 只对 DATA 包打 ECN；ACK/CNP/ROCCFeedback 直接返回
        if getattr(pkt, "ptype", None) != "DATA":
            return

        ecn = self.ecn
        if ecn.mode == "off":
            return

        # 阈值模式（Kmin 即开始标记）
        if ecn.mode == "threshold":
            if after_bytes_B >= ecn.kmin_B:
                pkt.ecn_ce = True
            return

        # RED：更新 EWMA 并按线性概率打标
        w = ecn.w_q or 0.0
        self._ewma_B = (1 - w) * self._ewma_B + w * after_bytes_B

        if self._ewma_B <= ecn.kmin_B:
            return
        if self._ewma_B >= ecn.kmax_B:
            pkt.ecn_ce = True
            return

        p = (self._ewma_B - ecn.kmin_B) / max(1.0, (ecn.kmax_B - ecn.kmin_B))
        p *= ecn.pmax
        if self._rnd_uniform(0.0, 1.0) < p:
            pkt.ecn_ce = True

    # ------------ PFC 检查 ------------
    def _pfc_maybe_trigger(self, port: "Port") -> None:
        if not self.pfc.enabled:
            return
        # 触发
        if not self.pfc_paused and self.bytes_B >= self.pfc.pfc_on_B:
            self.pfc_paused = True
            # 通知对端端口暂停该优先级
            port._notify_peer_pfc(self.prio, True)
            if port.metrics:
                port.metrics.record_pfc((port.node_id, port.peer_id, self.prio), "pause_start")
        # 恢复
        if self.pfc_paused and self.bytes_B <= self.pfc.pfc_off_B:
            self.pfc_paused = False
            port._notify_peer_pfc(self.prio, False)
            if port.metrics:
                port.metrics.record_pfc((port.node_id, port.peer_id, self.prio), "pause_end")

    # ------------ 入队/出队 ------------
    def enqueue(self, pkt: Frame, port: "Port") -> bool:
        new_bytes = self.bytes_B + pkt.size_B
        if new_bytes > self.cfg.capacity_B:
            # Tail-drop
            port.stats["drops"] = port.stats.get("drops", 0) + 1
            return False
        # 入队时间戳
        if hasattr(pkt, "stamp_enqueue") and port and getattr(port, "sim", None):
            pkt.stamp_enqueue(port.sim.now)
        # ECN 标记
        self._maybe_mark_ecn(new_bytes, pkt)
        self._q.append(pkt)
        self.bytes_B = new_bytes
        # PFC 检查
        self._pfc_maybe_trigger(port)
        return True

    def dequeue(self) -> Optional[Frame]:
        """从队列中取出一个包（FIFO）。"""
        if not self._q:
            return None
        pkt = self._q.popleft()
        self.bytes_B -= pkt.size_B
        return pkt

# --------------------------------- Port --------------------------------------
class Port:
    def __init__(self,
                 sim,
                 node_id: Any,
                 peer_id: Any,
                 link: Optional[Link],
                 qcfg: QueueConfig,
                 ecn: ECNConfig,
                 pfc: PFCConfig,
                 on_local_arrive: Optional[Callable[[Frame, "Port"], None]] = None,
                 metrics: Optional[Any] = None):
        """
        :param sim:         Sim 实例（必须）。
        :param node_id:     本端节点标识（交换机/主机）。
        :param peer_id:     对端节点标识（用于指标键等）。
        :param link:        链路对象（也可先 None，之后用 link.attach() 连接）。
        :param qcfg/ecn/pfc: 队列/ECN/PFC 配置（统一单位见上）。
        :param on_local_arrive: 框架回调：有帧从该端口**到达本地设备**时调用（switch.on_arrive / host.rx）。
        :param metrics:     可选指标采集器（2.9 模块接口）。
        """
        self.sim = sim
        self.node_id = node_id
        self.peer_id = peer_id
        self._link: Optional[Link] = link
        self._peer: Optional[Port] = None
        self.on_local_arrive = on_local_arrive
        self.metrics = metrics

        self.qcfg = qcfg
        self.ecn = ecn
        self.pfc = pfc

        # 建立多个优先级队列
        self.queues: Dict[int, Q] = {
            pr: Q(pr, qcfg, ecn, pfc, rnd_uniform=lambda a, b: self.sim.random.uniform(a, b))
            for pr in range(qcfg.prio_levels)
        }
        # DRR 状态
        self._drr_order: List[int] = list(range(qcfg.prio_levels))
        self._drr_idx: int = 0
        # SP 顺序：默认按优先级从高到低（0, 1, 2, ...）
        self._sp_order: List[int] = (qcfg.prio_order or list(range(qcfg.prio_levels)))

        # 端口状态
        self._busy: bool = False
        self._pfc_paused_prio: Dict[int, bool] = {pr: False for pr in range(qcfg.prio_levels)}
        self._next_eid: Optional[int] = None

        self.stats: Dict[str, int] = {"tx_pkts": 0, "rx_pkts": 0, "drops": 0}
        # 链路连接应由外部显式调用 Link.attach(pa, pb)

    # ---------------------------- 外部接口 --------------------------------
    def enqueue(self, pkt: Frame, prio: int | None = None) -> bool:
        if prio is None:
            prio = self.qcfg.prio_levels - 1
        pr = max(0, min(self.qcfg.prio_levels - 1, int(prio)))
        ok = self.queues[pr].enqueue(pkt, self)
        if not ok:
            return False
        if self.metrics:
            self.metrics.record_queue((self.node_id, self.peer_id, pr), self.queue_bytes(pr), self.sim.now)
        # 如果端口空闲且该优先级未被 PFC 暂停，则尝试调度一次出队
        self._maybe_schedule_dequeue()
        return True

    def on_frame_arrive(self, pkt: Frame) -> None:
        self.stats["rx_pkts"] += 1
        if hasattr(pkt, "stamp_rx") and getattr(pkt, "rx_ts_us", None) is None and getattr(self, "sim", None):
            pkt.stamp_rx(self.sim.now)
        if self.on_local_arrive:
            self.on_local_arrive(pkt, self)

    def on_pfc_pause(self, prio: int, paused: bool) -> None:
        self._pfc_paused_prio[prio] = paused
        if self.metrics:
            self.metrics.record_pfc((self.node_id, self.peer_id, prio), "pause" if paused else "resume")
        if not paused:
            self._maybe_schedule_dequeue()

    # ---------------------------- 内部逻辑 --------------------------------
    def _notify_peer_pfc(self, prio: int, paused: bool) -> None:
        if self._peer is not None:
            # 立即通知；如果需要 PFC 帧传输/延迟，可通过 Link 发送一个控制帧模拟
            self._peer.on_pfc_pause(prio, paused)

    def queue_bytes(self, prio: Optional[int] = None) -> int:
        if prio is None:
            return sum(q.bytes_B for q in self.queues.values())
        return self.queues[prio].bytes_B

    def _maybe_schedule_dequeue(self) -> None:
        if self._busy:
            return
        # 检查是否所有队列都被 PFC 暂停或为空
        if not self._has_sendable_packet():
            return
        # 立即 or 下一拍调度一次出队
        self._next_eid = self.sim.schedule_next_tick(self._dequeue_once)

    def _has_sendable_packet(self) -> bool:
        for pr, q in self.queues.items():
            if q._q and not (q.pfc_paused or self._pfc_paused_prio.get(pr, False)):
                return True
        return False

    def _pick_queue(self) -> Optional[Q]:
        if self.qcfg.scheduler.upper() == "FIFO":
            # 任取最早非空队列（按优先级从高到低）
            for pr in self._sp_order:
                q = self.queues[pr]
                if q._q and not (q.pfc_paused or self._pfc_paused_prio.get(pr, False)):
                    return q
            return None
        if self.qcfg.scheduler.upper() == "SP":
            for pr in self._sp_order:
                q = self.queues[pr]
                if q._q and not (q.pfc_paused or self._pfc_paused_prio.get(pr, False)):
                    return q
            return None
        # DRR (Deficit Round Robin) 调度算法
        # 
        # DRR的工作原理：
        # 1. 每个队列维护一个deficit计数器（deficit_B），表示"可用的信用额度"
        # 2. 轮询每个队列时：
        #    - 如果队列为空或暂停，跳过
        #    - 如果deficit < 队首包大小，增加quantum（为该优先级分配的信用额度）
        #    - 如果deficit >= 队首包大小，允许发送该包
        # 3. 发送包后，deficit减少包大小
        # 
        # 优点：
        # - 不同优先级按quantum比例公平分配带宽
        # - quantum越大，该优先级获得的带宽越多
        # - 例如：{0: 8192, 1: 4096} 表示优先级0的带宽是优先级1的2倍
        n = len(self._drr_order)
        for _ in range(n):
            pr = self._drr_order[self._drr_idx]
            q = self.queues[pr]
            quantum_B = (self.qcfg.drr_quantum_B or {}).get(pr, 1514)  # 默认quantum=1个MTU
            
            # 检查队列是否被PFC暂停
            if q.pfc_paused or self._pfc_paused_prio.get(pr, False):
                self._drr_idx = (self._drr_idx + 1) % n
                continue
            
            # 检查队列是否非空
            if not q._q:
                self._drr_idx = (self._drr_idx + 1) % n
                continue
            
            # 检查deficit是否足够发送队首包
            head_size = q._q[0].size_B
            if q.deficit_B < head_size:
                # deficit不足，增加quantum（为该队列分配更多信用）
                q.deficit_B += quantum_B
                self._drr_idx = (self._drr_idx + 1) % n
                continue
            
            # deficit足够，可以发送该队列的包
            return q
        
        # 所有队列都不可发送（空队列、暂停或deficit不足且已增加过quantum）
        return None

    def _dequeue_once(self) -> None:
        if self._busy:
            return
        q = self._pick_queue()
        if q is None:
            return
        
        # 如果使用 DRR，在出队前减少deficit（消费信用额度）
        if self.qcfg.scheduler.upper() == "DRR":
            # 注意：此时q._pick_queue已经确保deficit >= head.size_B
            head = q._q[0]
            q.deficit_B -= head.size_B
        
        # 从队列中取出包
        pkt = q.dequeue()
        if pkt is None:
            return
        self._busy = True
        pkt.stamp_send(self.sim.now)
        # 序列化 + 传播
        link = self._link
        assert link is not None, "Port is not attached to a Link"
        ser_us = (pkt.size_B * 8) / max(1.0, link.link_bps) * 1e6
        done_at = self.sim.now + ser_us
        # 记录队列长度变化
        if self.metrics:
            self.metrics.record_queue((self.node_id, self.peer_id, q.prio), self.queue_bytes(q.prio), self.sim.now)
        # 到达对端事件：加上传播时延
        peer = link.peer(self)
        def _finish_tx() -> None:
            # 传输结束，安排抵达
            arrive_at = self.sim.now + link.prop_us
            def _arrive():
                self.stats["tx_pkts"] += 1
                if peer:
                    peer.on_frame_arrive(pkt)
            self.sim.schedule_at(arrive_at, _arrive)
            # 本端口空闲，继续下一包
            self._busy = False
            self._maybe_schedule_dequeue()
        self.sim.schedule_at(done_at, _finish_tx)

