"""
Switch / Forwarder 模块（与 Sim / Routing / Link-Port-Queue / Packet 解耦）

统一规范：
- 时间：微秒（*_us），本模块一般不直接推进时间。
- 大小：字节（*_B）。
- 速率：bps（*_bps）。

依赖关系：
- 不直接依赖 fat-tree 构建函数；由外层把各邻居端口（Port）连好并注册到 Switch。
- 不直接依赖 Sim（不调用 schedule_*），但经由 Port.enqueue 使用数据面的调度。
- 依赖 Routing（RouteTable）用于缺省选路或回程路径；优先使用帧自带的 path/path_id。
- 使用 Packet 模块的 Frame/Packet/Ack/Cnp/RoCCFeedback。

使用方式：
- 对每个与本交换机相连的端口调用 add_port(peer_id, port)。
- 将 port.on_local_arrive 设为 switch.on_arrive（add_port 会自动处理）。
- 收到帧后调用 forward()，按帧携带 path 或 RouteTable 计算下一跳，转发到对应出端口。

CNP 生成机制：
- 当检测到数据包带有 ECN 标记（ecn_ce=True）时，自动生成 CNP 并发送回源端。
- 使用原始路径逆向或路由表选择回溯路径。
- CNP 使用最高优先级（prio=0）以确保及时传递。
- 统计信息中包含 "cnp_generated" 计数。
"""
from __future__ import annotations
from dataclasses import dataclass, field
from typing import Any, Dict, Optional, List, TYPE_CHECKING

# 仅作类型提示，避免强耦合导入失败
if TYPE_CHECKING:
    from routing import RouteTable
    from Link_Port_Queue import Port

# 真实依赖（运行时应可导入）
from packet import Frame, Packet, Ack, Cnp, RoCCFeedback
from routing import RouteTable as _RouteTable  # 供 isinstance 检查（可选）
from CongestionController import RoCCCongestionPoint  # 用于RoCC CP


@dataclass
class Switch:
    switch_id: Any
    route: RouteTable
    # 端口表：邻居节点 ID -> 出端口对象
    ports: Dict[Any, Port] = field(default_factory=dict)
    # 统计
    stats: Dict[str, int] = field(default_factory=lambda: {
        "rx": 0, "tx": 0, "drops": 0, "no_route": 0, "cnp_generated": 0, "rocc_feedback_sent": 0
    })
    # CNP 生成配置
    cnp_enabled: bool = True              # 是否启用 CNP 生成
    cnp_aggregate_us: float = 0.0         # CNP 聚合时间窗口（0=立即发送）
    # INT（In-band Network Telemetry）配置
    int_enabled: bool = False             # 是否启用INT（仅ROCC需要）
    # RoCC CP（拥塞点）配置
    rocc_enabled: bool = False            # 是否启用RoCC CP
    rocc_cps: Dict[Any, Any] = field(default_factory=dict)  # port_id -> RoCCCongestionPoint
    rocc_flow_src_map: Dict[Any, Any] = field(default_factory=dict)  # flow_id -> src_id（用于RoCC反馈）
    sim: Optional[Any] = None              # Sim实例（用于调度RoCC CP tick）

    def add_port(self, peer_id: Any, port: Port) -> None:
        """注册与 peer 相连的端口；把端口的本地到达回调指向 switch.on_arrive。"""
        self.ports[peer_id] = port
        # 让端口把本地到达回调转给交换机
        port.on_local_arrive = lambda frm, p=port: self.on_arrive(frm, p)

    # ------------------------- 主处理路径 -------------------------
    def on_arrive(self, frm: Frame, ingress: Port) -> None:
        """端口调用：帧到达本交换机（ingress 为到达的端口）。"""
        self.stats["rx"] += 1
        # 交换机不是目的地（主机才消费数据）；因此一律转发
        self.forward(frm, ingress)

    def forward(self, frm: Frame, ingress: Optional[Port] = None) -> bool:
        """根据 path 或路由表选择下一跳端口并入队。
        返回是否已成功入队（false 代表丢弃）。"""
        # 检测 ECN 标记并生成 CNP（在转发之前）
        if self.cnp_enabled and isinstance(frm, Packet) and frm.ecn_ce:
            self._generate_cnp(frm, ingress)
        
        # INT处理：如果是数据包且启用了INT，添加INT元数据
        if self.int_enabled and isinstance(frm, Packet) and ingress:
            self._add_int_metadata(frm, ingress)
        
        # 优先使用帧自带 path（源端已决定路径）。若无，则按 route 选择一条并写入
        nh = None
        if frm.path:
            nh = self._next_hop_on_path(frm)
        if nh is None:
            # 没有携带 path，则就地选择，写入帧以便后续交换机沿用
            path = self.route.choose_path(frm.src_id, frm.dst_id, flow_id=frm.flow_id, path_id=frm.path_id)
            frm.path = path
            nh = self._next_hop_on_path(frm)
        if nh is None:
            self.stats["no_route"] += 1
            return False
        egress = self.ports.get(nh)
        if egress is None:
            self.stats["no_route"] += 1
            return False
        
        # RoCC CP处理：记录活跃流（用于RoCC反馈）
        if self.rocc_enabled and isinstance(frm, Packet) and egress:
            self._rocc_record_flow(frm, egress)
        
        ok = egress.enqueue(frm, prio=frm.prio)
        if not ok:
            self.stats["drops"] += 1
        else:
            self.stats["tx"] += 1
        return ok
    
    # ------------------------- INT 处理 -------------------------
    def _add_int_metadata(self, pkt: Packet, ingress: Port) -> None:
        """添加INT元数据到数据包（仅当启用INT时）。
        
        INT元数据包含：
        - switch_id: 交换机ID
        - port_id: 端口ID（对端节点ID）
        - queue_bytes: 队列长度（字节）
        - ts_us: 时间戳（微秒）
        """
        # 获取队列长度（所有优先级的队列长度总和）
        queue_bytes = ingress.queue_bytes() if hasattr(ingress, 'queue_bytes') else 0
        
        # 获取当前时间
        now_us = self.sim.now if self.sim and hasattr(self.sim, 'now') else 0.0
        
        # 初始化INT元数据（如果为None）
        if pkt.int_metadata is None:
            pkt.int_metadata = []
        int_entry = {
            "switch_id": self.switch_id,
            "port_id": ingress.peer_id if hasattr(ingress, 'peer_id') else None,
            "queue_bytes": queue_bytes,
            "ts_us": now_us
        }
        pkt.int_metadata.append(int_entry)
    
    # ------------------------- RoCC CP 处理 -------------------------
    def _rocc_record_flow(self, pkt: Packet, egress: Port) -> None:
        """记录活跃流（用于RoCC CP反馈）。"""
        # 找到对应的RoCC CP（使用端口ID作为key）
        port_id = egress.peer_id if hasattr(egress, 'peer_id') else None
        if port_id and port_id in self.rocc_cps:
            cp = self.rocc_cps[port_id]
            now_us = self.sim.now if self.sim and hasattr(self.sim, 'now') else 0.0
            cp.on_egress_data(pkt, now_us)
            # 记录flow_id到src_id的映射（用于RoCC反馈）
            if pkt.flow_id and pkt.src_id:
                self.rocc_flow_src_map[pkt.flow_id] = pkt.src_id
    
    def _rocc_tick_all(self) -> None:
        """RoCC CP周期tick：为所有CP执行一次tick并发送反馈。"""
        if not self.rocc_enabled or not self.sim:
            return
        
        now_us = self.sim.now if hasattr(self.sim, 'now') else 0.0
        
        def send_feedback(flow_id: Any, fb: RoCCFeedback) -> None:
            """发送RoCC反馈到源端。"""
            # 设置反馈的源和目标
            fb.src_id = self.switch_id  # 拥塞点（交换机）ID
            # 从flow_id到src_id的映射中查找源端
            dst_id = self.rocc_flow_src_map.get(flow_id)
            if not dst_id:
                # 如果flow_id是tuple，尝试提取src（例如：(src, dst, ...)）
                if isinstance(flow_id, tuple) and len(flow_id) >= 2:
                    dst_id = flow_id[0]  # 假设flow_id是(src, dst, ...)
                else:
                    return  # 无法确定目标，跳过
            fb.dst_id = dst_id
            
            # 选择到源端的路径
            try:
                path = self.route.choose_path(self.switch_id, dst_id, flow_id=flow_id)
                fb.path = path
                # 发送反馈（沿路径的第一个下一跳）
                if path and len(path) > 1:
                    next_hop = path[1]
                    egress = self.ports.get(next_hop)
                    if egress:
                        egress.enqueue(fb, prio=fb.prio)
                        self.stats["rocc_feedback_sent"] += 1
            except Exception:
                pass
        
        # 为每个CP执行tick
        for cp in self.rocc_cps.values():
            cp.tick(now_us, send_feedback)

    # ------------------------- CNP 生成 -------------------------
    def _generate_cnp(self, pkt: Packet, ingress: Optional[Port]) -> None:
        """检测到 ECN 标记时生成 CNP 并发送回源端。
        :param pkt: 带 ECN 标记的数据包
        :param ingress: 包到达的端口（用于回溯路径）
        """
        if not pkt.src_id or not pkt.flow_id:
            return
        
        # 构建回溯路径（逆向）
        reverse_path = self._build_reverse_path(pkt, ingress)
        if not reverse_path:
            # 无法构建回溯路径，跳过 CNP 生成
            return
        
        # 生成 CNP
        cnp = Cnp(
            flow_id=pkt.flow_id,
            prio=0,  # CNP 使用最高优先级
            src_id=self.switch_id,  # 拥塞点（交换机）ID
            dst_id=pkt.src_id,      # 目标：源端主机
            path=reverse_path
        )
        cnp.ce_count = 1  # 当前实现：每个 CE 标记生成一个 CNP（可扩展为聚合）
        
        # 发送 CNP（沿回溯路径的第一个下一跳）
        if reverse_path and len(reverse_path) > 1:
            next_hop = reverse_path[1]  # reverse_path[0] 是当前交换机
            egress = self.ports.get(next_hop)
            if egress:
                egress.enqueue(cnp, prio=cnp.prio)
                self.stats["cnp_generated"] += 1
    
    def _build_reverse_path(self, pkt: Packet, ingress: Optional[Port]) -> Optional[List[Any]]:
        """构建从当前拥塞点到源端的回溯路径。
        
        策略：
        1. 如果有原始路径，直接逆向（最准确）
        2. 否则，使用路由表选择从当前交换机到源端的路径
        """
        if not pkt.src_id:
            return None
        
        # 策略1：如果有原始路径，逆向使用
        if pkt.path:
            try:
                # 找到当前交换机在路径中的位置
                current_idx = pkt.path.index(self.switch_id)
                # 回溯路径：从当前交换机到源端
                reverse = list(reversed(pkt.path[:current_idx + 1]))
                return reverse
            except (ValueError, AttributeError):
                pass
        
        # 策略2：使用路由表选择从当前交换机到源端的路径
        try:
            path = self.route.choose_path(self.switch_id, pkt.src_id, flow_id=pkt.flow_id)
            return path
        except Exception:
            return None
    
    # ------------------------- 工具 -------------------------
    def _next_hop_on_path(self, frm: Frame) -> Optional[Any]:
        if not frm.path:
            return None
        try:
            i = frm.path.index(self.switch_id)  # 当前交换机在 path 中的位置
        except Exception:
            return None
        return frm.path[i + 1] if i + 1 < len(frm.path) else None


# RoCCCongestionPoint 已在 CongestionController.py 中实现，这里不再重复定义
