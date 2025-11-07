"""
ExperimentRunner / Config

以现有模块栈进行一键接线：
- 拓扑：fat_tree_network.build_fat_tree(k)
- 仿真：sim.Sim（微秒）
- 路由：routing.RouteTable（ECMP/KSP）
- 数据平面：link_port_queue_v2.Link/Port/Queue（ECN/PFC/DRR）
- 报文：Packet（Frame/Packet/Ack/Cnp/RoCCFeedback）
- 主机/发送端：host_flow.Host / Flow / default_alg_factory
- 交换机/转发：switch_forwarder.Switch（沿 path 转发）

统一参数约定：
- 时间：微秒（*_us）
- 大小：字节（*_B）
- 速率：bps（*_bps）

使用方式（最小示例见 __main__）：
runner = ExperimentRunner(Config(...)); runner.setup(); runner.run(T_end_us);
"""
from __future__ import annotations
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple
from Traffic_Generator import TrafficGenerator, FlowSpec
# ------------------------------- 兼容导入补丁 ---------------------------------
# 说明：数据面模块 link_port_queue_v2.py 默认从 "packet" 导入；而你最新的报文文件名为 "Packet"
# 这里做一个别名注入，确保两种命名都能工作。
import sys
try:
    import packet as _PacketMod  # 用户最新的文件
    sys.modules.setdefault('packet', _PacketMod)
except Exception:
    pass

# ------------------------------- 外部模块导入 ---------------------------------
from sim import Sim, schedule_burst_traffic
from routing import RouteTable
from switch_forward import Switch
from host_flow import Host, default_alg_factory
from CongestionController import RoCCCongestionPoint
from Link_Port_Queue import Link, Port, QueueConfig, ECNConfig, PFCConfig
from packet import Frame, Packet, Ack, Cnp, RoCCFeedback
from Metrics import MetricsCollector, MetricsConfig

# 拓扑构建器（用户已提供）
from fat_tree_network import build_fat_tree, build_clos

# --------------------------------- Config ------------------------------------
@dataclass
class SimConfig:
    tick_step_us: float = 0.0
    seed: Optional[int] = 42

@dataclass
class TopologyConfig:
    kind: str = "fattree"     # 拓扑类型：'fattree' | 'clos'
    k: int = 4                 # 仅当 kind == 'fattree' 有效：Fat-Tree 的 k 值
    # Clos 拓扑参数（仅当 kind == 'clos' 有效）
    num_leaves: int = 4        # Leaf 交换机数量
    num_spines: int = 4        # Spine 交换机数量
    hosts_per_leaf: int = 4   # 每个 Leaf 下连接的主机数量

@dataclass
class LinkConfig:
    link_bps: float = 100e9    # 链路带宽（bps），例如：100e9=100Gbps, 25e9=25Gbps, 10e9=10Gbps
    prop_us: float = 2.0       # 单向传播时延（微秒），光纤约5us/km，这里为示例值
    mtu_B: int = 1500          # 最大传输单元（字节），标准以太网MTU
    jumbo_B: int = 9000        # 巨型帧大小（字节），用于支持Jumbo Frame
    ctrl_delay_us: float = 0.5 # 控制帧处理/排队开销（微秒，示例值，未显式使用）

@dataclass
class RoutingConfig:
    mode: str = 'ecmp'         # 'ecmp' | 'ksp'
    k_ecmp: int = 8            # ECMP 最多取 K 条
    ksp_k: int = 8             # KSP 取 K 条
    weight: Optional[str] = None
    seed: int = 2025

@dataclass
class WorkloadItem:
    src: str
    dst: str
    size_B: int
    prio: int = 0
    alg: str = "aimd"
    start_us: float = 0.0

@dataclass
class BurstTrafficConfig:
    """突发流量配置（在正常流量运行过程中触发）"""
    enabled: bool = False                          # 是否启用突发流量
    type: str = "alltoall"                         # 突发流量类型：'alltoall' | 'incast'
    trigger_time_us: float = 10_000.0              # 触发时间（微秒），相对于仿真开始时间
    # All-to-all 突发流量参数
    alltoall_size_B: int = 64*1024                 # 每条流的大小
    alltoall_alg: Optional[str] = None             # 算法（None时使用主配置的算法）
    # Incast 突发流量参数
    incast_n_send: int = 4                         # 发送者数量
    incast_size_B: int = 128*1024                  # 每条流的大小
    incast_alg: Optional[str] = None              # 算法（None时使用主配置的算法）
    incast_dst: Optional[str] = None              # 指定的接收者（None时随机选择）

@dataclass
class WorkloadConfig:
    items: List[WorkloadItem] = field(default_factory=list)
    auto_pair_n: int = 0       # 若 >0，自动随机选择 N 对主机造流
    auto_size_B: int = 64*1024
    auto_alg: str = "swift"
    auto_start_us: float = 0.0
    # 基础场景选择：'poisson' | 'alltoall' | 'incast' | None（None表示使用手动配置的items和auto_pair_n）
    scenario: Optional[str] = None
    # Poisson场景参数（正常流量）
    poisson_arrival_rate_hz: float = 2000.0      # 每秒到达强度（流/秒），控制流量强度
    poisson_duration_us: float = 5_000.0         # 持续时间（微秒）
    poisson_size_sampler: Optional[Dict[str, Any]] = None  # 大小采样器配置，None时使用bimodal
    # 流量强度控制说明：
    # - Poisson场景：通过 arrival_rate_hz 和 size_sampler 控制
    # - All-to-all场景：通过 alltoall_size_B 和主机数量（N*(N-1)条流）控制
    # - Incast场景：通过 incast_n_send 和 incast_size_B 控制
    # All-to-all场景参数（一次性突发事件，当scenario="alltoall"时使用）
    alltoall_size_B: int = 64*1024               # 每条流的大小
    alltoall_alg: str = "swift"                   # 算法
    alltoall_start_us: float = 0.0                # 突发事件的启动时间（微秒）
    # Incast场景参数（一次性突发事件，当scenario="incast"时使用）
    incast_n_send: int = 4                        # 发送者数量
    incast_size_B: int = 128*1024                 # 每条流的大小
    incast_alg: str = "swift"                     # 算法
    incast_start_us: float = 2_000.0              # 突发事件的启动时间（微秒）
    incast_dst: Optional[str] = None              # 指定的接收者（None时随机选择）
    # 突发流量配置（在正常流量运行过程中触发）
    burst_traffic: BurstTrafficConfig = field(default_factory=BurstTrafficConfig)

@dataclass
class CCAlgorithmConfig:
    """拥塞控制算法配置"""
    name: str = "dcqcn"  # 算法名称：'dcqcn' | 'swift' | 'timely' | 'rocc' | 'aimd'
    # RoCC算法配置（仅当name='rocc'时有效）
    rocc_enabled: bool = False  # 是否启用RoCC CP（拥塞点控制）
    rocc_cp_period_us: float = 50.0  # RoCC CP周期（微秒）
    rocc_cp_config: Optional[Dict[str, Any]] = None  # RoCC CP配置参数
    # INT（In-band Network Telemetry）配置（仅当name='rocc'时建议启用）
    int_enabled: bool = False  # 是否启用INT（仅ROCC需要）

@dataclass
class Config:
    sim: SimConfig = field(default_factory=SimConfig)
    topo: TopologyConfig = field(default_factory=TopologyConfig)
    link: LinkConfig = field(default_factory=LinkConfig)
    queue: QueueConfig = field(default_factory=QueueConfig)
    ecn: ECNConfig = field(default_factory=lambda: ECNConfig(mode="off"))
    pfc: PFCConfig = field(default_factory=lambda: PFCConfig(enabled=False))
    routing: RoutingConfig = field(default_factory=RoutingConfig)
    workload: WorkloadConfig = field(default_factory=WorkloadConfig)
    metrics: MetricsConfig = field(default_factory=MetricsConfig)
    cc_algorithm: CCAlgorithmConfig = field(default_factory=CCAlgorithmConfig)  # 拥塞控制算法配置

# --------------------------------- Runner ------------------------------------
@dataclass
class ExperimentRunner:
    cfg: Config

    # 运行态对象
    sim: Optional[Sim] = None
    G: Optional[Any] = None                # NetworkX 图
    route: Optional[RouteTable] = None
    switches: Dict[str, Switch] = field(default_factory=dict)
    hosts: Dict[str, Host] = field(default_factory=dict)
    ports: Dict[Tuple[str, str], Port] = field(default_factory=dict)  # (node, peer) -> Port
    links: List[Link] = field(default_factory=list)
    tg: Optional[TrafficGenerator] = None
    metrics: Optional[MetricsCollector] = None

    # ------------------------------ 生命周期 ------------------------------
    def setup(self) -> None:
        self._build_sim()
        self._build_topology()
        self._build_routing()
        self._build_dataplane()
        self._build_hosts_and_switches()
        self._build_workload()

    def run(self, T_end_us: float) -> Dict[str, Any]:
        assert self.sim is not None
        self.sim.run_until(T_end_us)
        # 虽然已禁用ACK聚合，但保留flush机制作为保险措施
        # 如果将来重新启用ACK聚合，这确保不会丢失ACK
        self._flush_all_acks()
        # 再运行一小段时间，让flush的ACK（如果有）有时间传输和到达
        # 即使禁用了ACK聚合，仍保留这个缓冲时间以确保稳定性
        flush_time_us = T_end_us + 5_000.0  # 额外5ms让ACK传输和到达（ACK聚合已禁用，这个时间应该足够）
        self.sim.run_until(flush_time_us)
        return self._collect_results()
    
    def _flush_all_acks(self) -> None:
        """Flush所有主机的ACK聚合缓冲区，确保所有待发送的ACK都被发送。"""
        total_flushed = 0
        total_pending = 0
        for host in self.hosts.values():
            if hasattr(host, '_ack_aggregator') and host._ack_aggregator is not None:
                # 统计待发送的ACK数量
                pending_count = len(host._ack_aggregator._pending) if hasattr(host._ack_aggregator, '_pending') else 0
                total_pending += pending_count
                # flush所有待发送的ACK
                acks = host._ack_aggregator.flush_all()
                # 发送所有flush的ACK
                for ack in acks:
                    if ack is not None:
                        # 设置源地址
                        ack.src_id = host.host_id
                        # ACK使用高优先级（0）
                        ack.prio = 0
                        # 选择回程路径
                        if ack.dst_id and hasattr(host, 'route') and host.route:
                            path = host.route.choose_path(host.host_id, ack.dst_id, flow_id=ack.flow_id)
                            ack.path = path
                        # 发送ACK
                        if host.port.enqueue(ack, prio=ack.prio):
                            total_flushed += 1
                        # 如果队列满，记录警告（但不阻塞，因为这是flush操作）
        # 调试信息：记录flush的ACK数量
        # print(f"[DEBUG] Flush ACKs: {total_pending} pending flows, {total_flushed} ACKs flushed")

    def teardown(self) -> None:
        if self.sim:
            # 可选：清理事件队列
            self.sim.clear()

    # ------------------------------ 子步骤 ------------------------------
    def _build_sim(self) -> None:
        self.sim = Sim(tick_step_us=self.cfg.sim.tick_step_us, seed=self.cfg.sim.seed)
        # 初始化 MetricsCollector
        self.metrics = MetricsCollector(cfg=self.cfg.metrics)

    def _build_topology(self) -> None:
        if self.cfg.topo.kind == 'fattree':
            topo = build_fat_tree(self.cfg.topo.k)
            self.G = topo["graph"]
        elif self.cfg.topo.kind == 'clos':
            topo = build_clos(
                num_leaves=self.cfg.topo.num_leaves,
                num_spines=self.cfg.topo.num_spines,
                hosts_per_leaf=self.cfg.topo.hosts_per_leaf
            )
            self.G = topo["graph"]
        else:
            raise ValueError(f"Unsupported topology kind: {self.cfg.topo.kind}. Supported: 'fattree', 'clos'")

    def _build_routing(self) -> None:
        assert self.G is not None
        rc = self.cfg.routing
        self.route = RouteTable(self.G, mode=rc.mode, k_ecmp=rc.k_ecmp, ksp_k=rc.ksp_k, weight=rc.weight, seed=rc.seed)
        print(f"      正在构建路由表（预计算所有host->host路径）...")
        self.route.build()  # host->host 全部 ECMP 预计算
        print(f"      ✓ 路由表构建完成")

    def _build_dataplane(self) -> None:
        assert self.sim is not None and self.G is not None
        qc, ecn, pfc = self.cfg.queue, self.cfg.ecn, self.cfg.pfc
        # 为每条边创建一条 Link 和两端 Port（传入 metrics 实例）
        for u, v in self.G.edges():
            link = Link(link_bps=self.cfg.link.link_bps, prop_us=self.cfg.link.prop_us)
            pu = Port(self.sim, node_id=str(u), peer_id=str(v), link=None, qcfg=qc, ecn=ecn, pfc=pfc, metrics=self.metrics)
            pv = Port(self.sim, node_id=str(v), peer_id=str(u), link=None, qcfg=qc, ecn=ecn, pfc=pfc, metrics=self.metrics)
            link.attach(pu, pv)
            # 记录队列容量（用于计算利用率）
            if self.metrics:
                for prio in range(qc.prio_levels):
                    port_id_u = (str(u), str(v), prio)
                    port_id_v = (str(v), str(u), prio)
                    self.metrics.record_queue_capacity(port_id_u, qc.capacity_B)
                    self.metrics.record_queue_capacity(port_id_v, qc.capacity_B)
            self.links.append(link)
            self.ports[(str(u), str(v))] = pu
            self.ports[(str(v), str(u))] = pv

    def _build_hosts_and_switches(self) -> None:
        assert self.route is not None
        assert self.G is not None
        assert self.sim is not None
        # 交换机：csw/asw/esw 前缀（Fat-Tree）或 spine/leaf 前缀（Clos）
        for n in self.G.nodes():
            nid = str(n)
            # Fat-Tree: csw/asw/esw 前缀
            # Clos: spine/leaf 前缀
            if nid.startswith(('csw', 'asw', 'esw', 'spine', 'leaf')):
                # 配置INT和RoCC（根据算法配置）
                cc_alg = self.cfg.cc_algorithm
                int_enabled = cc_alg.int_enabled and cc_alg.name.lower() == "rocc"
                rocc_enabled = cc_alg.rocc_enabled and cc_alg.name.lower() == "rocc"
                
                sw = Switch(switch_id=nid, route=self.route, 
                           int_enabled=int_enabled, rocc_enabled=rocc_enabled, sim=self.sim)
                self.switches[nid] = sw
                
                # 如果启用RoCC，为每个端口创建RoCC CP
                if rocc_enabled:
                    rocc_cp_config = cc_alg.rocc_cp_config or {
                        "T_us": cc_alg.rocc_cp_period_us,
                        "Qref_B": 128 * 1024,
                        "alpha": 0.5,
                        "beta": 0.25,
                        "Fmin_bps": 10e9,
                        "Fmax_bps": 100e9,
                        "Qmax_B": 512 * 1024,
                        "Qmid_B": 128 * 1024,
                        "fanout": 8
                    }
                    # 为每个端口创建RoCC CP（在add_port时创建）
                    pass  # 将在add_port后创建CP
        # 给交换机安装端口（让端口的到达回调指向 switch.on_arrive）
        for (node, peer), port in self.ports.items():
            if node in self.switches:
                sw = self.switches[node]
                sw.add_port(peer, port)
                # 如果启用RoCC，为这个端口创建RoCC CP
                if sw.rocc_enabled:
                    cc_alg = self.cfg.cc_algorithm
                    rocc_cp_config = cc_alg.rocc_cp_config or {
                        "T_us": cc_alg.rocc_cp_period_us,
                        "Qref_B": 128 * 1024,
                        "alpha": 0.5,
                        "beta": 0.25,
                        "Fmin_bps": 10e9,
                        "Fmax_bps": 100e9,
                        "Qmax_B": 512 * 1024,
                        "Qmid_B": 128 * 1024,
                        "fanout": 8
                    }
                    cp_id = f"{sw.switch_id}:{peer}"
                    cp = RoCCCongestionPoint(
                        cp_id=cp_id,
                        port=port,  #type: ignore
                        T_us=rocc_cp_config.get("T_us", cc_alg.rocc_cp_period_us),
                        Qref_B=rocc_cp_config.get("Qref_B", 128 * 1024),
                        alpha=rocc_cp_config.get("alpha", 0.5),
                        beta=rocc_cp_config.get("beta", 0.25),
                        Fmin_bps=rocc_cp_config.get("Fmin_bps", 10e9),
                        Fmax_bps=rocc_cp_config.get("Fmax_bps", 100e9),
                        Qmax_B=rocc_cp_config.get("Qmax_B", 512 * 1024),
                        Qmid_B=rocc_cp_config.get("Qmid_B", 128 * 1024),
                        fanout=rocc_cp_config.get("fanout", 8)
                    )
                    sw.rocc_cps[peer] = cp
        
        # 如果启用RoCC，为所有交换机调度RoCC CP tick
        cc_alg = self.cfg.cc_algorithm
        if cc_alg.rocc_enabled and cc_alg.name.lower() == "rocc":
            period_us = cc_alg.rocc_cp_period_us
            for sw in self.switches.values():
                if sw.rocc_enabled and self.sim:
                    def _rocc_tick_wrapper(sw=sw):
                        sw._rocc_tick_all()
                        # 调度下一次tick
                        if self.sim:
                            self.sim.schedule_after(period_us, _rocc_tick_wrapper)
                    # 首次调度
                    self.sim.schedule_after(period_us, _rocc_tick_wrapper)
        # 主机：srv 前缀（度应为 1）
        for n in self.G.nodes():
            nid = str(n)
            if nid.startswith('srv'):
                # 找到它的唯一邻居（ToR）
                neighs = [str(x) for x in self.G.neighbors(n)]
                assert len(neighs) >= 1, f"Host {nid} has no neighbor"
                peer = neighs[0]
                hport = self.ports[(nid, peer)]
                # 创建主机（禁用ACK聚合，确保ACK立即发送，避免长时间仿真时的问题）
                # 对于长时间运行的实验，ACK聚合带来的收益有限，稳定性更重要
                # 创建算法工厂（使用配置的算法）
                def alg_factory(name: Optional[str]) -> Any:
                    return default_alg_factory(name, cc_config=self.cfg.cc_algorithm)
                host = Host(sim=self.sim, host_id=nid, port=hport, route=self.route, 
                           alg_factory=alg_factory, metrics=self.metrics,
                           ack_aggregate_enabled=False)  # 禁用ACK聚合，立即发送ACK
                self.hosts[nid] = host
                # 主机收到帧 → Host.on_rx
                hport.on_local_arrive = lambda frm, p, H=host: H.on_rx(frm)

    def _build_workload(self) -> None:
        assert self.sim is not None
        wl = self.cfg.workload
        
        # 1) 把 WorkloadConfig 里列出来的 items 先转成 FlowSpec 列表
        items: List[FlowSpec] = [FlowSpec(src=it.src, dst=it.dst, size_B=it.size_B, prio=it.prio, alg=it.alg, start_us=it.start_us)
                                for it in wl.items]

        # 2) 构造 TrafficGenerator（注意：仅依赖 sim 和 hosts；时间单位=微秒）
        self.tg = TrafficGenerator(sim=self.sim, hosts=self.hosts, seed=self.cfg.routing.seed)

        # 3) 根据scenario配置选择基础场景（正常流量）
        if wl.scenario is None:
            # 场景为None时，使用手动配置的items和auto_pair_n（向后兼容）
            if wl.auto_pair_n > 0:
                import random
                rng = random.Random(1234)
                hosts = [h for h in self.hosts.keys()]
                for _ in range(wl.auto_pair_n):
                    s, d = rng.sample(hosts, 2)
                    items.append(FlowSpec(src=s, dst=d, size_B=wl.auto_size_B, prio=0, alg=wl.auto_alg, start_us=wl.auto_start_us))
        elif wl.scenario.lower() == "poisson":
            # Poisson场景：随机点对点流（正常流量）
            size_sampler_cfg = wl.poisson_size_sampler or {"type": "bimodal", "p": 0.8, "small_B": 1500, "large_B": 64*1024}
            size_sampler = self.tg.build_size_sampler(size_sampler_cfg)
            # 使用workload配置的算法，如果没有配置则使用cc_algorithm.name
            alg_value = wl.auto_alg or self.cfg.cc_algorithm.name
            alg_sampler = lambda: alg_value
            poisson_specs = self.tg.poisson(
                arrival_rate_hz=wl.poisson_arrival_rate_hz,
                duration_us=wl.poisson_duration_us,
                srcs=list(self.hosts.keys()),
                dsts=list(self.hosts.keys()),
                size_sampler=size_sampler,
                alg_sampler=alg_sampler,
                start_offset_us=0.0
            )
            items.extend(poisson_specs)
        elif wl.scenario.lower() == "alltoall":
            # All-to-all场景：一次性突发事件，每个主机向所有其他主机发送一条流
            hosts = list(self.hosts.keys())
            if len(hosts) >= 2:
                # 使用workload配置的算法，如果没有配置则使用cc_algorithm.name
                alg = wl.alltoall_alg or self.cfg.cc_algorithm.name
                assert self.tg is not None
                # 调用TrafficGenerator生成All-to-all流量（一次性突发事件）
                # 如果流数很多，让启动时间稍微分散，避免所有流同时启动导致事件队列爆炸
                # 例如：2256条流，分散在100微秒内，平均每条流间隔约0.044微秒
                num_flows = len(hosts) * (len(hosts) - 1)
                spread_us = 100.0 if num_flows > 1000 else 0.0  # 流数>1000时，分散在100微秒内
                alltoall_specs = self.tg.all_to_all(
                    hosts=hosts,
                    size_B=wl.alltoall_size_B,
                    prio=0,
                    alg=alg,
                    start_us=wl.alltoall_start_us,
                    spread_us=spread_us
                )
                items.extend(alltoall_specs)
        elif wl.scenario.lower() == "incast":
            # Incast场景：一次性突发事件，多个发送者向同一个接收者发送
            hosts = list(self.hosts.keys())
            if len(hosts) >= 2:
                # 选择目标主机（如果指定则使用，否则随机选择）
                assert self.tg is not None
                if wl.incast_dst and wl.incast_dst in hosts:
                    dst = wl.incast_dst
                else:
                    dst = self.tg.rng.choice(hosts)
                
                # 确保有足够的发送者（至少需要n_send+1个主机）
                n_send = min(wl.incast_n_send, len(hosts) - 1)
                if n_send > 0:
                    # 使用workload配置的算法，如果没有配置则使用cc_algorithm.name
                    alg = wl.incast_alg or self.cfg.cc_algorithm.name
                    # 调用TrafficGenerator生成Incast流量（一次性突发事件）
                    incast_specs = self.tg.batch_incast(
                        n_send=n_send,
                        dst=dst,
                        size_B=wl.incast_size_B,
                        src_pool=hosts,
                        prio=0,
                        alg=alg,
                        start_us=wl.incast_start_us
                    )
                    items.extend(incast_specs)
        else:
            raise ValueError(f"未知的场景类型: {wl.scenario}，支持的类型: 'poisson', 'alltoall', 'incast', None")

        # 4) 启动基础场景的流量（TrafficGenerator 会负责 schedule_at）
        # 传递metrics给Flow，用于记录指标
        print(f"    - 准备启动 {len(items):,} 条流...")
        started_flows = self.tg.start_all(items, metrics=self.metrics)
        print(f"    - 已立即启动 {len(started_flows):,} 条流（start_us <= now）")
        print(f"    - 已调度 {len(self.tg.scheduled_specs):,} 条流规格")
        
        # 5) 如果启用了突发流量，在指定时间触发
        if wl.burst_traffic.enabled:
            self._schedule_burst_traffic(wl.burst_traffic)
    
    def _schedule_burst_traffic(self, burst_cfg: BurstTrafficConfig) -> None:
        """在指定时间触发突发流量（all-to-all 或 incast）。
        
        使用 sim.py 中的 schedule_burst_traffic 离散事件调度函数。
        """
        assert self.sim is not None and self.tg is not None
        hosts = list(self.hosts.keys())
        
        if len(hosts) < 2:
            return  # 主机数不足，跳过
        
        # 获取算法（优先使用突发流量配置的算法，否则使用主配置的算法）
        default_alg = self.cfg.cc_algorithm.name
        
        def _trigger_burst():
            """触发突发流量的回调函数（离散事件处理器）"""
            assert self.tg is not None and self.sim is not None
            
            if burst_cfg.type.lower() == "alltoall":
                # All-to-all 突发流量
                alg = burst_cfg.alltoall_alg or default_alg
                alltoall_specs = self.tg.all_to_all(
                    hosts=hosts,
                    size_B=burst_cfg.alltoall_size_B,
                    prio=0,
                    alg=alg,
                    start_us=self.sim.now  # 立即启动
                )
                self.tg.start_all(alltoall_specs, metrics=self.metrics)
                
            elif burst_cfg.type.lower() == "incast":
                # Incast 突发流量
                alg = burst_cfg.incast_alg or default_alg
                # 选择目标主机
                if burst_cfg.incast_dst and burst_cfg.incast_dst in hosts:
                    dst = burst_cfg.incast_dst
                else:
                    dst = self.tg.rng.choice(hosts)
                
                n_send = min(burst_cfg.incast_n_send, len(hosts) - 1)
                if n_send > 0:
                    incast_specs = self.tg.batch_incast(
                        n_send=n_send,
                        dst=dst,
                        size_B=burst_cfg.incast_size_B,
                        src_pool=hosts,
                        prio=0,
                        alg=alg,
                        start_us=self.sim.now  # 立即启动
                    )
                    self.tg.start_all(incast_specs, metrics=self.metrics)
        
        # 使用 sim.py 中的离散事件调度函数
        schedule_burst_traffic(
            sim=self.sim,
            trigger_time_us=burst_cfg.trigger_time_us,
            burst_handler=_trigger_burst,
            name="burst_traffic"
        )


    # ------------------------------ 结果收集 ------------------------------
    def _collect_results(self) -> Dict[str, Any]:
        # 极简结果：每台主机的 flow 进度、交换机统计
        flows = []
        for hid, H in self.hosts.items():
            for fid, f in H.flows.items():
                # 计算流的吞吐量（如果完成的话）
                throughput_Mbps = 0.0
                if f.done and self.sim and self.sim.now > 0:
                    # 这里简化计算：假设流在启动后完成
                    # 实际应用中可以从Flow对象获取更精确的开始和完成时间
                    flow_time_s = self.sim.now / 1_000_000.0  # 转换为秒
                    if flow_time_s > 0:
                        throughput_bps = (f.acked_B * 8) / flow_time_s
                        throughput_Mbps = throughput_bps / 1e6
                
                # 计算FCT（如果流已完成）
                fct_us = 0.0
                if f.done and f.finish_time_us > 0 and f.start_time_us > 0:
                    fct_us = f.finish_time_us - f.start_time_us
                
                # 获取路径信息（如果有）
                path_str = "N/A"
                if f.path:
                    path_str = "->".join(str(p) for p in f.path)
                
                flows.append({
                    "host": hid,
                    "flow_id": str(fid),
                    "src": f.src_id,
                    "dst": f.dst_id,
                    "path": path_str,  # 路径信息
                    "sent_B": f.sent_B,
                    "acked_B": f.acked_B,
                    "total_B": f.total_B,
                    "done": f.done,
                    "progress_pct": (f.acked_B / max(1, f.total_B) * 100) if f.total_B > 0 else 0.0,
                    "throughput_Mbps": throughput_Mbps,
                    "fct_us": fct_us,
                    "fct_ms": fct_us / 1000.0,
                    "ce_marks": f.ce_marks,  # ECN标记数
                    "convergence_time_us": f.convergence_time_us if f.convergence_time_us is not None else None,
                    "convergence_time_ms": (f.convergence_time_us / 1000.0) if f.convergence_time_us is not None else None,
                })
        sw_stats = {sid: dict(sw.stats) for sid, sw in self.switches.items()}
        # 添加 Metrics 摘要
        metrics_summary = self.metrics.summary() if self.metrics else {}
        
        # 计算网络级别的汇总统计
        total_flows = len(flows)
        completed_flows = sum(1 for f in flows if f["done"])
        total_tx = sum(sw.get("tx", 0) for sw in sw_stats.values())
        total_rx = sum(sw.get("rx", 0) for sw in sw_stats.values())
        total_drops = sum(sw.get("drops", 0) for sw in sw_stats.values())
        packet_loss_rate = (total_drops / max(1, total_rx)) * 100.0 if total_rx > 0 else 0.0
        
        network_summary = {
            "total_flows": total_flows,
            "completed_flows": completed_flows,
            "completion_rate": (completed_flows / max(1, total_flows) * 100.0) if total_flows > 0 else 0.0,
            "total_tx_packets": total_tx,
            "total_rx_packets": total_rx,
            "total_drops": total_drops,
            "packet_loss_rate_percent": packet_loss_rate,
            "sim_time_us": self.sim.now if self.sim else 0.0,
        }
        
        return {"flows": flows, "switches": sw_stats, "metrics": metrics_summary, "network_summary": network_summary}
    
    def export_metrics(self, out_dir: Optional[str] = None) -> Dict[str, str]:
        """导出 Metrics 数据到文件（CSV/Parquet）"""
        if not self.metrics:
            return {}
        if self.cfg.metrics.export_format == "parquet":
            return self.metrics.export_parquet(out_dir)
        return self.metrics.export_csv(out_dir)


# ---------------------------------- Demo -------------------------------------
if __name__ == "__main__":  # pragma: no cover
    # 生成一个最小可跑示例：K=4，随机 2 条流，每条 64KB，运行 10ms
    cfg = Config()
    cfg.topo.k = 4
    cfg.link.link_bps = 100e9
    cfg.link.prop_us = 2.0
    cfg.queue = QueueConfig(capacity_B=1_048_576, scheduler="DRR", prio_levels=2, drr_quantum_B={0:8192, 1:4096})
    cfg.ecn = ECNConfig(mode="off")
    cfg.pfc = PFCConfig(enabled=False)
    cfg.routing = RoutingConfig(mode='ecmp', k_ecmp=8, seed=2025)
    cfg.workload = WorkloadConfig(auto_pair_n=2, auto_size_B=64*1024, auto_alg="swift", auto_start_us=0.0)

    runner = ExperimentRunner(cfg)
    runner.setup()
    res = runner.run(T_end_us=10_000.0)  # 10ms

    print("Flows:")
    for r in res["flows"]:
        print(r)
    print("\nSwitch stats:")
    for sid, s in res["switches"].items():
        print(sid, s)
