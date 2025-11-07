"""
TrafficGenerator（流量生成器）

统一规范：
- 时间：微秒（*_us）
- 大小：字节（*_B）
- 速率：bps（*_bps）

依赖关系与解耦：
- 需要 Sim：用于调度流的启动（schedule_at/after）。
- 需要 Host：通过 `Host.start_flow(...)` 真正创建与发送流。
- 不直接调用 Routing / Link / Port / Queue / Packet；这些由 Host/Flow 内部使用。
- 不直接调用拓扑构建函数；由外层把 host 映射（host_id -> Host）注入。

功能：
- Poisson 到达流：`poisson(...)`
- Incast 批量：`batch_incast(...)`
- 混合分布尺寸采样器：`build_size_sampler(spec)`（支持 fixed / pareto / lognormal / bimodal / discrete）
- 统一调度：`start_all(specs)`

备注：
- `start_all` 会在 `start_us <= sim.now` 时立刻启动并返回对应 Flow；
  对于未来时间的流，流在触发时会创建并保存在 `started_flows` 字典中。
"""
from __future__ import annotations
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple,TYPE_CHECKING
import math
import random

# 仅类型提示，避免强耦合导入
if TYPE_CHECKING:
    from sim import Sim
    from host_flow import Host 

# ----------------------------------------------------------------------------
# Flow 规格
# ----------------------------------------------------------------------------
@dataclass
class FlowSpec:
    src: str
    dst: str
    size_B: int
    prio: int = 0
    alg: str = "swift"
    start_us: float = 0.0
    flow_id: Optional[Any] = None

# ----------------------------------------------------------------------------
# 生成器主体
# ----------------------------------------------------------------------------
@dataclass
class TrafficGenerator:
    sim: Sim
    hosts: Dict[str, Host]                  # host_id -> Host
    seed: Optional[int] = 2025

    rng: random.Random = field(init=False, repr=False)
    scheduled_specs: List[FlowSpec] = field(default_factory=list)
    started_flows: Dict[Any, Any] = field(default_factory=dict)  # flow_id -> Flow

    def __post_init__(self) -> None:
        self.rng = random.Random(self.seed)

    # ------------------------------ 工具 -----------------------------------
    def _pick_pair(self, srcs: List[str], dsts: List[str]) -> Tuple[str, str]:
        """从 srcs 与 dsts 中抽一对，尽量避免相同（若重合则重抽若干次）。"""
        if not srcs or not dsts:
            raise ValueError("srcs/dsts must be non-empty")
        s = self.rng.choice(srcs)
        d = self.rng.choice(dsts)
        for _ in range(8):
            if s != d:
                return s, d
            s = self.rng.choice(srcs)
            d = self.rng.choice(dsts)
        # 实在避免不了就返回最后一次
        return s, d

    # ------------------------------ 采样器 ---------------------------------
    def build_size_sampler(self, spec: Dict[str, Any]) -> Callable[[], int]:
        """构建报文大小采样器。
        支持：
        - {"type":"fixed", "B": 65536}
        - {"type":"pareto", "xm_B": 1500, "alpha": 1.2, "clip_B": 4*1024*1024}
        - {"type":"lognormal", "mean": 10.0, "sigma": 1.0, "scale_B": 1500}
        - {"type":"bimodal", "p":0.8, "small_B": 1500, "large_B": 64*1024}
        - {"type":"discrete", "weights": [(1500,0.7),(64*1024,0.3)]}
        """
        t = (spec.get("type") or "fixed").lower()
        if t == "fixed":
            B = int(spec.get("B", 1500))
            return lambda: int(B)
        if t == "pareto":
            xm = float(spec.get("xm_B", 1500))
            alpha = float(spec.get("alpha", 1.2))
            clip = int(spec.get("clip_B", 4*1024*1024))
            def _pareto() -> int:
                # X = xm / U^(1/alpha)
                u = max(1e-12, self.rng.random())
                x = xm / (u ** (1.0 / alpha))
                return int(min(x, clip))
            return _pareto
        if t == "lognormal":
            mu = float(spec.get("mean", 10.0))
            sigma = float(spec.get("sigma", 1.0))
            scale = float(spec.get("scale_B", 1500.0))
            def _ln() -> int:
                return int(max(1.0, self.rng.lognormvariate(mu, sigma) * scale))
            return _ln
        if t == "bimodal":
            p = float(spec.get("p", 0.8))
            small = int(spec.get("small_B", 1500))
            large = int(spec.get("large_B", 64*1024))
            def _bi() -> int:
                return small if self.rng.random() < p else large
            return _bi
        if t == "discrete":
            weights = list(spec.get("weights", [(1500, 1.0)]))
            vals, probs = zip(*weights)
            acc = []
            s = 0.0
            for p in probs:
                s += float(p)
                acc.append(s)
            def _disc() -> int:
                u = self.rng.random() * s
                for v, a in zip(vals, acc):
                    if u <= a:
                        return int(v)
                return int(vals[-1])
            return _disc
        raise ValueError(f"unknown size sampler type: {t}")

    # ------------------------------ Poisson 到达 ---------------------------
    def poisson(self,
                arrival_rate_hz: float,
                duration_us: float,
                srcs: List[str],
                dsts: List[str],
                size_sampler: Callable[[], int],
                prio_sampler: Optional[Callable[[], int]] = None,
                alg_sampler: Optional[Callable[[], str]] = None,
                start_offset_us: float = 0.0) -> List[FlowSpec]:
        """在 [start_offset_us, start_offset_us+duration_us) 区间内按泊松到达产生流。
        :param arrival_rate_hz: 每秒到达强度（1/s）。
        :param duration_us: 区间长度（微秒）。
        其余参数为采样器与端点集合。
        返回：生成的 FlowSpec 列表（也同步加入 scheduled_specs）。
        """
        if arrival_rate_hz <= 0:
            return []
        prio_sampler = prio_sampler or (lambda: 0)
        alg_sampler = alg_sampler or (lambda: "swift")
        t = float(start_offset_us)
        end = t + float(duration_us)
        mean_interval_us = 1e6 / float(arrival_rate_hz)
        specs: List[FlowSpec] = []
        while t < end:
            # 指数间隔（单位：us）
            u = max(1e-12, self.rng.random())
            gap_us = -math.log(u) * mean_interval_us
            t += gap_us
            if t >= end:
                break
            s, d = self._pick_pair(srcs, dsts)
            size_B = int(size_sampler())
            pr = int(prio_sampler())
            alg = str(alg_sampler())
            # 为每条流生成唯一的flow_id，避免重复导致FCT记录丢失
            # 使用(src, dst, start_time, size)的组合确保唯一性
            flow_id = (s, d, int(t * 1000), size_B, len(specs))  # 添加size和索引确保唯一
            spec = FlowSpec(src=s, dst=d, size_B=size_B, prio=pr, alg=alg, start_us=t, flow_id=flow_id)
            specs.append(spec)
        self.scheduled_specs.extend(specs)
        return specs

    # ------------------------------ Incast --------------------------------
    def batch_incast(self,
                     n_send: int,
                     dst: str,
                     size_B: int,
                     src_pool: List[str],
                     prio: int = 0,
                     alg: str = "swift",
                     start_us: float = 0.0) -> List[FlowSpec]:
        """在同一时刻启动 n_send 个发送者对同一个接收者的 incast。"""
        if dst not in self.hosts:
            raise KeyError(f"unknown dst host: {dst}")
        if n_send <= 0:
            return []
        pool = list(src_pool)
        self.rng.shuffle(pool)
        picked = [h for h in pool if h != dst][:n_send]
        # 为每条流生成唯一的flow_id，使用索引确保唯一性
        specs = [FlowSpec(src=s, dst=dst, size_B=size_B, prio=prio, alg=alg, start_us=start_us,
                         flow_id=(s, dst, int(start_us * 1000), size_B, i)) 
                for i, s in enumerate(picked)]
        self.scheduled_specs.extend(specs)
        return specs

    # ------------------------------ All-to-All ------------------------------
    def all_to_all(self,
                   hosts: List[str],
                   size_B: int,
                   prio: int = 0,
                   alg: str = "swift",
                   start_us: float = 0.0,
                   spread_us: float = 0.0) -> List[FlowSpec]:
        """生成All-to-all流量模式：每个主机向所有其他主机发送一条流。
        
        :param hosts: 主机列表
        :param size_B: 每条流的大小（字节）
        :param prio: 优先级
        :param alg: 拥塞控制算法
        :param start_us: 基础启动时间（微秒）
        :param spread_us: 启动时间分散范围（微秒），如果>0，流的启动时间会在[start_us, start_us+spread_us)范围内随机分布
        :return: FlowSpec列表
        """
        if len(hosts) < 2:
            return []
        specs: List[FlowSpec] = []
        flow_idx = 0
        for src in hosts:
            for dst in hosts:
                if src != dst:
                    # 如果spread_us > 0，在[start_us, start_us+spread_us)范围内随机分布启动时间
                    if spread_us > 0:
                        flow_start_us = start_us + self.rng.uniform(0.0, spread_us)
                    else:
                        flow_start_us = start_us
                    
                    # 为每条流生成唯一的flow_id，使用索引确保唯一性
                    flow_id = (src, dst, int(flow_start_us * 1000), size_B, flow_idx)
                    spec = FlowSpec(
                        src=src,
                        dst=dst,
                        size_B=size_B,
                        prio=prio,
                        alg=alg,
                        start_us=flow_start_us,
                        flow_id=flow_id
                    )
                    specs.append(spec)
                    flow_idx += 1
        self.scheduled_specs.extend(specs)
        return specs

    # ------------------------------ 统一启动 -------------------------------
    def start_all(self, specs: Iterable[FlowSpec], metrics: Optional[Any] = None) -> List[Any]:
        """对一组 FlowSpec 进行调度与启动。
        - 若 spec.start_us <= sim.now：立即调用 Host.start_flow 并返回 Flow；
        - 若 spec.start_us > sim.now：安排 schedule_at，实际 Flow 在触发时创建，保存到 started_flows。
        返回：已"即时"启动的 Flow 列表（未来启动的流不会立即出现在返回列表中）。
        
        :param metrics: 可选的MetricsCollector，传递给Flow用于记录指标
        """
        now = float(self.sim.now)
        started: List[Any] = []
        specs_list = list(specs)  # 转换为列表以便计数
        total_specs = len(specs_list)
        
        # 如果流数很多，显示进度
        if total_specs > 100:
            print(f"      正在处理 {total_specs:,} 条流规格...")
        
        immediate_count = 0
        scheduled_count = 0
        
        for idx, it in enumerate(specs_list):
            # 每处理1000条流显示一次进度
            if total_specs > 1000 and (idx + 1) % 1000 == 0:
                print(f"      已处理 {idx + 1:,}/{total_specs:,} 条流规格...")
            
            H = self.hosts.get(it.src)
            if H is None:
                raise KeyError(f"unknown source host: {it.src}")
            if it.start_us <= now:
                # 立即启动
                f = H.start_flow(dst=it.dst, size_B=it.size_B, prio=it.prio, alg=it.alg, 
                                flow_id=it.flow_id, metrics=metrics)
                self.started_flows[it.flow_id or (it.src, it.dst, len(H.flows))] = f
                started.append(f)
                immediate_count += 1
            else:
                # 调度到未来
                def _starter(H=H, it=it, metrics=metrics):
                    f = H.start_flow(dst=it.dst, size_B=it.size_B, prio=it.prio, alg=it.alg, 
                                    flow_id=it.flow_id, metrics=metrics)
                    self.started_flows[it.flow_id or (it.src, it.dst, len(H.flows))] = f
                self.sim.schedule_at(it.start_us, _starter)
                scheduled_count += 1
        
        if total_specs > 100:
            print(f"      完成：立即启动 {immediate_count:,} 条，调度 {scheduled_count:,} 条")
        
        return started

    # ------------------------------ 便利函数 -------------------------------
    @staticmethod
    def hosts_from_graph(G) -> List[str]:
        """从 NetworkX 图中提取主机 ID 列表（尽量通用）。"""
        hosts: List[str] = []
        try:
            for n in G.nodes:
                data = G.nodes[n]
                role = str(data.get('type') or data.get('role') or '').lower()
                if role == 'host' or str(n).startswith('srv') or (getattr(G, 'degree', {}).get(n, 0) == 1):
                    hosts.append(str(n))
        except Exception:
            # 退化：按名字前缀匹配
            hosts = [str(n) for n in getattr(G, 'nodes', []) if str(n).startswith('srv')]
        return hosts

# ----------------------------------------------------------------------------
# 自检 Demo（独立运行需要提供 Sim 与 Host 的最小桩）
# ----------------------------------------------------------------------------
if __name__ == "__main__":  # pragma: no cover
    # 仅做 API 演示：构造最小桩
    class DummySim:
        def __init__(self): self.now = 0.0
        def schedule_at(self, ts_us, fn, *a, **k): fn(*a, **k)
    class DummyHost:
        def __init__(self, hid): self.hid=hid; self.flows={}
        def start_flow(self, dst, size_B, prio, alg, flow_id=None):
            fid = flow_id or (self.hid, dst, len(self.flows)+1)
            self.flows[fid] = (dst, size_B, prio, alg)
            print(f"start_flow: {fid} -> {dst}, {size_B}B, prio={prio}, alg={alg}")
            return self.flows[fid]
    sim = DummySim()
    hosts = {f"h{i}": DummyHost(f"h{i}") for i in range(4)}
    tg = TrafficGenerator(sim, hosts)  # type: ignore[arg-type]
    size_fn = tg.build_size_sampler({"type":"bimodal", "p":0.7, "small_B":1500, "large_B":64*1024})
    specs = tg.poisson(arrival_rate_hz=1000, duration_us=5000.0, srcs=list(hosts), dsts=list(hosts), size_sampler=size_fn)
    tg.start_all(specs)
    tg.batch_incast(n_send=3, dst="h0", size_B=128*1024, src_pool=list(hosts), prio=0, alg="swift", start_us=0.0)
    tg.start_all(tg.scheduled_specs)
