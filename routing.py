"""
Routing / 路由与路径选择（与 Fat-Tree 拓扑、Sim 解耦）

统一参数与单位规范：
- 时间统一使用微秒（*_us）命名；本模块通常无需时间，但流量 flowlet 切换阈值等若出现，也用 us。
- 大小/容量统一使用字节（*_B）。
- 速率统一使用 bps（*_bps）。

设计原则：
- **不依赖 Sim**：路由模块只负责路径计算与选择，不推进时间。
- **不强耦合拓扑实现**：接受一个 NetworkX 图 `nx.Graph` 或任何兼容对象；
  不直接导入 fat_tree_network.py，而是通过传入的图进行工作。
- **ECMP / K-Shortest 皆可**：默认使用 ECMP（所有最短路径）；也支持 K 条最短简单路径（Yen 算法）。
- **源端一次性选路**：源主机在启动流时调用 `choose_path(...)`，把 `path`/`path_id` 写入包头；
  中间交换机转发时仅需根据 `path` 决定下一跳 → 无需再次查表，减少状态依赖。

依赖：networkx（建议 2.8+）。
"""
from __future__ import annotations
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple, TYPE_CHECKING
import hashlib
import random

if TYPE_CHECKING:
    import networkx as nx 
    GraphType = nx.Graph
else:
    GraphType = Any

try:
    import networkx as nx  
except Exception as e:  # pragma: no cover
    nx = None  # 由上层保证提供 networkx

NodeId = Any
FlowId = Any
Path = List[NodeId]

# ---------------------------------------------------------------------------
# 工具函数
# ---------------------------------------------------------------------------

def _sha256_index(key: Any, mod: int) -> int:
    s = str(key).encode()
    h = int(hashlib.sha256(s).hexdigest(), 16)
    return h % max(1, mod)


def _is_host(G, n: NodeId) -> bool:
    """尽量通用的 host 检测：
    1) 节点属性 'type' == 'host' 或 'role' == 'host'
    2) 名称前缀匹配：'h'/'H' 开头（保底）
    3) 叶节点且度为 1（在标准 fat-tree 中 hosts 是叶）
    """
    data = G.nodes[n] if hasattr(G, 'nodes') else {}
    t = (data.get('type') or data.get('role') or '').lower()
    if t == 'host':
        return True
    name = str(n)
    if name[:1] in ('h', 'H'):
        return True
    try:
        return G.degree[n] == 1
    except Exception:
        return False


# ---------------------------------------------------------------------------
# 主路由表
# ---------------------------------------------------------------------------
@dataclass
class RouteTable:
    G: GraphType  # nx.Graph
    mode: str = 'ecmp'            # 'ecmp' | 'ksp'
    k_ecmp: int = 0               # ecmp: 0=全部最短路径；>0 取前 k 条
    ksp_k: int = 8                # k-shortest: 取 k 条最短简单路径
    weight: Optional[str] = None  # None 表示按跳数。否则按边属性名作为权重
    seed: int = 42                # 影响路径顺序/抽样（非选择的一致性哈希）

    # 内部缓存
    _paths: Dict[Tuple[NodeId, NodeId], List[Path]] = field(default_factory=dict, init=False)
    _rng: random.Random = field(default_factory=random.Random, init=False, repr=False)

    def __post_init__(self):
        self._rng.seed(self.seed)
        if nx is None:
            raise RuntimeError("networkx is required by RouteTable")

    # ------------------------- 构建与缓存 -------------------------
    def hosts(self) -> List[NodeId]:
        return [n for n in self.G.nodes if _is_host(self.G, n)]

    def build(self, hosts: Optional[Iterable[NodeId]] = None) -> None:
        assert nx is not None, "networkx is required"
        H = list(hosts) if hosts is not None else self.hosts()
        self._paths.clear()
        for s in H:
            for d in H:
                if s == d:
                    continue
                paths: List[Path]
                if self.mode == 'ecmp':
                    # 所有最短路径（按 hop 或权重）
                    if self.weight is None:
                        all_sp = nx.all_shortest_paths(self.G, s, d)
                    else:
                        # weighted shortest paths：先拿单条最短路长度，再过滤所有简单路径中长度相等者
                        # 注意：networkx 没有 "all weighted equal-length shortest paths" 的直接 API
                        # 这里使用单源最短距离作过滤条件（O(E log V) + 路径生成）
                        L = nx.shortest_path_length(self.G, s, d, weight=self.weight)
                        # 生成简单路径并按 total weight == L 过滤（可能较慢，k 大时改用 ksp）
                        all_sp = (p for p in nx.all_simple_paths(self.G, s, d) if _path_weight(self.G, p, self.weight) == L)
                    paths = list(all_sp)
                    if self.k_ecmp > 0 and len(paths) > self.k_ecmp:
                        self._rng.shuffle(paths)
                        paths = paths[: self.k_ecmp]
                elif self.mode == 'ksp':
                    # 最短简单路径序列（Yen）
                    gen = nx.shortest_simple_paths(self.G, s, d, weight=self.weight)
                    paths = []
                    for i, p in enumerate(gen):
                        paths.append(p)
                        if len(paths) >= max(1, self.ksp_k):
                            break
                else:
                    raise ValueError(f"unknown mode={self.mode}")
                self._paths[(s, d)] = paths

    def invalidate(self, pair: Optional[Tuple[NodeId, NodeId]] = None) -> None:
        if pair is None:
            self._paths.clear()
        else:
            self._paths.pop(pair, None)

    # ------------------------- 选路接口 -------------------------
    def get_paths(self, src: NodeId, dst: NodeId) -> List[Path]:
        p = self._paths.get((src, dst))
        if p is None:
            # 惰性计算：仅对这个 pair 计算
            self.build([src, dst])
            p = self._paths.get((src, dst), [])
        if not p:
            raise KeyError(f"no path for ({src}->{dst})")
        return p

    def choose_path(self,
                    src: NodeId,
                    dst: NodeId,
                    flow_id: Optional[FlowId] = None,
                    path_id: Optional[int] = None) -> Path:
        """返回一条路径，并保持 ECMP 一致性：
        - 指定 `path_id`：直接按索引取（对 flowlet 切换友好）。
        - 否则按 `flow_id` 做一致性哈希；缺省再随机。
        """
        paths = self.get_paths(src, dst)
        if path_id is not None:
            return paths[path_id % len(paths)]
        if flow_id is not None:
            idx = _sha256_index(flow_id, len(paths))
            return paths[idx]
        # 无 flow_id，则随机（可改为 round-robin）
        return paths[self._rng.randrange(len(paths))]

    # ------------------------- 下一跳工具 -------------------------
    @staticmethod
    def next_hop_on_path(curr: NodeId, path: Sequence[NodeId]) -> Optional[NodeId]:
        """给定当前节点和整条路径，取下一跳；若已到达或找不到，返回 None。"""
        try:
            i = path.index(curr)
        except ValueError:
            return None
        return path[i + 1] if i + 1 < len(path) else None

    def build_nexthop_table(self) -> Dict[Tuple[NodeId, NodeId, int], NodeId]:
        """可选：为快速转发预生成 (curr, dst, path_idx) -> next_hop。
        源端需要把 `path_idx` 写入包头（相对本 pair 的索引）。
        注意：path_idx 的意义因 (src,dst) 不同而不同，建议与包头携带完整 path 更稳妥。
        """
        tbl: Dict[Tuple[NodeId, NodeId, int], NodeId] = {}
        for (s, d), plist in self._paths.items():
            for idx, p in enumerate(plist):
                for i in range(len(p) - 1):
                    tbl[(p[i], d, idx)] = p[i + 1]
        return tbl

    # ------------------------- Flowlet 辅助 -------------------------
    @staticmethod
    def should_open_new_flowlet(idle_gap_us: float, threshold_us: float) -> bool:
        return idle_gap_us >= threshold_us

    def pick_new_path_id(self, src: NodeId, dst: NodeId, exclude_idx: Optional[int] = None) -> int:
        paths = self.get_paths(src, dst)
        idxs = list(range(len(paths)))
        if exclude_idx is not None and len(idxs) > 1:
            idxs.remove(exclude_idx)
        return self._rng.choice(idxs)


# ---------------------------------------------------------------------------
# 内部：权重计算
# ---------------------------------------------------------------------------

def _path_weight(G, path: Sequence[NodeId], weight: str) -> float:
    if weight is None:
        return float(len(path) - 1)
    w = 0.0
    for u, v in zip(path[:-1], path[1:]):
        w += G.edges[u, v].get(weight, 1.0)
    return w


# ---------------------------------------------------------------------------
# 自检 / 使用示例（不会依赖 fat_tree_network 或 Sim）
# ---------------------------------------------------------------------------
if __name__ == "__main__":  # pragma: no cover
    if nx is None:
        raise SystemExit("networkx not available")

    # 构造一个极小图：h1-s1-h2
    G = nx.Graph()
    G.add_node('h1', type='host'); G.add_node('h2', type='host')
    G.add_node('s1', type='switch')
    G.add_edge('h1', 's1'); G.add_edge('s1', 'h2')

    rt = RouteTable(G, mode='ecmp')
    rt.build()
    p = rt.choose_path('h1', 'h2', flow_id='f42')
    print('path:', p)
    nh = RouteTable.next_hop_on_path('s1', p)
    print('next-hop@ s1 ->', nh)
