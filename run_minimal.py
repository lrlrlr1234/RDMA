#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Minimal end-to-end demo that glues together:
- sim.Sim
- fat_tree_network.build_fat_tree
- routing.RouteTable (ECMP)
- packet.Packet
- Link_Port_Queue.(Link/Port/ECNConfig/PFCConfig/QueueConfig)

It builds a k-ary fat-tree (k=4 by default), picks two hosts, computes an ECMP path,
and then wires Link/Port only along that path. A single DATA packet is enqueued at
the source and delivered to the destination with real serialization + propagation.
"""

import os, sys
from typing import Dict, Tuple, Callable

THIS_DIR = os.path.dirname(os.path.abspath(__file__))
if THIS_DIR not in sys.path:
    sys.path.insert(0, THIS_DIR)

# ---- Imports ----
from sim import Sim
from fat_tree_network import build_fat_tree
from routing import RouteTable

# Handle both "Link_Port_Queue.py" and "Link Port Queue.py"
try:
    from Link_Port_Queue import Link, Port, ECNConfig, PFCConfig, QueueConfig
except Exception:
    import importlib.util, importlib.machinery
    alt = os.path.join(THIS_DIR, "Link Port Queue.py")
    if not os.path.exists(alt):
        raise
    loader = importlib.machinery.SourceFileLoader("Link_Port_Queue", alt)
    spec = importlib.util.spec_from_loader("Link_Port_Queue", loader)
    LPQ = importlib.util.module_from_spec(spec)
    loader.exec_module(LPQ)
    Link, Port, ECNConfig, PFCConfig, QueueConfig = LPQ.Link, LPQ.Port, LPQ.ECNConfig, LPQ.PFCConfig, LPQ.QueueConfig

from packet import Packet  # DATA frame

# ---- Utils ----
def is_host(G, n: str) -> bool:
    t = G.nodes[n].get("type", "")
    if t == "host":
        return True
    name = str(n)
    if name.startswith("srv") or name.startswith("h"):
        return True
    # fallback: degree==1
    return G.degree[n] == 1

def pick_two_hosts(G) -> Tuple[str, str]:
    hosts = sorted([n for n in G.nodes if is_host(G, n)])
    if len(hosts) < 2:
        raise RuntimeError("Need at least 2 hosts")
    return hosts[0], hosts[-1]

# Minimal metrics sink
class NullMetrics:
    def record_queue(self, key, bytes_B, ts_us): pass
    def record_pfc(self, key, on, ts_us): pass

# Per-node adapter to forward along a predetermined next-hop
class NodeAdapter:
    def __init__(self, node_id: str, get_next: Callable[[str], str], port_of: Dict[Tuple[str,str], 'Port']):
        self.node_id = node_id
        self._get_next = get_next
        self._port_of = port_of

    def on_local_arrive(self, pkt, ingress_port: 'Port'):
        # If this node is destination, deliver
        if getattr(pkt, "dst_id", None) == self.node_id:
            print(f"[APP] t={ingress_port.sim.now:.3f}us DELIVER to {self.node_id}  "
                  f"(ecn_ce={getattr(pkt,'ecn_ce',False)}, enq={getattr(pkt,'enq_ts_us',None)}, "
                  f"send={getattr(pkt,'send_ts_us',None)}, rx={getattr(pkt,'rx_ts_us',None)})")
            return
        # Otherwise forward to next hop
        nh = self._get_next(self.node_id)
        outp = self._port_of[(self.node_id, nh)]
        outp.enqueue(pkt)  # prio 默认取 pkt.prio

def make_cb(handler: NodeAdapter, bound_port: 'Port'):
    # Robust to both 1-arg and 2-arg callbacks from Port
    def cb(*args):
        # args could be (pkt,) or (pkt, port)
        pkt = args[0]
        ingress = args[1] if len(args) > 1 else bound_port
        return handler.on_local_arrive(pkt, ingress)
    return cb

def main():
    # 1) Build fat-tree topology
    topo = build_fat_tree(k=4)
    G = topo["graph"]

    # 2) Build routing and choose path for one flow
    rt = RouteTable(G, mode="ecmp")
    rt.build()
    s, d = pick_two_hosts(G)
    flow_id = f"{s}->{d}#demo"
    path = rt.choose_path(s, d, flow_id=flow_id)
    print(f"[ROUTE] {s} -> {d} path:", path)

    # 3) Build Sim + data plane only along this path
    sim = Sim(tick_step_us=0.0, seed=7)
    # Default configs: ECN off, PFC off, 2 prio levels, FIFO
    ecn = ECNConfig()        # mode="off"
    pfc = PFCConfig()        # enabled=False
    qcfg = QueueConfig(capacity_B=1_048_576, scheduler="FIFO", prio_levels=2)

    # Create per-edge Links and Ports
    LINK_BPS = 100e9  # 100 Gbps
    PROP_US  = 0.5    # 0.5 µs per hop
    port_of: Dict[Tuple[str,str], Port] = {}
    handler_of: Dict[str, NodeAdapter] = {}

    # Precompute next-hop mapping along the chosen path
    next_hop: Dict[str, str] = {}
    for u, v in zip(path[:-1], path[1:]):
        next_hop[u] = v
    next_hop[d] = d  # sentinel

    # Create handlers for all nodes on path
    for n in path:
        handler_of[n] = NodeAdapter(n, get_next=lambda cur, nh_map=next_hop: nh_map[cur], port_of=port_of)

    # For each hop, build a bidirectional link with two ports;
    # we will forward only in the s->d direction in this demo.
    for u, v in zip(path[:-1], path[1:]):
        metrics = NullMetrics()
        pa = Port(sim, node_id=u, peer_id=v, link=None, qcfg=qcfg, ecn=ecn, pfc=pfc,
                  on_local_arrive=None, metrics=metrics)
        pb = Port(sim, node_id=v, peer_id=u, link=None, qcfg=qcfg, ecn=ecn, pfc=pfc,
                  on_local_arrive=None, metrics=metrics)
        link = Link(link_bps=LINK_BPS, prop_us=PROP_US)
        link.attach(pa, pb)
        # Bind robust callbacks (support 1 or 2 args)
        pa.on_local_arrive = make_cb(handler_of[u], pa)
        pb.on_local_arrive = make_cb(handler_of[v], pb)
        port_of[(u, v)] = pa
        port_of[(v, u)] = pb

    # 4) Kick off a single DATA packet at the source
    def start_flow():
        pkt = Packet(ptype="DATA", size_B=1500, prio=1, flow_id=flow_id, src_id=s, dst_id=d)
        print(f"[APP] t={sim.now:.3f}us SEND from {s} to {d} (size={pkt.size_B}B, prio={pkt.prio})")
        port_of[(s, next_hop[s])].enqueue(pkt)

    sim.schedule_next_tick(start_flow)
    # Run long enough for it to arrive
    sim.run_for(50.0)  # 50 µs is plenty for k=4

    print(f"[SIM] executed={sim.executed}, pending={sim.pending_count()}, now={sim.now:.3f}us")

if __name__ == "__main__":
    main()
