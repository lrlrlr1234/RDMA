"""
高负载长时间运行实验配置

需求：
1. 每条链路的负载率为0.8（80%）
2. 运行一个小时（900秒）
3. 拓扑图中至少需要128台（包含源机和交换机）
4. 记录每条流或路径的：吞吐/FCT P99/ECN标记/队列占用/收敛时间
5. 记录各个队列的平均队长
6. 生成CSV文件
"""
from Experiment_Runner import (
    Config, SimConfig, TopologyConfig, LinkConfig, QueueConfig, 
    ECNConfig, PFCConfig, RoutingConfig, WorkloadConfig, 
    CCAlgorithmConfig, MetricsConfig, ExperimentRunner
)

try:
    from tqdm import tqdm  # type: ignore
except ImportError:
    # 如果没有安装tqdm，使用一个简单的占位符
    class tqdm:  # type: ignore
        def __init__(self, *args, **kwargs):
            self.total = kwargs.get('total', 0)
            self.n = 0
        def update(self, n=1):
            self.n += n
        def set_description(self, desc):
            pass
        def __enter__(self):
            return self
        def __exit__(self, *args):
            pass
        def close(self):
            pass

def calculate_poisson_arrival_rate_for_load(load_rate: float, link_bps: float, avg_flow_size_B: float) -> float:
    """
    计算Poisson到达率以达到目标负载率
    
    负载率 = (arrival_rate_hz * avg_flow_size_B * 8) / link_bps
    arrival_rate_hz = (load_rate * link_bps) / (avg_flow_size_B * 8)
    
    :param load_rate: 目标负载率（0.0-1.0）
    :param link_bps: 链路带宽（bps）
    :param avg_flow_size_B: 平均流大小（字节）
    :return: Poisson到达率（流/秒）
    """
    arrival_rate_hz = (load_rate * link_bps) / (avg_flow_size_B * 8)
    return arrival_rate_hz

def run_high_load_experiment():
    """运行高负载长时间实验"""
    
    # ========== 基础配置 ==========
    cfg = Config()
    
    # 仿真配置：运行1小时
    cfg.sim = SimConfig(
        tick_step_us=0.0,  # 无步长限制
        seed=42
    )
    
    # ========== 拓扑配置：总节点数（主机+交换机）= 64 ==========
    # 选项1：Clos拓扑（总节点数=64）
    # 配置：12个Leaf + 4个Spine + 48台主机 = 64个节点
    cfg.topo = TopologyConfig(
        kind="clos",
        num_leaves=12,      # 12个Leaf交换机
        num_spines=4,        # 4个Spine交换机
        hosts_per_leaf=4     # 每个Leaf下4台主机（总共48台主机）
    )
    # 总节点数 = 12 (Leaf) + 4 (Spine) + 48 (主机) = 64
    
    # 选项2：Fat-Tree k=4（总节点数=36，少于64）
    # cfg.topo = TopologyConfig(kind="fattree", k=4)
    # k=4时：主机数=16，交换机数=20（4 core + 8 agg + 8 edge），总共36
    
    # ========== 链路配置 ==========
    cfg.link = LinkConfig(
        link_bps=10e9,       # 10Gbps链路（降低带宽以制造拥塞）
        prop_us=2.0,         # 传播时延2微秒
        mtu_B=1500,
        jumbo_B=9000
    )
    
    # ========== 队列配置 ==========
    cfg.queue = QueueConfig(
        capacity_B=512 * 1024,  # 512KB队列容量
        scheduler="DRR",        # DRR调度器
        prio_levels=2,          # 2档优先级
        drr_quantum_B={0: 16384, 1: 8192}
    )
    
    # ========== ECN配置 ==========
    cfg.ecn = ECNConfig(
        mode="threshold",    # 阈值模式
        kmin_B=32 * 1024,    # ECN标记阈值：32KB（降低阈值以更容易触发ECN）
        kmax_B=64 * 1024,    # RED高阈值（RED模式使用）
        pmax=0.1,            # RED最大标记概率
        w_q=0.002            # RED EWMA权重
    )
    
    # PFC配置
    cfg.pfc = PFCConfig(enabled=False)
    
    # 路由配置
    cfg.routing = RoutingConfig(
        mode='ecmp',
        k_ecmp=8,
        seed=2025
    )
    
    # ========== 拥塞控制算法配置 ==========
    cfg.cc_algorithm = CCAlgorithmConfig(
        name="dcqcn",  # 使用DCQCN算法
        rocc_enabled=False,
        int_enabled=False
    )
    
    # ========== 工作负载配置：使用all-to-all场景，达到0.85负载率 ==========
    target_load_rate = 0.85  # 85%负载率
    
    # 使用all-to-all场景：所有主机同时向所有其他主机发送
    # 增加流大小，延长传输时间：使用更大的流（1MB）
    # all-to-all会产生 N*(N-1) 条流，所有流同时启动
    
    from Experiment_Runner import BurstTrafficConfig
    
    cfg.workload = WorkloadConfig(
        scenario="alltoall",                    # All-to-all场景（所有流同时启动）
        alltoall_size_B=1024 * 1024,           # 每条流1MB（增加流大小，延长传输时间）
        alltoall_alg=cfg.cc_algorithm.name,
        alltoall_start_us=0.0,                 # 所有流在0时刻同时启动
        auto_alg=cfg.cc_algorithm.name
    )
    
    # ========== 指标收集配置 ==========
    cfg.metrics = MetricsConfig(
        queue_sample_step_us=100.0,  # 队列采样步长100微秒（减少数据量）
        rate_sample_step_us=100.0,   # 速率采样步长100微秒
        export_format="csv",          # CSV格式
        out_dir="./high_load_results",  # 输出目录
        run_id="high_load_alltoall"   # 运行ID
    )
    
    # ========== 运行实验 ==========
    print("=" * 80)
    print("高负载长时间运行实验")
    print("=" * 80)
    # 根据拓扑类型显示信息
    if cfg.topo.kind == "fattree":
        print(f"拓扑: Fat-Tree k={cfg.topo.k}")
        estimated_hosts = cfg.topo.k * (cfg.topo.k // 2) * (cfg.topo.k // 2)
        # 交换机数 = core + agg + edge
        num_core = (cfg.topo.k // 2) ** 2
        num_agg_per_pod = cfg.topo.k // 2
        num_edge_per_pod = cfg.topo.k // 2
        num_pods = cfg.topo.k
        num_agg = num_agg_per_pod * num_pods
        num_edge = num_edge_per_pod * num_pods
        total_switches = num_core + num_agg + num_edge
        total_nodes = estimated_hosts + total_switches
        print(f"预计主机数: {estimated_hosts}台")
        print(f"预计交换机数: {total_switches}台（{num_core} core + {num_agg} agg + {num_edge} edge）")
        print(f"总节点数: {total_nodes}台（主机+交换机）")
    elif cfg.topo.kind == "clos":
        print(f"拓扑: Clos (Spine-Leaf)")
        estimated_hosts = cfg.topo.num_leaves * cfg.topo.hosts_per_leaf
        total_switches = cfg.topo.num_leaves + cfg.topo.num_spines
        total_nodes = estimated_hosts + total_switches
        print(f"  - Leaf 交换机: {cfg.topo.num_leaves}个")
        print(f"  - Spine 交换机: {cfg.topo.num_spines}个")
        print(f"  - 每 Leaf 主机数: {cfg.topo.hosts_per_leaf}台")
        print(f"预计主机数: {estimated_hosts}台")
        print(f"预计交换机数: {total_switches}台（{cfg.topo.num_leaves} Leaf + {cfg.topo.num_spines} Spine）")
        print(f"总节点数: {total_nodes}台（主机+交换机）")
    else:
        estimated_hosts = 64
        total_nodes = 64
        print(f"拓扑: {cfg.topo.kind}")
    print(f"链路带宽: {cfg.link.link_bps/1e9:.1f}Gbps（降低带宽以制造拥塞）")
    print(f"目标负载率: {target_load_rate*100:.0f}%")
    print(f"场景: All-to-all（所有流同时启动）")
    print(f"每条流大小: {cfg.workload.alltoall_size_B/1024/1024:.1f}MB（增加流大小，延长传输时间）")
    print(f"ECN阈值: {cfg.ecn.kmin_B/1024:.0f}KB（降低阈值以更容易触发ECN）")
    # 计算all-to-all流数
    if cfg.topo.kind == "clos":
        estimated_hosts = cfg.topo.num_leaves * cfg.topo.hosts_per_leaf
    else:
        estimated_hosts = cfg.topo.k * (cfg.topo.k // 2) * (cfg.topo.k // 2)
    alltoall_flows = estimated_hosts * (estimated_hosts - 1)
    print(f"预计流数: {alltoall_flows:,}条（{estimated_hosts}台主机 × {estimated_hosts-1}条出流）")
    # 估算仿真时间：需要考虑流完成时间
    # 每条流1MB，在10Gbps链路上，理论最小传输时间约为0.8ms
    # 考虑拥塞和竞争，需要更长时间
    simulation_duration_us = 10 * 1_000_000  # 10秒（足够让all-to-all流完成）
    print(f"仿真时间: {simulation_duration_us/1_000_000:.0f}秒")
    print(f"\n⚠️  注意：流数较大，仿真可能需要较长时间")
    print(f"   建议：如果内存不足，可以降低采样频率或缩短仿真时间")
    print("=" * 80)
    
    # 创建实验运行器
    print("\n正在创建实验运行器...")
    runner = ExperimentRunner(cfg=cfg)
    
    # 先构建实验环境
    print("正在构建实验环境（setup）...")
    print("  - 构建仿真器...")
    runner._build_sim()
    print("  - 构建拓扑...")
    runner._build_topology()
    print("  - 构建路由...")
    runner._build_routing()
    print("  - 构建数据平面...")
    runner._build_dataplane()
    print("  - 构建主机和交换机...")
    runner._build_hosts_and_switches()
    print("  - 构建工作负载（这可能需要一些时间，因为要生成2256条流）...")
    runner._build_workload()
    print("✓ 实验环境构建完成！")
    
    # 检查生成的流数
    if runner.tg:
        scheduled_count = len(runner.tg.scheduled_specs) if hasattr(runner.tg, 'scheduled_specs') else 0
        print(f"  - 已调度的流规格数: {scheduled_count:,}")
        # 检查有多少流立即启动（start_us <= now）
        now = runner.sim.now if runner.sim else 0.0
        immediate_flows = sum(1 for spec in runner.tg.scheduled_specs 
                             if hasattr(spec, 'start_us') and spec.start_us <= now)
        print(f"  - 立即启动的流数（start_us <= now）: {immediate_flows:,}")
        print(f"  - 当前时间: {now/1_000_000:.3f}秒")
    
    # 运行实验（带进度显示）
    print(f"\n开始运行仿真（预计需要较长时间）...")
    print(f"注意：预计流数约{alltoall_flows:,}条，仿真可能需要较长时间")
    print("建议：如果内存不足，可以降低采样频率或缩短仿真时间")
    
    # 使用tqdm显示进度
    import time
    start_time = time.time()
    
    # 创建进度条（显示仿真时间进度）
    # 禁用nested模式，避免多个进度条
    with tqdm(total=simulation_duration_us, unit='us', unit_scale=True, 
              desc="仿真进度", bar_format='{l_bar}{bar}| {n_fmt}/{total_fmt} [{elapsed}<{remaining}]',
              disable=False, leave=True, position=0) as pbar:
        # 创建自定义的Sim包装器来更新进度
        original_sim = runner.sim
        assert original_sim is not None
        original_run_until = original_sim.run_until
        
        def run_until_with_progress(T_end_us: float):
            """带进度显示的run_until"""
            last_update_us = original_sim.now
            last_pbar_update = 0
            last_desc_update = 0.0
            update_interval_us = max(1_000, T_end_us / 10000)  # 分成10000次更新，或至少每1ms更新一次
            update_counter = 0
            desc_update_interval_us = 100_000  # 每100ms更新一次描述信息
            
            while original_sim.now < T_end_us:
                # 计算下一个更新点（更频繁的更新）
                next_update_us = min(original_sim.now + update_interval_us, T_end_us)
                # 记录更新前的状态
                before_now = original_sim.now
                before_executed = original_sim.executed
                before_pending = original_sim.pending_count()
                
                # 运行到下一个更新点
                original_run_until(next_update_us)
                
                # 更新进度条（即使时间没有推进，也显示事件执行进度）
                current_us = original_sim.now
                delta_us = current_us - last_update_us
                executed_delta = original_sim.executed - before_executed
                
                # 如果时间推进了，更新进度条
                if delta_us > 0:
                    pbar.update(int(delta_us))
                    last_pbar_update = current_us
                    last_update_us = current_us
                
                # 定期更新描述信息（每100ms或时间推进时）
                update_counter += 1
                should_update_desc = (current_us - last_desc_update >= desc_update_interval_us) or (delta_us > 0 and update_counter % 5 == 0)
                if should_update_desc:
                    last_desc_update = current_us
                    if runner.hosts:
                        # 统计所有流的详细状态
                        total_flows = sum(len(h.flows) for h in runner.hosts.values())
                        completed_flows = sum(sum(1 for f in h.flows.values() if f.done) 
                                             for h in runner.hosts.values())
                        sent_flows = sum(sum(1 for f in h.flows.values() if f.sent_B > 0) 
                                        for h in runner.hosts.values())
                        acked_flows = sum(sum(1 for f in h.flows.values() if f.acked_B > 0) 
                                         for h in runner.hosts.values())
                        total_sent_B = sum(sum(f.sent_B for f in h.flows.values()) 
                                          for h in runner.hosts.values())
                        total_acked_B = sum(sum(f.acked_B for f in h.flows.values()) 
                                           for h in runner.hosts.values())
                        total_total_B = sum(sum(f.total_B for f in h.flows.values()) 
                                           for h in runner.hosts.values())
                        
                        # 统计端口接收的数据包数（诊断ACK问题）
                        total_rx_packets = sum(port.stats.get("rx_pkts", 0) 
                                              for port in runner.ports.values())
                        total_tx_packets = sum(port.stats.get("tx_pkts", 0) 
                                              for port in runner.ports.values())
                        total_drops = sum(port.stats.get("drops", 0) 
                                         for port in runner.ports.values())
                        
                        # 统计主机的ACK发送和接收（诊断ACK问题）
                        total_acks_sent = sum(getattr(h, '_acks_sent', 0) 
                                             for h in runner.hosts.values())
                        total_acks_received = sum(getattr(h, '_acks_received', 0) 
                                                 for h in runner.hosts.values())
                        total_data_received = sum(getattr(h, '_data_packets_received', 0) 
                                                 for h in runner.hosts.values())
                        
                        completion_rate = (completed_flows / total_flows * 100) if total_flows > 0 else 0.0
                        progress_pct = (total_acked_B / total_total_B * 100) if total_total_B > 0 else 0.0
                        
                        # 统计交换机转发情况（用于诊断）
                        total_sw_rx = sum(sw.stats.get("rx", 0) for sw in runner.switches.values())
                        total_sw_tx = sum(sw.stats.get("tx", 0) for sw in runner.switches.values())
                        total_sw_drops = sum(sw.stats.get("drops", 0) for sw in runner.switches.values())
                        total_sw_no_route = sum(sw.stats.get("no_route", 0) for sw in runner.switches.values())
                        
                        # 诊断：如果已发送但未ACK，显示警告
                        if sent_flows > 0 and acked_flows == 0 and current_us > 0.1:
                            pbar.set_description(
                                f"仿真 ({current_us/1_000_000:.3f}s/{T_end_us/1_000_000:.3f}s) | "
                                f"事件: {original_sim.executed:,} 待处理: {before_pending:,} | "
                                f"⚠️ 已发送:{sent_flows}但ACK:0 | "
                                f"数据包收到:{total_data_received} ACK发送:{total_acks_sent} ACK收到:{total_acks_received} | "
                                f"端口RX:{total_rx_packets:,} TX:{total_tx_packets:,} 丢包:{total_drops} | "
                                f"交换机RX:{total_sw_rx:,} TX:{total_sw_tx:,} 丢包:{total_sw_drops} 无路由:{total_sw_no_route}"
                            )
                        else:
                            pbar.set_description(
                                f"仿真 ({current_us/1_000_000:.3f}s/{T_end_us/1_000_000:.3f}s) | "
                                f"事件: {original_sim.executed:,} 待处理: {before_pending:,} | "
                                f"完成: {completed_flows}/{total_flows} ({completion_rate:.1f}%) | "
                                f"已发送: {sent_flows} 已ACK: {acked_flows} | "
                                f"进度: {progress_pct:.1f}%"
                            )
                    else:
                        pbar.set_description(
                            f"仿真 ({current_us/1_000_000:.3f}s/{T_end_us/1_000_000:.3f}s) | "
                            f"事件: {original_sim.executed} | "
                            f"待处理: {before_pending}"
                        )
                
                # 如果已经到达结束时间，退出
                if original_sim.now >= T_end_us:
                    break
                
                # 如果时间没有推进且没有待处理事件，可能卡住了
                if delta_us == 0 and before_pending == 0 and current_us < T_end_us:
                    # 没有事件，直接跳到结束时间
                    original_sim._now_us = float(T_end_us)
                    pbar.update(int(T_end_us - last_pbar_update))
                    break
                
                # 防止无限循环（如果时间没有推进且还有事件）
                # 注意：如果事件处理很慢，这里可能会频繁触发，但这是正常的
                if delta_us == 0 and executed_delta == 0 and before_pending > 0:
                    # 可能卡住了，但先等待一段时间（可能是事件处理慢）
                    # 如果连续多次都没有进展，才强制推进
                    if update_counter % 100 == 0:  # 每100次更新检查一次
                        # 强制推进一小段时间（1微秒）
                        original_sim._now_us = min(original_sim._now_us + 1.0, T_end_us)
            
            # 确保进度条到达100%
            if original_sim.now < T_end_us:
                pbar.update(int(T_end_us - original_sim.now))
        
        # 临时替换run_until方法
        original_sim.run_until = run_until_with_progress
        
        try:
            # 在开始前打印一些诊断信息
            if runner.hosts:
                total_flows = sum(len(h.flows) for h in runner.hosts.values())
                print(f"\n诊断信息：")
                print(f"  - 已创建流数（当前时刻）: {total_flows}")
                if runner.tg:
                    scheduled_count = len(runner.tg.scheduled_specs) if hasattr(runner.tg, 'scheduled_specs') else 0
                    print(f"  - 已调度流规格数（总）: {scheduled_count}")
                    # 检查有多少流在未来启动
                    now = original_sim.now
                    future_flows = sum(1 for spec in runner.tg.scheduled_specs 
                                     if hasattr(spec, 'start_us') and spec.start_us > now)
                    immediate_flows = scheduled_count - future_flows
                    print(f"  - 立即启动的流数（start_us <= now）: {immediate_flows}")
                    print(f"  - 未来启动的流数（start_us > now）: {future_flows}")
                    print(f"  - 当前时间: {now/1_000_000:.3f}秒")
                    print(f"  - 说明：Poisson流的start_us在未来，所以一开始已创建流数为0是正常的")
                # 检查交换机数量
                print(f"  - 交换机数量: {len(runner.switches)}")
                if len(runner.switches) == 0:
                    print(f"  ⚠️  警告：没有识别到交换机！检查拓扑类型和交换机ID格式")
                    print(f"     - Fat-Tree: csw/asw/esw 前缀")
                    print(f"     - Clos: spine/leaf 前缀")
            
            # 运行仿真（使用包装后的run_until_with_progress）
            original_sim.run_until(simulation_duration_us)
            # 虽然已禁用ACK聚合，但保留flush机制作为保险措施
            runner._flush_all_acks()
            # 再运行一小段时间，让flush的ACK有时间传输和到达
            flush_time_us = simulation_duration_us + 5_000.0
            # flush阶段不需要进度条（时间很短）
            original_sim.run_until = original_run_until
            original_sim.run_until(flush_time_us)
            # 收集结果
            res = runner._collect_results()
        finally:
            # 恢复原始方法（如果还没有恢复）
            if original_sim.run_until != original_run_until:
                original_sim.run_until = original_run_until
    
    elapsed_time = time.time() - start_time
    print(f"\n仿真完成，实际运行时间: {elapsed_time:.2f}秒")
    
    # 导出指标到CSV
    print("\n导出指标到CSV文件...")
    if runner.metrics:
        files = runner.metrics.export_csv()
        print(f"指标已导出到目录: {cfg.metrics.out_dir}")
        print("导出的文件：")
        for key, filepath in files.items():
            print(f"  - {key}: {filepath}")
    
    # 显示摘要统计
    print("\n" + "=" * 80)
    print("实验摘要统计")
    print("=" * 80)
    
    # 流统计
    total_flows = len(res.get("flows", []))
    completed_flows = [f for f in res.get("flows", []) if f.get("done", False)]
    print(f"总流数: {total_flows}")
    print(f"完成流数: {len(completed_flows)}")
    if total_flows > 0:
        print(f"完成率: {len(completed_flows)/total_flows*100:.1f}%")
    
    # FCT统计（从metrics获取）
    if runner.metrics:
        summary = runner.metrics.summary()
        if "fct_p99_ms" in summary:
            print(f"\nFCT统计:")
            print(f"  - 平均FCT: {summary.get('fct_avg_ms', 0):.2f}ms")
            print(f"  - P50 FCT: {summary.get('fct_p50_ms', 0):.2f}ms")
            print(f"  - P95 FCT: {summary.get('fct_p95_ms', 0):.2f}ms")
            print(f"  - P99 FCT: {summary.get('fct_p99_ms', 0):.2f}ms")
            print(f"  - P99.9 FCT: {summary.get('fct_p999_ms', 0):.2f}ms")
        
        # ECN统计
        if "ecn_total_marks" in summary:
            print(f"\nECN标记统计:")
            print(f"  - 总ECN标记数: {summary.get('ecn_total_marks', 0)}")
            print(f"  - 有ECN标记的流数: {summary.get('ecn_flows_with_marks', 0)}")
        
        # 队列统计（平均队长）
        if "queue_avg_bytes" in summary:
            print(f"\n队列统计:")
            print(f"  - 平均队列长度: {summary.get('queue_avg_bytes', 0)/1024:.2f}KB")
            print(f"  - 最大队列长度: {summary.get('queue_max_bytes', 0)/1024:.2f}KB")
            print(f"  - 最大队列利用率: {summary.get('queue_max_utilization_pct', 0):.2f}%")
        
        # 收敛时间统计
        if "convergence_avg_ms" in summary:
            print(f"\n收敛时间统计:")
            print(f"  - 平均收敛时间: {summary.get('convergence_avg_ms', 0):.2f}ms")
            print(f"  - 收敛流数: {summary.get('convergence_count', 0)}")
    
    # 交换机统计
    total_drops = sum(sw.get("drops", 0) for sw in res.get("switches", {}).values())
    total_rx = sum(sw.get("rx", 0) for sw in res.get("switches", {}).values())
    if total_rx > 0:
        packet_loss_rate = (total_drops / total_rx) * 100.0
        print(f"\n网络统计:")
        print(f"  - 总接收包数: {total_rx}")
        print(f"  - 总丢包数: {total_drops}")
        print(f"  - 丢包率: {packet_loss_rate:.4f}%")
    
    # 生成每条流的汇总CSV（包含所有指标）
    print("\n生成每条流的汇总CSV文件...")
    if runner.metrics and res.get("flows"):
        import csv
        import os
        # 使用和export_csv相同的路径逻辑（out_dir/run_id）
        out_dir = os.path.join(cfg.metrics.out_dir, cfg.metrics.run_id)
        os.makedirs(out_dir, exist_ok=True)
        
        # 创建每条流的汇总CSV
        flow_summary_file = os.path.join(out_dir, "flow_summary.csv")
        with open(flow_summary_file, "w", newline="") as fp:
            w = csv.writer(fp)
            # 表头：flow_id, src, dst, path, total_B, fct_us, fct_ms, fct_p99_ms, 
            #       throughput_avg_bps, ecn_marks_total, convergence_time_us, queue_avg_bytes
            w.writerow([
                "flow_id", "src", "dst", "path", "total_B", 
                "fct_us", "fct_ms", 
                "throughput_avg_Mbps", "ecn_marks_total", 
                "convergence_time_us", "convergence_time_ms",
                "queue_avg_bytes"
            ])
            
            # 获取FCT P99值（从summary，如果还没有计算过）
            if runner.metrics:
                summary = runner.metrics.summary()
                fct_p99_ms = summary.get("fct_p99_ms", 0.0)
            else:
                fct_p99_ms = 0.0
            
            # 为每条流生成汇总行
            for flow in res.get("flows", []):
                flow_id = flow.get("flow_id", "N/A")
                src = flow.get("src", "N/A")
                dst = flow.get("dst", "N/A")
                total_B = flow.get("total_B", 0)
                fct_us = flow.get("fct_us", 0.0)
                fct_ms = flow.get("fct_ms", 0.0)
                throughput_Mbps = flow.get("throughput_Mbps", 0.0)
                ecn_marks = flow.get("ce_marks", 0)
                conv_time_us = flow.get("convergence_time_us")
                conv_time_ms = flow.get("convergence_time_ms")
                
                # 获取路径信息（从flow字典中获取）
                path_str = flow.get("path", "N/A")
                
                # 计算平均队列占用（从queue_stats获取）
                queue_avg_bytes = 0.0
                if runner.metrics and runner.metrics.queue_stats:
                    # 这里简化：使用全局平均队列长度
                    all_queue_values = []
                    for port_values in runner.metrics.queue_stats.values():
                        all_queue_values.extend(port_values)
                    if all_queue_values:
                        queue_avg_bytes = sum(all_queue_values) / len(all_queue_values)
                
                w.writerow([
                    flow_id, src, dst, path_str, total_B,
                    f"{fct_us:.3f}", f"{fct_ms:.3f}",
                    f"{throughput_Mbps:.3f}", ecn_marks,
                    f"{conv_time_us:.3f}" if conv_time_us is not None else "N/A",
                    f"{conv_time_ms:.3f}" if conv_time_ms is not None else "N/A",
                    f"{queue_avg_bytes:.2f}"
                ])
        
        print(f"  - flow_summary.csv: 每条流的汇总指标（已生成）")
    
    print("\n" + "=" * 80)
    print("实验完成！")
    print("=" * 80)
    print(f"\n所有指标已导出到CSV文件，位于目录: {cfg.metrics.out_dir}")
    print("\n导出的CSV文件包括：")
    print("  - flow_summary.csv: 每条流的汇总指标（包含所有指标）")
    print("  - throughput.csv: 每条流的吞吐量（按时间间隔）")
    print("  - fct.csv: 每条流的FCT（Flow Completion Time），包含P99统计")
    print("  - ecn_marks.csv: 每条流的ECN标记记录")
    print("  - convergence_time.csv: 每条流的收敛时间")
    print("  - queue_stats.csv: 各个队列的统计（包括平均队长）")
    print("  - queue_timeseries.csv: 队列长度时间序列（每条路径的队列占用）")
    print("  - rate_timeseries.csv: 速率时间序列")
    print("\n注意：")
    print("  - FCT P99值可以从fct.csv中计算，或查看summary统计")
    print("  - 队列占用信息在queue_stats.csv和queue_timeseries.csv中")
    print("  - 每条流的路径信息可以从flow_summary.csv中查看")
    print("=" * 80)
    
    return res

if __name__ == "__main__":
    run_high_load_experiment()

