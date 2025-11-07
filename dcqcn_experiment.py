"""
DCQCN实验完整示例

演示如何配置并运行DCQCN拥塞控制实验：
1. 启用ECN标记（threshold或RED模式）
2. 配置DCQCN算法参数
3. 设置合适的队列容量和阈值
4. 运行实验并收集结果

DCQCN工作流程：
1. 数据包在交换机队列中被ECN标记（当队列长度超过阈值）
2. 交换机检测到ECN标记，生成CNP并发送回源端
3. 源端收到CNP，执行Fast Reaction（乘法递减速率）
4. 定时器触发Rate Increase（周期乘法增长）
5. ACK触发Rate Increase on Byte（基于字节的增量增加）
"""
from Experiment_Runner import ExperimentRunner, Config, SimConfig, TopologyConfig, LinkConfig, RoutingConfig, WorkloadConfig, MetricsConfig, CCAlgorithmConfig
from Link_Port_Queue import QueueConfig, ECNConfig, PFCConfig

def run_dcqcn_experiment():
    """运行DCQCN拥塞控制实验"""
    
    # ========== 基础配置 ==========
    cfg = Config()
    
    # 仿真配置
    cfg.sim = SimConfig(
        tick_step_us=0.0,  # 无步长限制
        seed=42
    )
    
    # ========== 拓扑配置 ==========
    # 选项1：Fat-Tree 拓扑（k=4，16台主机）
    cfg.topo = TopologyConfig(kind="fattree", k=4)
    
    # 选项2：Clos 拓扑（Spine-Leaf 架构）
    # cfg.topo = TopologyConfig(
    #     kind="clos",
    #     num_leaves=4,        # 4个 Leaf 交换机
    #     num_spines=4,        # 4个 Spine 交换机
    #     hosts_per_leaf=4     # 每个 Leaf 下4台主机（总共16台主机）
    # )
    
    # ========== 链路配置（可设置链路带宽） ==========
    cfg.link = LinkConfig(
        link_bps=100e9,      # 链路带宽：100Gbps（可修改为其他值，如25e9=25Gbps, 10e9=10Gbps）
        prop_us=2.0,         # 传播时延：2微秒（光纤约5us/km）
        mtu_B=1500,          # 标准MTU
        jumbo_B=9000         # 巨型帧大小
    )
    # 链路带宽设置示例：
    # - link_bps=100e9   # 100Gbps（高速链路）
    # - link_bps=25e9    # 25Gbps（中速链路）
    # - link_bps=10e9    # 10Gbps（低速链路，可用于测试拥塞）
    # - link_bps=1e9     # 1Gbps（极低速链路，可制造拥塞场景）
    
    # ========== 队列配置（重要：启用优先级调度） ==========
    cfg.queue = QueueConfig(
        capacity_B=512 * 1024,  # 512KB队列容量
        scheduler="DRR",        # DRR调度器（支持优先级）
        prio_levels=2,          # 2档优先级：0=控制帧(高), 1=数据帧(低)
        drr_quantum_B={0: 16384, 1: 8192}  # 控制帧获得更多带宽
    )
    
    # ========== ECN配置（关键：必须启用ECN才能触发CNP） ==========
    cfg.ecn = ECNConfig(
        mode="threshold",    # 阈值模式（简单）或 "red"（RED模式）
        kmin_B=128 * 1024,   # ECN标记阈值：128KB（队列长度超过此值时标记）
        kmax_B=256 * 1024,   # RED高阈值（RED模式使用）
        pmax=0.1,            # RED最大标记概率（RED模式使用）
        w_q=0.002            # RED EWMA权重（RED模式使用）
    )
    
    # PFC配置（可选，DCQCN通常不需要PFC）
    cfg.pfc = PFCConfig(enabled=False)
    
    # 路由配置
    cfg.routing = RoutingConfig(
        mode='ecmp',
        k_ecmp=8,
        seed=2025
    )
    
    # ========== 拥塞控制算法配置 ==========
    # 选择算法：'dcqcn' | 'swift' | 'timely' | 'rocc' | 'aimd'
    # 示例1：使用DCQCN算法
    cfg.cc_algorithm = CCAlgorithmConfig(
        name="dcqcn",  # 使用DCQCN算法
        rocc_enabled=False,  # 不启用RoCC
        int_enabled=False  # 不启用INT（DCQCN不需要）
    )
    
    # 示例2：使用RoCC算法（需要INT支持）
    # cfg.cc_algorithm = CCAlgorithmConfig(
    #     name="rocc",  # 使用RoCC算法
    #     rocc_enabled=True,  # 启用RoCC CP
    #     rocc_cp_period_us=50.0,  # RoCC CP周期50微秒
    #     rocc_cp_config={
    #         "T_us": 50.0,  # 周期
    #         "Qref_B": 128 * 1024,  # 参考队列128KB
    #         "alpha": 0.5,  # PI比例（对偏差）
    #         "beta": 0.25,  # PI比例（对斜率）
    #         "Fmin_bps": 10e9,  # 最小公平速率10Gbps
    #         "Fmax_bps": 100e9,  # 最大公平速率100Gbps
    #         "Qmax_B": 512 * 1024,  # 过大阈值512KB
    #         "Qmid_B": 128 * 1024,  # 增长过快阈值128KB
    #         "fanout": 8  # 每周期反馈的流数上限
    #     },
    #     int_enabled=True  # 启用INT（RoCC需要）
    # )
    
    # 示例3：使用Swift算法
    # cfg.cc_algorithm = CCAlgorithmConfig(
    #     name="swift",
    #     rocc_enabled=False,
    #     int_enabled=False
    # )
    
    # 示例4：使用Timely算法
    # cfg.cc_algorithm = CCAlgorithmConfig(
    #     name="timely",
    #     rocc_enabled=False,
    #     int_enabled=False
    # )
    
    # ========== 工作负载配置（可控制流量强度） ==========
    # 场景选择：'poisson' | 'alltoall' | 'incast' | None
    # 注意：auto_alg应该与cfg.cc_algorithm.name保持一致
    from Experiment_Runner import BurstTrafficConfig
    
    # 实验1：正常流量（Poisson流）
    cfg.workload = WorkloadConfig(
        scenario="poisson",                    # 选择Poisson场景（正常流量）
        poisson_arrival_rate_hz=2000.0,         # 流量强度：每秒2000条流（可调整以控制负载）
        poisson_duration_us=50_000.0,           # 50ms窗口（足够长以观察突发流量影响）
        poisson_size_sampler={"type": "bimodal", "p": 0.8, "small_B": 1500, "large_B": 64*1024},
        auto_alg=cfg.cc_algorithm.name,         # 使用配置的算法（与cc_algorithm.name保持一致）
        # 实验2：在正常流量运行过程中触发突发流量
        burst_traffic=BurstTrafficConfig(
            enabled=True,                       # 启用突发流量
            type="alltoall",                    # 突发流量类型：'alltoall' 或 'incast'
            trigger_time_us=20_000.0,           # 在20ms时刻触发突发流量
            alltoall_size_B=64*1024,            # All-to-all突发流量：每条流64KB
            alltoall_alg=None,                  # None时使用主配置的算法
            # 如果type="incast"，使用以下参数：
            # incast_n_send=4,
            # incast_size_B=128*1024,
            # incast_alg=None,
            # incast_dst=None
        )
    )
    
    # 示例：实验2 - 在正常流量中突发Incast流量
    # cfg.workload = WorkloadConfig(
    #     scenario="poisson",
    #     poisson_arrival_rate_hz=2000.0,
    #     poisson_duration_us=50_000.0,
    #     poisson_size_sampler={"type": "bimodal", "p": 0.8, "small_B": 1500, "large_B": 64*1024},
    #     auto_alg=cfg.cc_algorithm.name,
    #     burst_traffic=BurstTrafficConfig(
    #         enabled=True,
    #         type="incast",                      # 突发Incast流量
    #         trigger_time_us=25_000.0,           # 在25ms时刻触发
    #         incast_n_send=4,                    # 4个发送者
    #         incast_size_B=128*1024,              # 每条流128KB
    #         incast_alg=None,
    #         incast_dst=None                     # 随机选择接收者
    #     )
    # )
    
    # 流量强度控制说明：
    # - Poisson场景：通过 poisson_arrival_rate_hz 控制（值越大，流量强度越高）
    # - All-to-all场景：通过 alltoall_size_B 和主机数量控制（流数固定为N*(N-1)）
    # - Incast场景：通过 incast_n_send 和 incast_size_B 控制（发送者数量和流大小）
    # 流量强度 = (流数 × 流大小 × 8) / 时间窗口 / 链路带宽
    # 例如：1000条流/秒，平均64KB，在100Gbps链路上的负载率 ≈ (1000 × 64KB × 8) / 100Gbps ≈ 5.12%
    
    # 示例2：All-to-all场景（一次性突发事件）
    # 注意：All-to-all场景会产生 N*(N-1) 条流，16台主机 = 240条流
    # 建议流大小不超过64KB，避免传输时间过长
    # cfg.workload = WorkloadConfig(
    #     scenario="alltoall",
    #     alltoall_size_B=64 * 1024,             # 每条流64KB（推荐）
    #     # alltoall_size_B=1024 * 1024,         # 每条流1MB（流数多时传输时间会很长）
    #     alltoall_alg="dcqcn",
    #     alltoall_start_us=0.0                   # 突发事件在0时刻触发
    # )
    
    # 示例3：Incast场景（一次性突发事件）
    # cfg.workload = WorkloadConfig(
    #     scenario="incast",
    #     incast_n_send=4,                        # 4个发送者
    #     incast_size_B=128 * 1024,               # 每条流128KB
    #     incast_alg="dcqcn",
    #     incast_start_us=2_000.0,                # 突发事件在2ms时刻触发
    #     incast_dst=None                         # 随机选择接收者（可选：指定固定接收者如"srv0_0_0"）
    # )
    
    # Metrics配置
    cfg.metrics = MetricsConfig(
        queue_sample_step_us=10.0,  # 队列采样步长10微秒
        rate_sample_step_us=10.0,   # 速率采样步长10微秒
        export_format="csv",
        out_dir="./dcqcn_results",
        run_id="dcqcn_exp1"
    )
    
    # ========== 运行实验 ==========
    print("=" * 80)
    # 根据算法显示实验名称
    alg_name = cfg.cc_algorithm.name.upper()
    if alg_name == "DCQCN":
        print("DCQCN拥塞控制实验")
    elif alg_name == "ROCC":
        print("RoCC拥塞控制实验")
    else:
        print(f"{alg_name}拥塞控制实验")
    print("=" * 80)
    # 根据拓扑类型显示信息
    if cfg.topo.kind == "fattree":
        print(f"拓扑: Fat-Tree k={cfg.topo.k}")
        # 计算主机数（Fat-Tree k=4时，主机数 = k * (k/2) * (k/2) = 4 * 2 * 2 = 16）
        estimated_hosts = cfg.topo.k * (cfg.topo.k // 2) * (cfg.topo.k // 2)
        print(f"预计主机数: {estimated_hosts}台")
    elif cfg.topo.kind == "clos":
        print(f"拓扑: Clos (Spine-Leaf)")
        print(f"  - Leaf 交换机: {cfg.topo.num_leaves}个")
        print(f"  - Spine 交换机: {cfg.topo.num_spines}个")
        print(f"  - 每 Leaf 主机数: {cfg.topo.hosts_per_leaf}台")
        estimated_hosts = cfg.topo.num_leaves * cfg.topo.hosts_per_leaf
        print(f"预计主机数: {estimated_hosts}台")
    else:
        estimated_hosts = 16  # 默认值
        print(f"拓扑: {cfg.topo.kind}")
    print(f"链路带宽: {cfg.link.link_bps/1e9:.1f}Gbps ({cfg.link.link_bps/1e6:.0f}Mbps)")
    print(f"传播时延: {cfg.link.prop_us:.1f}微秒")
    print(f"ECN模式: {cfg.ecn.mode}, 阈值: {cfg.ecn.kmin_B/1024:.0f}KB")
    
    # 计算总流数（根据场景配置）
    scenario = cfg.workload.scenario
    print(f"\n工作负载配置:")
    print(f"  - 基础场景: {scenario.upper() if scenario else '手动配置'}")
    
    # 显示突发流量配置
    if cfg.workload.burst_traffic.enabled:
        print(f"  - 突发流量: 启用")
        print(f"    * 类型: {cfg.workload.burst_traffic.type.upper()}")
        print(f"    * 触发时间: {cfg.workload.burst_traffic.trigger_time_us/1000:.1f}ms")
        if cfg.workload.burst_traffic.type.lower() == "alltoall":
            print(f"    * 流大小: {cfg.workload.burst_traffic.alltoall_size_B/1024:.0f}KB")
        elif cfg.workload.burst_traffic.type.lower() == "incast":
            print(f"    * 发送者数: {cfg.workload.burst_traffic.incast_n_send}")
            print(f"    * 流大小: {cfg.workload.burst_traffic.incast_size_B/1024:.0f}KB")
    else:
        print(f"  - 突发流量: 禁用")
    
    # 根据场景计算理论传输时间
    init_rate_bps = 5e9  # DCQCN初始速率5Gbps
    init_rate_Bps = init_rate_bps / 8  # 转换为字节/秒
    
    # 初始化变量（用于后面的时间计算）
    min_time_s = 0.0
    competitive_time_s = 0.0
    
    if scenario is None:
        # 手动配置模式（向后兼容）
        auto_flows = cfg.workload.auto_pair_n
        flow_size_B = cfg.workload.auto_size_B
        min_time_s = flow_size_B / init_rate_Bps  # 理论最小传输时间（不考虑RTT和ACK）
        print(f"  - auto_pair_n: {auto_flows}条流（随机点对点，同时启动）")
        print(f"  - 每条流大小: {flow_size_B/1024:.0f}KB")
        print(f"  - 预计总流数: {auto_flows}条")
        print(f"  - 理论最小传输时间: {min_time_s*1000:.2f}ms（单流，无竞争）")
    elif scenario.lower() == "poisson":
        # Poisson场景
        expected_flows = int(cfg.workload.poisson_arrival_rate_hz * (cfg.workload.poisson_duration_us / 1_000_000.0))
        # 估算：平均大小（80%小包 + 20%大包）
        avg_size_B = 0.8 * 1500 + 0.2 * 64*1024  # ≈ 15KB
        min_time_s = avg_size_B / init_rate_Bps
        # 估算流量强度（负载率）
        link_bps = cfg.link.link_bps
        total_bytes_per_second = expected_flows * avg_size_B / (cfg.workload.poisson_duration_us / 1_000_000.0)
        load_percent = (total_bytes_per_second * 8 / link_bps) * 100.0 if link_bps > 0 else 0.0
        print(f"  - 到达强度: {cfg.workload.poisson_arrival_rate_hz:.0f}流/秒")
        print(f"  - 持续时间: {cfg.workload.poisson_duration_us/1000:.1f}ms")
        print(f"  - 预计流数: 约{expected_flows}条（随机点对点）")
        print(f"  - 平均流大小: {avg_size_B/1024:.1f}KB")
        print(f"  - 理论最小传输时间: {min_time_s*1000:.2f}ms（单流，无竞争）")
        print(f"  - 连接方式: 随机点对点（Poisson到达）")
        print(f"  - 估算负载率: {load_percent:.2f}%（基于平均流大小和到达率）")
    elif scenario.lower() == "alltoall":
        # All-to-all场景
        # 每个主机向所有其他主机发送，总流数 = N * (N-1)，N为主机数
        alltoall_flows = estimated_hosts * (estimated_hosts - 1)
        flow_size_B = cfg.workload.alltoall_size_B
        min_time_s = flow_size_B / init_rate_Bps
        # 考虑竞争：所有流共享带宽，理论时间会更长
        shared_rate_Bps = init_rate_Bps / alltoall_flows if alltoall_flows > 0 else init_rate_Bps
        competitive_time_s = flow_size_B / shared_rate_Bps if shared_rate_Bps > 0 else float('inf')
        print(f"  - 每条流大小: {flow_size_B/1024:.0f}KB")
        print(f"  - 预计总流数: {alltoall_flows}条（{estimated_hosts}台主机 × {estimated_hosts-1}条出流）")
        print(f"  - 理论最小传输时间: {min_time_s*1000:.2f}ms（单流，无竞争）")
        print(f"  - 理论竞争传输时间: {competitive_time_s*1000:.2f}ms（所有流同时，均分带宽）")
        print(f"  - 连接方式: All-to-all（每个主机向所有其他主机发送）")
        print(f"  - 触发方式: 一次性突发事件（在{cfg.workload.alltoall_start_us/1000:.1f}ms时刻触发）")
    elif scenario.lower() == "incast":
        # Incast场景
        n_send = min(cfg.workload.incast_n_send, estimated_hosts - 1)
        flow_size_B = cfg.workload.incast_size_B
        min_time_s = flow_size_B / init_rate_Bps
        # Incast场景：多个发送者竞争目标接收者的带宽
        competitive_time_s = (flow_size_B * n_send) / init_rate_Bps
        print(f"  - 发送者数量: {n_send}个")
        print(f"  - 每条流大小: {flow_size_B/1024:.0f}KB")
        print(f"  - 预计总流数: {n_send}条（多对一）")
        print(f"  - 理论最小传输时间: {min_time_s*1000:.2f}ms（单流，无竞争）")
        print(f"  - 理论竞争传输时间: {competitive_time_s*1000:.2f}ms（{n_send}条流竞争）")
        print(f"  - 连接方式: Incast（多个发送者对一个接收者）")
        print(f"  - 触发方式: 一次性突发事件（在{cfg.workload.incast_start_us/1000:.1f}ms时刻触发）")
        if cfg.workload.incast_dst:
            print(f"  - 接收者: {cfg.workload.incast_dst}（固定）")
        else:
            print(f"  - 接收者: 随机选择")
    
    # 根据场景显示正确的算法名称（优先使用cc_algorithm.name）
    alg_name = cfg.cc_algorithm.name
    if scenario and scenario.lower() == "incast":
        alg_name = cfg.workload.incast_alg or alg_name
    elif scenario and scenario.lower() == "alltoall":
        alg_name = cfg.workload.alltoall_alg or alg_name
    elif scenario and scenario.lower() == "poisson":
        alg_name = cfg.workload.auto_alg or alg_name
    else:
        alg_name = cfg.workload.auto_alg or alg_name
    print(f"  - 算法: {alg_name.upper()}")
    if cfg.cc_algorithm.name.lower() == "rocc" and cfg.cc_algorithm.rocc_enabled:
        print(f"  - ROCC CP周期: {cfg.cc_algorithm.rocc_cp_period_us:.1f}us")
        if cfg.cc_algorithm.int_enabled:
            print(f"  - INT启用: 是")
    
    # 根据场景自动计算合适的仿真时间
    # 注意：为了收集足够的数据点（RTT P50/P95/P99、丢包率等），需要较长的仿真时间
    # 可以根据实验需求调整这个倍数因子
    simulation_time_multiplier = 10.0  # 时间倍数因子（可根据需要调整，如50.0、100.0等）
    
    if scenario and scenario.lower() == "alltoall":
        # All-to-all场景需要更长时间（因为流数多）
        # 考虑RTT、ACK延迟等，给足够的余量，并额外增加时间用于数据收集
        sim_time_ms = max(1000.0, competitive_time_s * 1000 * simulation_time_multiplier)  # 至少1秒
    elif scenario and scenario.lower() == "incast":
        # Incast场景也需要考虑竞争
        sim_time_ms = max(500.0, competitive_time_s * 1000 * simulation_time_multiplier)  # 至少500ms
    elif scenario and scenario.lower() == "poisson":
        # Poisson场景：流陆续到达，需要足够时间让所有流完成
        # 考虑最后一条流在duration_us时启动，需要时间完成，并额外增加时间用于数据收集
        sim_time_ms = max(500.0, (cfg.workload.poisson_duration_us / 1000) + min_time_s * 1000 * simulation_time_multiplier)
    else:
        # 手动配置，使用较长的默认值以收集足够数据
        sim_time_ms = 1000.0  # 默认1秒
    
    sim_time_us = sim_time_ms * 1000.0
    print(f"\n实验结束条件:")
    print(f"  - 仿真时间: {sim_time_ms:.1f}ms ({sim_time_ms/1000:.2f}秒) - 自动计算，确保流有足够时间完成")
    print(f"  - 时间倍数因子: {simulation_time_multiplier:.1f}x（可根据数据收集需求调整）")
    print(f"  - Flow完成标志: acked_B >= total_B（每条流独立判断）")
    print(f"  - 注意: 即使有流未完成，仿真也会在指定时间停止")
    print(f"  - 提示: 如需收集更多数据点（RTT P50/P95/P99、丢包率等），可以增大simulation_time_multiplier")
    print("=" * 80)
    
    runner = ExperimentRunner(cfg)
    runner.setup()
    
    # 运行前检查
    print(f"\n运行前检查:")
    print(f"  - 实际主机数: {len(runner.hosts)}台")
    if hasattr(runner, 'tg') and runner.tg:
        scheduled_count = len(runner.tg.scheduled_specs) if hasattr(runner.tg, 'scheduled_specs') else 0
        print(f"  - 已调度的流规格数: {scheduled_count}")
        if scheduled_count == 0:
            print("  ⚠️  警告：没有流被调度！")
            print("     请检查场景配置是否正确。")
    
    # 运行仿真（使用自动计算的时间）
    print(f"\n开始运行仿真（{sim_time_ms:.1f}ms）...")
    res = runner.run(T_end_us=sim_time_us)
    if runner.sim:
        print(f"仿真完成，当前时间: {runner.sim.now/1000:.3f}ms")
    else:
        print("仿真完成")
    
    # ========== 结果分析 ==========
    print("\n实验结果:")
    print("-" * 80)
    
    # 流统计
    total_flows = len(res["flows"])
    completed_flows = [f for f in res["flows"] if f["done"]]
    incomplete_flows = [f for f in res["flows"] if not f["done"]]
    
    print(f"总流数: {total_flows}")
    print(f"完成流数: {len(completed_flows)}")
    print(f"未完成流数: {len(incomplete_flows)}")
    if total_flows > 0:
        print(f"完成率: {len(completed_flows)/total_flows*100:.1f}%")
    else:
        print(f"完成率: N/A（没有流被创建）")
    
    # 诊断信息：检查是否有流被创建
    if total_flows == 0:
        print("\n⚠️  警告：没有流被创建！")
        print("  可能的原因：")
        print("  1. TrafficGenerator没有正确创建流")
        print("  2. 主机列表为空")
        print("  3. 流启动时间在仿真时间之后")
        # 检查主机数量
        print(f"\n  诊断信息：")
        print(f"  - 配置的主机数: {estimated_hosts}台")
        print(f"  - 实际主机数: {len(runner.hosts)}台")
        if hasattr(runner, 'tg') and runner.tg:
            print(f"  - TrafficGenerator已创建: 是")
            print(f"  - 已调度的流规格数: {len(runner.tg.scheduled_specs) if hasattr(runner.tg, 'scheduled_specs') else 'N/A'}")
            print(f"  - 已启动的流数: {len(runner.tg.started_flows) if hasattr(runner.tg, 'started_flows') else 'N/A'}")
    
    # 显示未完成流的详情
    if incomplete_flows:
        print(f"\n未完成流详情（共{len(incomplete_flows)}条）:")
        for f in incomplete_flows[:10]:  # 最多显示10条
            total_B = f.get("total_B", 0)
            acked_B = f.get("acked_B", 0)
            sent_B = f.get("sent_B", 0)
            progress = (acked_B / max(1, total_B) * 100) if total_B > 0 else 0.0
            print(f"  Flow {f.get('flow_id', 'N/A')} ({f.get('src', '?')}→{f.get('dst', '?')}): "
                  f"sent={sent_B/1024:.1f}KB, "
                  f"acked={acked_B/1024:.1f}KB/{total_B/1024:.1f}KB, "
                  f"进度={progress:.1f}%, done={f.get('done', False)}")
        if len(incomplete_flows) > 10:
            print(f"  ... 还有{len(incomplete_flows)-10}条未完成流")
    
    # 诊断信息：检查流的实际状态
    if total_flows > 0:
        # 统计有多少流根本没有发送数据
        no_send_flows = [f for f in res["flows"] if f.get("sent_B", 0) == 0]
        # 统计有多少流发送了但没有收到ACK
        no_ack_flows = [f for f in res["flows"] if f.get("sent_B", 0) > 0 and f.get("acked_B", 0) == 0]
        
        if no_send_flows:
            print(f"\n⚠️  诊断：{len(no_send_flows)}条流没有发送任何数据包")
            if len(no_send_flows) <= 5:
                for f in no_send_flows:
                    print(f"  - Flow {f.get('flow_id', 'N/A')} ({f.get('src', '?')}→{f.get('dst', '?')})")
        
        if no_ack_flows:
            print(f"\n⚠️  诊断：{len(no_ack_flows)}条流发送了数据但未收到ACK")
            if len(no_ack_flows) <= 5:
                for f in no_ack_flows[:5]:
                    print(f"  - Flow {f.get('flow_id', 'N/A')} ({f.get('src', '?')}→{f.get('dst', '?')}): "
                          f"sent={f.get('sent_B', 0)/1024:.1f}KB, acked={f.get('acked_B', 0)}B")
    
    # 交换机统计
    total_cnps = sum(sw.get("cnp_generated", 0) for sw in res["switches"].values())
    total_tx = sum(sw.get("tx", 0) for sw in res["switches"].values())
    total_rx = sum(sw.get("rx", 0) for sw in res["switches"].values())
    total_drops = sum(sw.get("drops", 0) for sw in res["switches"].values())
    
    # 计算丢包率（重要指标）
    packet_loss_rate = (total_drops / max(1, total_rx)) * 100.0 if total_rx > 0 else 0.0
    
    print(f"\n网络统计:")
    print(f"  交换机转发包数: {total_tx}")
    print(f"  交换机接收包数: {total_rx}")
    print(f"  丢包数: {total_drops}")
    print(f"  丢包率: {packet_loss_rate:.4f}% (丢包数/接收包数)")
    print(f"  生成的CNP总数: {total_cnps}")
    if total_cnps > 0:
        print(f"  CNP生成率: {total_cnps/total_rx*100:.2f}% (CNP/接收包)")
    
    # ROCC反馈统计（如果使用ROCC算法）
    if cfg.cc_algorithm.name.lower() == "rocc" and cfg.cc_algorithm.rocc_enabled:
        total_rocc_feedback = sum(sw.get("rocc_feedback_sent", 0) for sw in res["switches"].values())
        print(f"  发送的ROCC反馈总数: {total_rocc_feedback}")
        if cfg.cc_algorithm.int_enabled:
            print(f"  INT元数据收集: 已启用")
    
    # 交换机详情
    print("\n交换机CNP生成统计:")
    for sid, stats in res["switches"].items():
        cnps = stats.get("cnp_generated", 0)
        if cnps > 0:
            print(f"  {sid}: {cnps} 个CNP")
    
    # 流完成时间统计（用于分析）
    completed_flows_with_times = []
    if runner.sim:
        for f in completed_flows:
            # 这里可以根据需要添加流的完成时间（需要从Flow对象获取）
            completed_flows_with_times.append(f)
    
    # 计算平均吞吐量（已完成流的平均吞吐量）
    avg_throughput_Mbps = 0.0
    if completed_flows and runner.sim:
        total_bytes = sum(f.get("acked_B", 0) for f in completed_flows)
        sim_time_s = runner.sim.now / 1_000_000.0  # 转换为秒
        if sim_time_s > 0:
            avg_throughput_bps = (total_bytes * 8) / sim_time_s
            avg_throughput_Mbps = avg_throughput_bps / 1e6
    
    # Metrics摘要
    if res.get("metrics"):
        metrics = res["metrics"]
        print("\n" + "=" * 80)
        print("Metrics摘要")
        print("=" * 80)
        
        # RTT统计
        print("\nRTT统计:")
        print(f"  RTT P50: {metrics.get('rtt_p50_us', 'N/A')} us")
        print(f"  RTT P95: {metrics.get('rtt_p95_us', 'N/A')} us")
        print(f"  RTT P99: {metrics.get('rtt_p99_us', 'N/A')} us")
        print(f"  RTT样本总数: {metrics.get('rtt_hist_total', 0)}")
        
        # FCT统计
        if metrics.get('fct_total', 0) > 0:
            print("\nFCT（Flow Completion Time）统计:")
            print(f"  完成流总数: {metrics.get('fct_total', 0)}")
            print(f"  FCT平均: {metrics.get('fct_avg_ms', 'N/A'):.3f} ms ({metrics.get('fct_avg_us', 'N/A'):.1f} us)")
            print(f"  FCT P50: {metrics.get('fct_p50_ms', 'N/A'):.3f} ms ({metrics.get('fct_p50_us', 'N/A'):.1f} us)")
            print(f"  FCT P95: {metrics.get('fct_p95_ms', 'N/A'):.3f} ms ({metrics.get('fct_p95_us', 'N/A'):.1f} us)")
            print(f"  FCT P99: {metrics.get('fct_p99_ms', 'N/A'):.3f} ms ({metrics.get('fct_p99_us', 'N/A'):.1f} us)")
            print(f"  FCT P99.9: {metrics.get('fct_p999_ms', 'N/A'):.3f} ms ({metrics.get('fct_p999_us', 'N/A'):.1f} us)")
        
        # 短RPC尾延迟（短流<100KB）
        if metrics.get('short_rpc_count', 0) > 0:
            print("\n短RPC尾延迟统计（短流<100KB）:")
            print(f"  短流数量: {metrics.get('short_rpc_count', 0)}")
            print(f"  平均: {metrics.get('short_rpc_avg_ms', 'N/A'):.3f} ms ({metrics.get('short_rpc_avg_us', 'N/A'):.1f} us)")
            print(f"  P95: {metrics.get('short_rpc_p95_ms', 'N/A'):.3f} ms ({metrics.get('short_rpc_p95_us', 'N/A'):.1f} us)")
            print(f"  P99: {metrics.get('short_rpc_p99_ms', 'N/A'):.3f} ms ({metrics.get('short_rpc_p99_us', 'N/A'):.1f} us)")
            print(f"  P99.9: {metrics.get('short_rpc_p999_ms', 'N/A'):.3f} ms ({metrics.get('short_rpc_p999_us', 'N/A'):.1f} us)")
        
        # ECN标记统计
        if metrics.get('total_ecn_marks', 0) > 0:
            print("\nECN标记统计:")
            print(f"  总ECN标记数: {metrics.get('total_ecn_marks', 0)}")
            print(f"  有ECN标记的流数: {metrics.get('flows_with_ecn', 0)}")
        
        # 收敛时间统计
        if metrics.get('convergence_count', 0) > 0:
            print("\n收敛时间统计:")
            print(f"  收敛流数: {metrics.get('convergence_count', 0)}")
            print(f"  平均收敛时间: {metrics.get('convergence_avg_ms', 'N/A'):.3f} ms ({metrics.get('convergence_avg_us', 'N/A'):.1f} us)")
        
        # 队列统计
        if metrics.get('queue_max_bytes', 0) > 0:
            print("\n队列统计:")
            print(f"  最大队列长度: {metrics.get('queue_max_bytes', 0)/1024:.2f} KB")
            print(f"  平均队列长度: {metrics.get('queue_avg_bytes', 0)/1024:.2f} KB")
            print(f"  最大队列利用率: {metrics.get('queue_max_utilization_pct', 0):.2f}%")
    
    # 性能指标汇总
    print("\n" + "=" * 80)
    print("性能指标汇总")
    print("=" * 80)
    print(f"  平均吞吐量: {avg_throughput_Mbps:.2f} Mbps（所有完成流的平均）")
    if completed_flows:
        avg_flow_size_KB = sum(f.get("total_B", 0) for f in completed_flows) / len(completed_flows) / 1024.0
        print(f"  平均流大小: {avg_flow_size_KB:.2f} KB")
    print(f"  丢包率: {packet_loss_rate:.4f}%")
    
    # 导出Metrics数据
    files = runner.export_metrics()
    if files:
        print("\n导出的Metrics文件:")
        for key, path in files.items():
            print(f"  {key}: {path}")
    
    print("\n实验完成！")
    
    return res

if __name__ == "__main__":
    run_dcqcn_experiment()

