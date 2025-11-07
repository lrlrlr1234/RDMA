"""
2.6 统一拥塞控制算法（发送端 + 交换机 CP）

统一规范：
- 时间：微秒（*_us）
- 大小：字节（*_B）
- 速率：bps（*_bps）

接口目标：与 Host/Flow（on_ack/on_cnp/on_bytes）和 Sim 的周期事件无缝对接；
RoCC 的交换机端控制点（CP）通过周期 tick 下发公平速率上限，端点以 min() 聚合。

依赖最小化：不直接导入 Sim/Routing；需要时通过回调传入。
"""
from __future__ import annotations
from dataclasses import dataclass, field
from typing import Any, Dict, Optional, Callable, List, Tuple
import warnings

# 为类型提示解耦，运行时由上层注入/导入
class Port: ...
try:
    from packet import RoCCFeedback  # 用户项目使用大写文件名
except Exception:  # pragma: no cover
    from packet import RoCCFeedback  # 兼容小写

# =============================================================================
# 基类：CongestionController（发送端）
# =============================================================================
class CongestionController:
    def __init__(self,
                 Rmin: float,
                 Rmax: float,
                 init_rate: Optional[float] = None,
                 **params: Any) -> None:
        # 参数验证
        Rmin_f = float(Rmin)
        Rmax_f = float(Rmax)
        if Rmin_f <= 0:
            raise ValueError(f"Rmin must be > 0, got {Rmin_f}")
        if Rmax_f <= Rmin_f:
            raise ValueError(f"Rmax must be > Rmin, got Rmax={Rmax_f}, Rmin={Rmin_f}")
        
        init_rate_f = float(init_rate if init_rate is not None else Rmin_f)
        if init_rate_f < Rmin_f or init_rate_f > Rmax_f:
            warnings.warn(f"init_rate ({init_rate_f}) is out of range [Rmin, Rmax], clamping", UserWarning)
            init_rate_f = max(Rmin_f, min(Rmax_f, init_rate_f))
        
        self.Rmin = Rmin_f
        self.Rmax = Rmax_f
        self.init_rate = init_rate_f
        self.state: Dict[str, Any] = {"R": self.init_rate}
        # 将子类参数注入为属性
        for k, v in params.items():
            setattr(self, k, v)

    # -------- 统一回调 --------
    def clamp(self, R: float) -> float:
        return max(self.Rmin, min(self.Rmax, float(R)))

    def export_state(self) -> Dict[str, Any]:
        return dict(self.state)

    def reset(self) -> None:
        """重置控制器状态到初始值。
        
        子类可以覆写此方法来实现额外的清理逻辑（如停止定时器等）。
        注意：覆写时应该先调用 super().reset()，然后再重置子类特有的状态。
        
        如果控制器有定时器，建议先停止定时器再重置状态。
        """
        self.state.clear()
        self.state["R"] = self.init_rate

    # 默认实现：保持当前速率
    def on_ack(self, rtt_us: float, **kw) -> float:
        return self.state.get("R", self.init_rate)

    def on_cnp(self, **kw) -> float:
        return self.state.get("R", self.init_rate)

    def on_bytes(self, now_us: float, acked_bytes: int, **kw) -> float:
        return self.state.get("R", self.init_rate)

    # RoCC 端点聚合可由子类覆写；基类提供 no-op
    def on_rocc_feedback(self, cp_id: Any, fair_rate_bps: float, ttl_us: float, now_us: float) -> None:
        pass
    
    # -------- 生命周期钩子（统一接口） --------
    def start(self, sim: Any) -> None:
        """启动控制器（如定时器等）。
        
        子类可以覆写此方法来实现定时器启动等初始化逻辑。
        基类提供空实现，子类按需覆写。
        
        :param sim: Sim实例，用于调度事件
        """
        pass
    
    def stop(self, sim: Any) -> None:
        """停止控制器（如定时器等）。
        
        子类可以覆写此方法来实现定时器停止等清理逻辑。
        基类提供空实现，子类按需覆写。
        
        :param sim: Sim实例，用于取消事件
        """
        pass
    
    # -------- 兼容性属性访问器（向后兼容） --------
    @property
    def R_bps(self) -> float:
        """获取当前速率（bps）。"""
        return self.state.get("R", self.init_rate)
    
    @R_bps.setter
    def R_bps(self, value: float) -> None:
        """设置当前速率（bps）。"""
        self.state["R"] = self.clamp(float(value))
    
    # 兼容性：R_min_bps, R_max_bps, R_init_bps
    @property
    def R_min_bps(self) -> float:
        return self.Rmin
    
    @property
    def R_max_bps(self) -> float:
        return self.Rmax
    
    @property
    def R_init_bps(self) -> float:
        return self.init_rate

# =============================================================================
# DCQCN（ECN/CNP 驱动）
# =============================================================================
class DCQCNController(CongestionController):
    """DCQCN (Data Center Quantized Congestion Notification) 拥塞控制算法。
    
    DCQCN是数据中心RDMA网络的标准拥塞控制算法，主要特点：
    1. Fast Reaction（快速反应）：收到CNP时立即乘法递减（gamma因子）
    2. Rate Increase（周期速率增加）：定时器触发，按gd/g_h因子乘法增长
    3. Rate Increase on Byte（基于字节的速率增加）：每收到一定字节的ACK后按alpha增量增加
    
    参数说明：
    - alpha: AI增量（bps），通常50Mbps = 50e6（用于RIN）
    - beta: MD因子（0-1），通常0.8，用于RTT触发的减速（DCQCN中较少使用）
    - gamma: CNP的MD因子（0-1），通常0.5-0.75，比beta更激进（Fast Reaction）
    - timer_us: RI定时器周期（微秒），通常50us
    - byte_counter_B: RIN字节计数器阈值（字节），通常50KB = 51200
    - gd: 低速增长因子，通常1.05（每次RI时的增长倍数）
    - g_h: 高速增长因子，通常1.25（速率高时的增长倍数）
    - rate_h_bps: 高速阈值（bps），超过此值使用g_h，通常100Gbps = 100e9
    """
    # 类型注解：这些属性通过__init__中的setattr注入，添加注解帮助类型检查
    alpha: float
    beta: float
    gamma: float
    timer_us: float
    byte_counter_B: int
    gd: float
    g_h: float
    rate_h_bps: float
    
    def __init__(self,
                 Rmin: float,
                 Rmax: float,
                 init_rate: Optional[float] = None,
                 *,
                 alpha: float = 50e6,           # AI增量（bps），通常50Mbps
                 beta: float = 0.8,             # MD因子（用于RTT减速，DCQCN中较少使用）
                 gamma: float = 0.5,            # CNP的MD因子（Fast Reaction，比beta更激进）
                 timer_us: float = 50.0,        # RI定时器周期（微秒）
                 byte_counter_B: int = 51200,   # RIN字节计数器阈值（字节），通常50KB
                 gd: float = 1.05,              # 低速增长因子
                 g_h: float = 1.25,             # 高速增长因子
                 rate_h_bps: float = 100e9,     # 高速阈值（bps）
                 ) -> None:
        # 参数验证
        if alpha <= 0:
            raise ValueError(f"alpha must be > 0, got {alpha}")
        if not (0 < beta <= 1):
            raise ValueError(f"beta must be in (0, 1], got {beta}")
        if not (0 < gamma <= 1):
            raise ValueError(f"gamma must be in (0, 1], got {gamma}")
        if timer_us <= 0:
            raise ValueError(f"timer_us must be > 0, got {timer_us}")
        if byte_counter_B <= 0:
            raise ValueError(f"byte_counter_B must be > 0, got {byte_counter_B}")
        if gd <= 1.0:
            raise ValueError(f"gd must be > 1.0, got {gd}")
        if g_h <= 1.0:
            raise ValueError(f"g_h must be > 1.0, got {g_h}")
        if rate_h_bps <= 0:
            raise ValueError(f"rate_h_bps must be > 0, got {rate_h_bps}")
        if rate_h_bps >= Rmax:
            warnings.warn(f"rate_h_bps ({rate_h_bps}) >= Rmax ({Rmax}), g_h growth may never be used", UserWarning)
        
        super().__init__(Rmin, Rmax, init_rate,
                         alpha=alpha, beta=beta, gamma=gamma,
                         timer_us=timer_us, byte_counter_B=byte_counter_B,
                         gd=gd, g_h=g_h, rate_h_bps=rate_h_bps)
        self.state.update({
            "R": self.init_rate,           # 当前速率
            "byte_counter": 0,              # RIN字节计数器
            "timer_eid": None,              # RI定时器事件ID（由Flow启动）
        })
    
    def reset(self, sim: Optional[Any] = None) -> None:
        """重置DCQCN控制器状态（包括停止定时器）。
        
        :param sim: 可选的Sim实例，用于停止定时器。如果不提供，定时器可能无法完全清理。
                    注意：基类reset不接受参数，所以这里需要特殊处理。
        """
        # 停止定时器（如果提供了sim）
        if sim is not None:
            self.stop(sim)
        # 重置状态（基类reset不接受参数）
        super().reset()
        self.state.update({
            "byte_counter": 0,
            "timer_eid": None,
        })
    
    def start(self, sim: Any) -> None:
        """启动DCQCN定时器（覆写基类的start方法）。
        
        注意：这个方法需要由Flow调用，传入sim实例。
        """
        super().start(sim)  # 调用基类方法（可选，保持一致性）
        # 取消之前的定时器（如果存在）
        timer_eid = self.state.get("timer_eid")
        if timer_eid is not None:
            try:
                sim.cancel(timer_eid)
            except (KeyError, AttributeError, ValueError):
                # 定时器可能已被取消或不存在，忽略错误
                pass
        
        # 调度第一次RI定时器（参数已在初始化时验证，直接访问）
        timer_us = float(self.timer_us)  # type: ignore[attr-defined]
        def _timer_callback():
            self._on_timer(sim)
        self.state["timer_eid"] = sim.schedule_after(timer_us, _timer_callback)
    
    def stop(self, sim: Any) -> None:
        """停止DCQCN定时器（覆写基类的stop方法）。"""
        super().stop(sim)  # 调用基类方法（保持一致性）
        timer_eid = self.state.get("timer_eid")
        if timer_eid is not None:
            try:
                sim.cancel(timer_eid)
            except (KeyError, AttributeError, ValueError):
                # 定时器可能已被取消或不存在，忽略错误
                pass
            self.state["timer_eid"] = None
    
    def _on_timer(self, sim: Any) -> None:
        """定时器回调：执行Rate Increase（RI）。
        
        RI策略：
        - 低速时（R < rate_h）：R = R * gd（乘法增长）
        - 高速时（R >= rate_h）：R = R * g_h（更快的乘法增长）
        """
        R = self.state.get("R", self.init_rate)
        # 参数已在初始化时验证并设置为属性，直接访问（避免getattr开销）
        rate_h = float(self.rate_h_bps)  # type: ignore[attr-defined]
        gd = float(self.gd)  # type: ignore[attr-defined]
        g_h = float(self.g_h)  # type: ignore[attr-defined]
        
        # Rate Increase (RI)
        if R < rate_h:
            # 低速时：使用gd因子增长
            R = R * gd
        else:
            # 高速时：使用g_h因子增长（更快）
            R = R * g_h
        
        self.state["R"] = self.clamp(R)
        
        # 调度下一次RI定时器
        timer_us = float(self.timer_us)  # type: ignore[attr-defined]
        def _timer_callback():
            self._on_timer(sim)
        self.state["timer_eid"] = sim.schedule_after(timer_us, _timer_callback)
    
    def on_ack(self, rtt_us: float, **kw) -> float:
        """处理ACK：执行Rate Increase on Byte（RIN）。
        
        DCQCN的ACK处理：
        1. 更新字节计数器，达到阈值时触发RIN（基于字节的速率增加）
        
        注意：标准DCQCN中，on_ack主要用于RIN，拥塞检测主要靠CNP。
        """
        ack = kw.get('ack')
        R = self.state.get("R", self.init_rate)
        # 参数已在初始化时验证并设置为属性，直接访问
        alpha = float(self.alpha)  # type: ignore[attr-defined]
        byte_counter_B = int(self.byte_counter_B)  # type: ignore[attr-defined]
        byte_counter = int(self.state.get("byte_counter", 0))
        
        # Rate Increase on Byte (RIN)
        if ack and hasattr(ack, 'bytes_B'):
            bytes_acked = int(ack.bytes_B or 0)
            byte_counter += bytes_acked
            
            # 达到阈值时触发RIN
            if byte_counter >= byte_counter_B:
                # RIN：按alpha增量增加速率
                R = R + alpha
                R = self.clamp(R)
                # 重置字节计数器
                byte_counter = 0
            
            self.state["byte_counter"] = byte_counter
        
        self.state["R"] = R
        return R
    
    def on_cnp(self, **kw) -> float:
        """处理CNP：执行Fast Reaction（快速反应）。
        
        Fast Reaction是DCQCN的核心机制：
        - 收到CNP时立即乘法递减（gamma因子，比beta更激进）
        - 这是DCQCN快速响应拥塞的关键
        
        例如：gamma=0.5时，速率减半；gamma=0.75时，速率减为75%
        """
        cnp = kw.get('cnp')
        R = self.state.get("R", self.init_rate)
        # 参数已在初始化时验证并设置为属性，直接访问
        gamma = float(self.gamma)  # type: ignore[attr-defined]
        
        # Fast Reaction：使用gamma因子乘法递减
        # gamma通常比beta更激进（如0.5 vs 0.8），确保快速响应拥塞
        md_factor = gamma
        
        # 可选：根据CNP的ce_count调整减速强度
        if cnp and hasattr(cnp, 'ce_count') and cnp.ce_count > 1:
            # 如果CNP携带多个CE标记，可以进一步减速
            # 例如：对每个额外的CE标记，再乘以0.9
            md_factor = gamma * (0.9 ** min(cnp.ce_count - 1, 3))
        
        R = R * md_factor
        self.state["R"] = self.clamp(R)
        return self.state["R"]
    
    def on_bytes(self, now_us: float, acked_bytes: int, **kw) -> float:
        """处理确认的字节：更新字节计数器（用于RIN）。
        
        这个方法可以被Flow定期调用，用于更新字节计数器。
        实际上，RIN主要在on_ack中处理，这里提供接口以保持兼容。
        """
        R = self.state.get("R", self.init_rate)
        # 参数已在初始化时验证并设置为属性，直接访问
        alpha = float(self.alpha)  # type: ignore[attr-defined]
        byte_counter_B = int(self.byte_counter_B)  # type: ignore[attr-defined]
        byte_counter = int(self.state.get("byte_counter", 0))
        
        byte_counter += int(acked_bytes)
        if byte_counter >= byte_counter_B:
            R = R + alpha
            R = self.clamp(R)
            byte_counter = 0
        
        self.state["byte_counter"] = byte_counter
        self.state["R"] = R
        return R

# =============================================================================
# AIMD（：基于RTT的拥塞控制算法
# =============================================================================
class AIMDController(CongestionController):
    """AIMD (Additive Increase Multiplicative Decrease) 拥塞控制算法。
    
    AIMD是经典的拥塞控制算法，主要特点：
    1. Additive Increase（加性增）：RTT正常时，按固定增量增加速率
    2. Multiplicative Decrease（乘性减）：RTT超过阈值或收到CNP时，按比例减少速率
    
    参数说明：
    - Ai_bps: AI增量（bps），通常10-50Mbps
    - Md: MD因子（0-1），通常0.8-0.9，表示保留原速率的比例
    - base_rtt_us: 基础RTT（微秒），用于参考
    - target_rtt_us: 目标RTT（微秒），超过此值触发MD
    - cnp_md: CNP的MD因子（0-1），通常比ACK的MD更激进（如0.75 vs 0.8）
    """
    # 类型注解：这些属性通过__init__中的setattr注入
    Ai_bps: float
    Md: float
    base_rtt_us: float
    target_rtt_us: float
    cnp_md: float
    
    def __init__(self,
                 Rmin: float,
                 Rmax: float,
                 init_rate: Optional[float] = None,
                 *,
                 Ai_bps: float = 10e6,
                 Md: float = 0.8,
                 base_rtt_us: float = 50.0,
                 target_rtt_us: float = 100.0,
                 cnp_md: float = 0.75,
                 ) -> None:
        # 参数验证
        if Ai_bps <= 0:
            raise ValueError(f"Ai_bps must be > 0, got {Ai_bps}")
        if not (0 < Md <= 1):
            raise ValueError(f"Md must be in (0, 1], got {Md}")
        if not (0 < cnp_md <= 1):
            raise ValueError(f"cnp_md must be in (0, 1], got {cnp_md}")
        if target_rtt_us <= 0:
            raise ValueError(f"target_rtt_us must be > 0, got {target_rtt_us}")
        if base_rtt_us < 0:
            raise ValueError(f"base_rtt_us must be >= 0, got {base_rtt_us}")
        
        super().__init__(Rmin, Rmax, init_rate,
                         Ai_bps=Ai_bps, Md=Md, base_rtt_us=base_rtt_us,
                         target_rtt_us=target_rtt_us, cnp_md=cnp_md)
        self.state.update({
            "R": self.init_rate,
        })
    
    def on_ack(self, rtt_us: float, **kw) -> float:
        """基于RTT的AIMD：RTT超过阈值时触发MD，否则AI。"""
        R = self.state.get("R", self.init_rate)
        # 参数已在初始化时验证并设置为属性，直接访问
        target_rtt = float(self.target_rtt_us)  # type: ignore[attr-defined]
        Ai = float(self.Ai_bps)  # type: ignore[attr-defined]
        Md = float(self.Md)  # type: ignore[attr-defined]
        
        if rtt_us <= target_rtt:
            # Additive Increase：按固定增量增加
            R = R + Ai
        else:
            # Multiplicative Decrease：按比例减少
            R = R * Md
        self.state["R"] = self.clamp(R)
        return self.state["R"]
    
    def on_cnp(self, **kw) -> float:
        """CNP触发立即的Multiplicative Decrease（MD）。
        
        CNP的MD通常比ACK的MD更激进，确保快速响应拥塞。
        """
        R = self.state.get("R", self.init_rate)
        # 参数已在初始化时验证并设置为属性，直接访问
        cnp_md = float(self.cnp_md)  # type: ignore[attr-defined]
        R = R * cnp_md
        self.state["R"] = self.clamp(R)
        return self.state["R"]

# =============================================================================
# Swift算法：基于RTT的快速拥塞控制
# =============================================================================
class SwiftController(CongestionController):
    """Swift拥塞控制算法。
    
    Swift是Facebook提出的数据中心拥塞控制算法，主要特点：
    1. 基于RTT的快速响应
    2. 使用目标RTT（target_rtt）作为拥塞信号
    3. 快速增加和减少速率
    
    参数说明：
    - Ai_bps: AI增量（bps），通常50Mbps
    - Md: MD因子（0-1），通常0.8，表示保留原速率的比例
    - target_rtt_us: 目标RTT（微秒），超过此值触发MD
    - base_rtt_us: 基础RTT（微秒），用于参考
    - cnp_md: CNP的MD因子（0-1），通常0.7，比ACK的MD更激进
    """
    # 类型注解
    Ai_bps: float
    Md: float
    target_rtt_us: float
    base_rtt_us: float
    cnp_md: float
    
    def __init__(self,
                 Rmin: float,
                 Rmax: float,
                 init_rate: Optional[float] = None,
                 *,
                 Ai_bps: float = 50e6,  # Swift通常使用更大的AI增量
                 Md: float = 0.8,
                 target_rtt_us: float = 50.0,  # Swift目标RTT通常较小
                 base_rtt_us: float = 20.0,
                 cnp_md: float = 0.7,  # CNP的MD更激进
                 ) -> None:
        # 参数验证
        if Ai_bps <= 0:
            raise ValueError(f"Ai_bps must be > 0, got {Ai_bps}")
        if not (0 < Md <= 1):
            raise ValueError(f"Md must be in (0, 1], got {Md}")
        if not (0 < cnp_md <= 1):
            raise ValueError(f"cnp_md must be in (0, 1], got {cnp_md}")
        if target_rtt_us <= 0:
            raise ValueError(f"target_rtt_us must be > 0, got {target_rtt_us}")
        if base_rtt_us < 0:
            raise ValueError(f"base_rtt_us must be >= 0, got {base_rtt_us}")
        
        super().__init__(Rmin, Rmax, init_rate,
                         Ai_bps=Ai_bps, Md=Md, target_rtt_us=target_rtt_us,
                         base_rtt_us=base_rtt_us, cnp_md=cnp_md)
        self.state.update({
            "R": self.init_rate,
        })
    
    def on_ack(self, rtt_us: float, **kw) -> float:
        """基于RTT的Swift：RTT超过阈值时触发MD，否则AI。"""
        R = self.state.get("R", self.init_rate)
        target_rtt = float(self.target_rtt_us)  
        Ai = float(self.Ai_bps)  
        Md = float(self.Md) 
        
        if rtt_us <= target_rtt:
            # Additive Increase：按固定增量增加
            R = R + Ai
        else:
            # Multiplicative Decrease：按比例减少
            R = R * Md
        self.state["R"] = self.clamp(R)
        return self.state["R"]
    
    def on_cnp(self, **kw) -> float:
        """CNP触发立即的Multiplicative Decrease（MD）。"""
        R = self.state.get("R", self.init_rate)
        cnp_md = float(self.cnp_md)  # type: ignore[attr-defined]
        R = R * cnp_md
        self.state["R"] = self.clamp(R)
        return self.state["R"]

# =============================================================================
# Timely算法：基于RTT斜率的拥塞控制
# =============================================================================
class TimelyController(CongestionController):
    """Timely拥塞控制算法。
    
    Timely是Google提出的基于RTT斜率的拥塞控制算法，主要特点：
    1. 基于RTT的斜率（RTT变化率）检测拥塞
    2. 使用目标RTT和最小RTT
    3. 快速响应RTT变化
    
    参数说明：
    - Ai_bps: AI增量（bps），通常50Mbps
    - Md: MD因子（0-1），通常0.75，表示保留原速率的比例
    - target_rtt_us: 目标RTT（微秒）
    - base_rtt_us: 基础RTT（最小RTT，微秒）
    - rtt_gradient_threshold: RTT梯度阈值，超过此值触发MD
    - cnp_md: CNP的MD因子（0-1），通常0.7
    """
    # 类型注解
    Ai_bps: float
    Md: float
    target_rtt_us: float
    base_rtt_us: float
    rtt_gradient_threshold: float
    cnp_md: float
    
    def __init__(self,
                 Rmin: float,
                 Rmax: float,
                 init_rate: Optional[float] = None,
                 *,
                 Ai_bps: float = 50e6,
                 Md: float = 0.75,
                 target_rtt_us: float = 50.0,
                 base_rtt_us: float = 20.0,
                 rtt_gradient_threshold: float = 0.1,  # RTT梯度阈值（相对base_rtt的比例）
                 cnp_md: float = 0.7,
                 ) -> None:
        # 参数验证
        if Ai_bps <= 0:
            raise ValueError(f"Ai_bps must be > 0, got {Ai_bps}")
        if not (0 < Md <= 1):
            raise ValueError(f"Md must be in (0, 1], got {Md}")
        if not (0 < cnp_md <= 1):
            raise ValueError(f"cnp_md must be in (0, 1], got {cnp_md}")
        if target_rtt_us <= 0:
            raise ValueError(f"target_rtt_us must be > 0, got {target_rtt_us}")
        if base_rtt_us < 0:
            raise ValueError(f"base_rtt_us must be >= 0, got {base_rtt_us}")
        if rtt_gradient_threshold < 0:
            raise ValueError(f"rtt_gradient_threshold must be >= 0, got {rtt_gradient_threshold}")
        
        super().__init__(Rmin, Rmax, init_rate,
                         Ai_bps=Ai_bps, Md=Md, target_rtt_us=target_rtt_us,
                         base_rtt_us=base_rtt_us, rtt_gradient_threshold=rtt_gradient_threshold,
                         cnp_md=cnp_md)
        self.state.update({
            "R": self.init_rate,
            "last_rtt_us": base_rtt_us,  # 上次RTT
            "rtt_gradient": 0.0,  # RTT梯度（变化率）
        })
    
    def on_ack(self, rtt_us: float, **kw) -> float:
        """基于RTT斜率的Timely：检测RTT梯度并调整速率。"""
        R = self.state.get("R", self.init_rate)
        target_rtt = float(self.target_rtt_us)  # type: ignore[attr-defined]
        base_rtt = float(self.base_rtt_us)  # type: ignore[attr-defined]
        Ai = float(self.Ai_bps)  # type: ignore[attr-defined]
        Md = float(self.Md)  # type: ignore[attr-defined]
        threshold = float(self.rtt_gradient_threshold)  # type: ignore[attr-defined]
        
        last_rtt = self.state.get("last_rtt_us", base_rtt)
        
        # 计算RTT梯度（相对base_rtt的变化率）
        if base_rtt > 0:
            rtt_gradient = (rtt_us - base_rtt) / base_rtt
            self.state["rtt_gradient"] = rtt_gradient
        else:
            rtt_gradient = 0.0
        
        # 更新上次RTT
        self.state["last_rtt_us"] = rtt_us
        
        # 判断拥塞：RTT超过目标或RTT梯度超过阈值
        if rtt_us > target_rtt or rtt_gradient > threshold:
            # Multiplicative Decrease：按比例减少
            R = R * Md
        else:
            # Additive Increase：按固定增量增加
            R = R + Ai
        
        self.state["R"] = self.clamp(R)
        return self.state["R"]
    
    def on_cnp(self, **kw) -> float:
        """CNP触发立即的Multiplicative Decrease（MD）。"""
        R = self.state.get("R", self.init_rate)
        cnp_md = float(self.cnp_md)  # type: ignore[attr-defined]
        R = R * cnp_md
        self.state["R"] = self.clamp(R)
        return self.state["R"]

# =============================================================================
# RoCC 端点控制器：聚合交换机 CP 的公平速率（min）并与内层算法联合
# =============================================================================
class RoCCEndpointController(CongestionController):
    """RoCC端点控制器：聚合交换机CP的公平速率（min）并与内层算法联合。
    
    这是一个包装器控制器，将RoCC反馈与内层拥塞控制算法（如DCQCN/AIMD）结合。
    工作方式：
    1. 内层算法正常计算速率
    2. 与接收到的RoCC公平速率上限取min
    3. 应用floor下限（确保最低速率）
    
    参数说明：
    - inner: 内层拥塞控制算法（如DCQCNController或AIMDController）
    - floor_bps: 最低速率下限（bps），通常1Mbps
    - decay_us: 衰减时间（微秒），用于过期反馈的清理（当前未使用）
    """
    # 类型注解：这些属性通过__init__中的setattr注入
    floor_bps: float
    decay_us: float
    inner: Optional[CongestionController]
    
    def __init__(self,
                 Rmin: float,
                 Rmax: float,
                 init_rate: Optional[float] = None,
                 *,
                 inner: Optional[CongestionController] = None,
                 floor_bps: float = 1e6,
                 decay_us: float = 0.0) -> None:
        # 参数验证
        if floor_bps < 0:
            raise ValueError(f"floor_bps must be >= 0, got {floor_bps}")
        if floor_bps > Rmax:
            warnings.warn(f"floor_bps ({floor_bps}) > Rmax ({Rmax}), may prevent rate reduction", UserWarning)
        if decay_us < 0:
            raise ValueError(f"decay_us must be >= 0, got {decay_us}")
        
        super().__init__(Rmin, Rmax, init_rate, floor_bps=floor_bps, decay_us=decay_us)
        self.inner = inner
        self.state.update({
            "R": self.init_rate,
            "R_cp_min": float("inf"),   # 当前有效的 CP 上限（取所有未过期反馈的 min）
            "cp_map": {},               # cp_id -> (F_bps, expire_ts_us)
        })
    
    def start(self, sim: Any) -> None:
        """启动控制器：转发给内层控制器（如果存在）。"""
        super().start(sim)
        if self.inner is not None:
            self.inner.start(sim)
    
    def stop(self, sim: Any) -> None:
        """停止控制器：转发给内层控制器（如果存在）。"""
        super().stop(sim)
        if self.inner is not None:
            self.inner.stop(sim)

    # 下列回调都遵循：先调用 inner（若有），再与 R_cp_min 取 min，最后 clamp+floor
    def _combine(self, R_alg: float) -> float:
        """组合内层算法速率与RoCC反馈速率，应用floor下限。
        
        :param R_alg: 内层算法计算的速率
        :return: 最终的速率（已应用RoCC上限和floor下限）
        """
        # 参数已在初始化时验证并设置为属性，直接访问
        floor_bps = float(self.floor_bps)  # type: ignore[attr-defined]
        R_cp_min = float(self.state.get("R_cp_min", float("inf")))
        # 取内层算法速率和RoCC反馈上限的最小值
        R_allow = min(float(R_alg), R_cp_min)
        # 应用floor下限，然后clamp到[Rmin, Rmax]
        R_final = self.clamp(max(floor_bps, R_allow))
        self.state["R"] = R_final
        return R_final

    def reset(self, sim: Optional[Any] = None) -> None:
        """重置RoCC端点控制器状态（包括转发给内层控制器）。
        
        :param sim: 可选的Sim实例，用于停止定时器。注意：基类reset不接受参数，所以这里需要特殊处理。
        """
        # 停止定时器（如果提供了sim）
        if sim is not None:
            self.stop(sim)
        # 转发给内层控制器（如果内层控制器也支持reset方法）
        if self.inner is not None and hasattr(self.inner, 'reset'):
            # 检查内层控制器的reset方法签名
            import inspect
            try:
                sig = inspect.signature(self.inner.reset)
                params = list(sig.parameters.keys())
                # 如果reset方法接受sim参数（除了self），则传入
                if len(params) > 1 or (len(params) == 1 and params[0] != 'self'):
                    # 内层控制器也接受sim参数
                    if sim is not None:
                        self.inner.reset(sim)  # type: ignore[call-arg]
                    else:
                        self.inner.reset()  # type: ignore[call-arg]
                else:
                    # 内层控制器不接受sim参数
                    self.inner.reset()
            except (ValueError, TypeError):
                # 如果无法检查签名，尝试无参数调用
                self.inner.reset()
        # 重置状态（基类reset不接受参数）
        super().reset()
        self.state.update({
            "R_cp_min": float("inf"),
            "cp_map": {},
        })
    
    def on_ack(self, rtt_us: float, **kw) -> float:
        """处理ACK：转发给内层控制器（如果存在），然后应用RoCC限制。"""
        R_alg = self.inner.on_ack(rtt_us, **kw) if self.inner else self.state.get("R", self.init_rate)
        return self._combine(R_alg)

    def on_cnp(self, **kw) -> float:
        """处理CNP：转发给内层控制器（如果存在），然后应用RoCC限制。"""
        R_alg = self.inner.on_cnp(**kw) if self.inner else self.state.get("R", self.init_rate)
        return self._combine(R_alg)

    def on_bytes(self, now_us: float, acked_bytes: int, **kw) -> float:
        """处理确认的字节：转发给内层控制器（如果存在），然后应用RoCC限制。
        
        同时清理过期的CP反馈（轻量级维护）。
        """
        R_alg = self.inner.on_bytes(now_us, acked_bytes, **kw) if self.inner else self.state.get("R", self.init_rate)
        # 同时在此清理过期的 CP 反馈（轻量）
        self._recalc_min(now_us)
        return self._combine(R_alg)

    # RoCC 反馈（来自交换机 CP）
    def on_rocc_feedback(self, cp_id: Any, fair_rate_bps: float, ttl_us: float, now_us: float) -> None:
        """接收RoCC反馈：更新CP反馈映射并重新计算最小公平速率上限。
        
        :param cp_id: 拥塞点标识
        :param fair_rate_bps: 公平速率上限（bps）
        :param ttl_us: 生存时间（微秒）
        :param now_us: 当前时间（微秒）
        """
        cp = self.state.setdefault("cp_map", {})
        cp[cp_id] = (float(fair_rate_bps), float(now_us) + float(ttl_us))
        self._recalc_min(now_us)

    def _recalc_min(self, now_us: float) -> None:
        """重新计算最小公平速率上限（清理过期反馈）。
        
        :param now_us: 当前时间（微秒）
        """
        cp = self.state.get("cp_map", {})
        m = float("inf")
        stale = []
        for cpid, (F, exp) in cp.items():
            if float(now_us) > float(exp):
                # 反馈已过期，标记为待删除
                stale.append(cpid)
            else:
                # 反馈仍有效，更新最小值
                m = min(m, float(F))
        # 清理过期的反馈
        for cpid in stale:
            del cp[cpid]
        # 更新最小公平速率上限（如果没有任何有效反馈，则为inf）
        self.state["R_cp_min"] = m

# =============================================================================
# RoCC 交换机端口控制点（CP）：周期读取队列并估计公平速率，向近端活跃流下发反馈
# =============================================================================
@dataclass
class RoCCCongestionPoint:
    cp_id: str
    port: Port
    T_us: float = 50.0         # 周期
    Qref_B: int = 128 * 1024   # 参考队列
    alpha: float = 0.5         # PI 比例（对偏差）
    beta: float = 0.25         # PI 比例（对斜率）
    Fmin_bps: float = 10e9
    Fmax_bps: float = 100e9
    Qmax_B: int = 512 * 1024   # 过大阈值（触发 MD）
    Qmid_B: int = 128 * 1024   # 增长过快阈值（触发 MD）
    fanout: int = 8            # 每周期反馈的流数上限

    # 运行态
    F_bps: float = field(default=100e9)
    Qold_B: int = field(default=0)
    recent_flows: Dict[Any, float] = field(default_factory=dict)  # flow_id -> last_seen_ts_us

    # 供交换机在转发 DATA 时调用：记录经过此端口的活跃流（近 T 窗）
    def on_egress_data(self, frm, now_us: float) -> None:
        try:
            fid = getattr(frm, "flow_id", None)
            if fid is not None:
                self.recent_flows[fid] = float(now_us)
        except Exception:
            pass

    # tick：由 Sim 周期触发。send_feedback 回调由上层提供，负责把 fb 报文送回源端。
    def tick(self, now_us: float, send_feedback: Callable[[Any, RoCCFeedback], None]) -> float:
        # 读取队列长度（字节）
        try:
            # Port.queue_bytes()方法返回队列字节数
            Qcur = int(self.port.queue_bytes())  # type: ignore
        except Exception:
            Qcur = 0
        F = float(self.F_bps)
        # 过阈：乘性减小
        if Qcur >= int(self.Qmax_B) and F > float(self.Fmin_bps):
            F = max(float(self.Fmin_bps), F / 2.0)
        elif (Qcur - int(self.Qold_B)) >= int(self.Qmid_B) and F > float(self.Fmin_bps):
            F = max(float(self.Fmin_bps), F / 2.0)
        else:
            # 简化 PI：F = F - α*(Q - Qref) - β*(Q - Qold)
            F = F - float(self.alpha) * (Qcur - int(self.Qref_B)) - float(self.beta) * (Qcur - int(self.Qold_B))
            F = min(max(float(self.Fmin_bps), F), float(self.Fmax_bps))
        self.Qold_B = Qcur
        self.F_bps = F
        # 选取近 2T 窗内的活跃流作为反馈目标
        horizon = float(self.T_us) * 2.0
        active: List[Any] = [fid for fid, ts in self.recent_flows.items() if (float(now_us) - float(ts)) <= horizon]
        # 最多下发 fanout 条反馈
        for fid in active[: max(0, int(self.fanout))]:
            # RoCCFeedback的ptype在__post_init__中自动设置，不需要传入
            fb = RoCCFeedback(flow_id=fid, cp_id=self.cp_id, fair_rate_bps=F, ttl_us=float(self.T_us) * 2.0,
                              size_B=64, prio=0)
            send_feedback(fid, fb)
        return F
