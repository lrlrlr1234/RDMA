"""
Sim (事件调度器 / 仿真时钟)

统一参数与单位规范：
- 所有时间相关参数与字段统一使用微秒（us）后缀，类型为 float。
- 调度 API 统一：
    schedule_at(ts_us)
    schedule_after(delta_us)
    schedule_every(period_us, start_us=None)
    schedule_next_tick(fn)
    cancel(eid)
    run_until(T_end_us)
    run_for(delta_us)
- 事件回调签名自由（*args, **kwargs），无返回值约束。
- 采用最小堆（按 ts_us, prio, seq 排序）保证确定性执行顺序。
- 支持周期事件（每个周期在回调执行后重新排队）。
- 提供节流 next_tick 步长 tick_step_us，避免 0 时间忙等。

与其他模块的接口约定：
- Flow / Host / Switch / Port / RoCC 控制点等模块在回调中可以安全地调用调度 API，
  Sim 对回调中的再次调度是可重入的。
- 日志与指标采集：在回调中调用 MetricsCollector 即可；Sim 不关心指标内容。

依赖：仅标准库。
"""
from __future__ import annotations
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional, Tuple, Any
import heapq
import itertools
import logging
import random

# ---------------------------------------------------------------------------
# 统一时间常量（仅供阅读换算；内部一律使用微秒）
# ---------------------------------------------------------------------------
US: float = 1.0
MS: float = 1_000.0
SEC: float = 1_000_000.0
NS: float = 1e-3  # 纳秒 → 微秒

# ---------------------------------------------------------------------------
# 事件数据结构
# ---------------------------------------------------------------------------
@dataclass(order=True)
class _QItem:
    """队列条目（用于最小堆排序）
    排序键：ts_us → prio → seq。
    """
    ts_us: float
    prio: int
    seq: int
    eid: int = field(compare=False)


@dataclass
class Event:
    """事件对象（供内部索引与取消使用）"""
    eid: int
    ts_us: float
    fn: Callable[..., None]
    args: Tuple[Any, ...] = field(default_factory=tuple)
    kwargs: Dict[str, Any] = field(default_factory=dict)
    periodic: bool = False
    period_us: float = 0.0
    prio: int = 0
    name: str = ""
    cancelled: bool = False


class Sim:
    """离散事件仿真器（微秒时钟）"""

    def __init__(self,
                 tick_step_us: float = 0.0,
                 seed: Optional[int] = None,
                 logger: Optional[logging.Logger] = None) -> None:
        """
        :param tick_step_us: schedule_next_tick 的最小步长（微秒）。
                             建议 0~5us；为 0 时允许同一时间戳追加事件。
        :param seed:         随机数种子（供上层模块共享，可通过 sim.random 使用）。
        :param logger:       可选日志器；默认使用模块级 logger。
        """
        self._now_us: float = 0.0
        self.tick_step_us: float = float(tick_step_us)
        self._heap: List[_QItem] = []
        self._events: Dict[int, Event] = {}
        self._eid_gen = itertools.count(1)
        self._seq_gen = itertools.count(1)
        self._running: bool = False
        self._executed: int = 0
        self.random = random.Random(seed)
        self.log = logger or logging.getLogger("Sim")
        if not self.log.handlers:
            logging.basicConfig(level=logging.INFO,
                                format='%(asctime)s [%(levelname)s] %(name)s: %(message)s')

    # ----------------------------- 属性 -----------------------------------
    @property
    def now(self) -> float:
        """当前仿真时刻（微秒）。"""
        return self._now_us

    @property
    def executed(self) -> int:
        """累计执行的事件数量。"""
        return self._executed

    # ----------------------------- 调度 API -------------------------------
    def schedule_at(self, ts_us: float, fn: Callable[..., None],
                    *args: Any, prio: int = 0, name: Optional[str] = None,
                    **kwargs: Any) -> int:
        """在绝对时刻 ts_us 调度一个事件。
        :return: 事件 ID（eid）。
        """
        if ts_us < self._now_us:
            # 允许回拨到当前时间（保持因果），同时告警以便排查
            self.log.debug("schedule_at: ts_us(%.3f) < now(%.3f)，将按当前 now 执行",
                           ts_us, self._now_us)
            ts_us = self._now_us
        eid = next(self._eid_gen)
        ev = Event(eid=eid, ts_us=float(ts_us), fn=fn, args=args, kwargs=kwargs,
                   prio=int(prio), name=name or getattr(fn, "__name__", "evt"))
        self._events[eid] = ev
        qi = _QItem(ts_us=ev.ts_us, prio=ev.prio, seq=next(self._seq_gen), eid=eid)
        heapq.heappush(self._heap, qi)
        return eid

    def schedule_after(self, delta_us: float, fn: Callable[..., None],
                        *args: Any, prio: int = 0, name: Optional[str] = None,
                        **kwargs: Any) -> int:
        """在 delta_us 之后调度事件。"""
        return self.schedule_at(self._now_us + float(delta_us), fn,
                                *args, prio=prio, name=name, **kwargs)

    def schedule_every(self, period_us: float, fn: Callable[..., None],
                       *args: Any, start_us: Optional[float] = None,
                       prio: int = 0, name: Optional[str] = None,
                       **kwargs: Any) -> int:
        """调度周期事件（首次在 start_us 或 now 后 period 执行）。"""
        if period_us <= 0:
            raise ValueError("period_us must be > 0")
        first_ts = self._now_us + period_us if start_us is None else float(start_us)
        eid = next(self._eid_gen)
        ev = Event(eid=eid, ts_us=first_ts, fn=fn, args=args, kwargs=kwargs,
                   periodic=True, period_us=float(period_us), prio=int(prio),
                   name=name or getattr(fn, "__name__", "evt"))
        self._events[eid] = ev
        qi = _QItem(ts_us=ev.ts_us, prio=ev.prio, seq=next(self._seq_gen), eid=eid)
        heapq.heappush(self._heap, qi)
        return eid

    def schedule_next_tick(self, fn: Callable[..., None],
                           *args: Any, prio: int = 0, name: Optional[str] = None,
                           **kwargs: Any) -> int:
        """在下一个“逻辑 tick”调度事件。
        tick_step_us=0 时，事件将与当前时刻并列入队，靠 seq 保序；
        >0 时，事件被安排到 now + tick_step_us，避免 0 时间忙等。
        """
        ts = self._now_us + (self.tick_step_us if self.tick_step_us > 0 else 0.0)
        return self.schedule_at(ts, fn, *args, prio=prio, name=name, **kwargs)

    def cancel(self, eid: int) -> bool:
        """取消已调度事件。返回是否找到并标记取消。"""
        ev = self._events.get(eid)
        if not ev or ev.cancelled:
            return False
        ev.cancelled = True
        return True

    # ----------------------------- 运行控制 -------------------------------
    def run_until(self, T_end_us: float) -> None:
        """运行至指定绝对时间（含等于）。"""
        if T_end_us < self._now_us:
            return
        self._running = True
        try:
            while self._heap and self._running:
                top = self._heap[0]
                if top.ts_us > T_end_us:
                    # 前移时钟到结束时刻（允许外部在结束时刻观察状态）
                    self._now_us = float(T_end_us)
                    break
                heapq.heappop(self._heap)
                ev = self._events.get(top.eid)
                if not ev or ev.cancelled:
                    # 丢弃已取消或不存在的事件
                    continue
                # 前移时钟并执行
                self._now_us = float(top.ts_us)
                try:
                    ev.fn(*ev.args, **ev.kwargs)
                except Exception as e:
                    # 回调异常不中断仿真，但记录日志
                    self.log.exception("Event[%s] raised: %s", ev.name or ev.eid, e)
                self._executed += 1
                # 周期事件：重新入队
                if ev.periodic and not ev.cancelled:
                    # 周期基于“实际执行时刻”递推，避免累积漂移。
                    ev.ts_us = self._now_us + ev.period_us
                    qi = _QItem(ts_us=ev.ts_us, prio=ev.prio, seq=next(self._seq_gen), eid=ev.eid)
                    heapq.heappush(self._heap, qi)
                else:
                    # 一次性事件执行后从索引移除，释放引用
                    self._events.pop(ev.eid, None)
        finally:
            self._running = False

    def run_for(self, delta_us: float) -> None:
        """相对当前时间运行 delta_us。"""
        self.run_until(self._now_us + float(delta_us))

    def stop(self) -> None:
        """请求尽快停止（当前事件结束后停止）。"""
        self._running = False

    # ----------------------------- 实用方法 -------------------------------
    def has_pending(self) -> bool:
        return bool(self._heap)

    def pending_count(self) -> int:
        return len(self._heap)

    def clear(self) -> None:
        """清空事件队列（通常在 teardown 中调用）。"""
        self._heap.clear()
        self._events.clear()
        self._running = False


# ---------------------------------------------------------------------------
# 示例：如何与 Fat-Tree 拓扑（fat_tree_network.py）协同
# ---------------------------------------------------------------------------
# 说明：Sim 独立于拓扑；要与用户提供的 fat_tree_network.py 一起使用，
# 只需在构建拓扑后，用 Sim 调度周期性任务（如 RoCC CP tick、端口出队等）。
# 下面提供占位式的 hook 函数，展示统一单位与 API 的用法。


def schedule_rocc_cp_ticks(sim: Sim, switches: Dict[str, Any], period_us: float) -> Dict[str, int]:
    """为每台交换机调度 RoCC 控制点周期 tick。
    :param switches: switch_id -> Switch 对象，需实现 cp_tick_all() 方法（2.7 章节）。
    :return: switch_id -> eid（便于取消）。
    """
    eids: Dict[str, int] = {}
    for sw_id, sw in switches.items():
        eid = sim.schedule_every(period_us, sw.cp_tick_all, name=f"cp_tick@{sw_id}")
        eids[sw_id] = eid
    return eids


def schedule_burst_traffic(sim: Sim, trigger_time_us: float, 
                           burst_handler: Callable[[], None],
                           name: str = "burst_traffic") -> int:
    """调度突发流量事件（离散事件）。
    
    这是一个通用的离散事件调度函数，用于在指定时间触发突发流量。
    突发流量的具体逻辑由 burst_handler 回调函数实现。
    
    :param sim: Sim 实例
    :param trigger_time_us: 触发时间（微秒），相对于仿真开始时间
    :param burst_handler: 突发流量处理回调函数（无参数，无返回值）
    :param name: 事件名称（用于日志和调试）
    :return: 事件 ID（eid），可用于取消事件
    """
    return sim.schedule_at(trigger_time_us, burst_handler, name=name)


# ---------------------------------------------------------------------------
# 自检：直接运行本文件进行最小单元测试
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    logging.getLogger("Sim").setLevel(logging.DEBUG)
    sim = Sim(tick_step_us=0.0, seed=42)

    def say(msg: str) -> None:
        print(f"t={sim.now:.1f}us: {msg}")

    # 一次性事件
    sim.schedule_at(10.0, say, "A@10us")
    # after + next_tick（与当前时刻并列）
    sim.schedule_after(5.0, say, "B@5us")
    sim.schedule_next_tick(say, "C@next_tick")
    # 周期事件
    count = {"n": 0}

    def periodic():
        count["n"] += 1
        say(f"P#{count['n']}")
        if count["n"] >= 3:
            # 运行 3 次后取消自身
            # 由于我们没有持有 eid，这里查找最近的周期事件并取消（示例用途）
            to_cancel = [e.eid for e in sim._events.values() if e.periodic]
            for eid in to_cancel:
                sim.cancel(eid)

    sim.schedule_every(7.0, periodic, name="periodic@7us")

    # 运行 30us
    sim.run_until(30.0)
    print(f"executed={sim.executed}, pending={sim.pending_count()}, now={sim.now}us")
