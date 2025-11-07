"""
MetricsCollector / Logger（统一参数版）

统一规范：
- 时间：统一微秒（*_us）
- 大小：统一字节（*_B）
- 速率：统一 bps（*_bps）

职责：
- 低开销采样与事件记录：队列、RTT、PFC、吞吐、速率轨迹
- 采样节流：按 step（微秒）抽样，减少高频写入
- 导出：CSV 固定支持；Parquet 若系统安装 pandas+pyarrow 则可选

与其他模块的对接：
- Link/Port/Queue：调用 record_queue / record_pfc
- Host/Flow：调用 record_rtt / record_throughput / record_rate
- ExperimentRunner：可 schedule 周期 flush（或结束统一 export_*）

线程/并发：假设由单线程仿真驱动（Sim 的事件循环），因此无需锁。
"""
from __future__ import annotations
from dataclasses import dataclass, field, asdict
from typing import Any, Dict, List, Optional, Tuple
import csv
import json
import os
import time

# ------------------------------- 配置体 ---------------------------------------
@dataclass
class MetricsConfig:
    queue_sample_step_us: float = 0.0    # 0 = 不节流，来一条记一条
    rate_sample_step_us: float = 0.0
    hist_rtt_bins_us: List[float] = field(default_factory=lambda: [5,10,20,30,40,50,75,100,150,200,400,800])
    flush_every_us: float = 0.0          # 0 = 仅结束导出（不在本类内调度）
    out_dir: str = "./out"
    export_format: str = "csv"          # "csv" | "parquet"
    run_id: str = "exp"

# ------------------------------- 数据结构 -------------------------------------
@dataclass
class TimeSeriesBuffer:
    step_us: float = 0.0
    last_ts_us: Dict[Any, float] = field(default_factory=dict)
    series: Dict[Any, List[Tuple[float, float]]] = field(default_factory=dict)  # key -> [(ts_us, value)]
    def append(self, key: Any, ts_us: float, value: float) -> None:
        if self.step_us > 0:
            last = self.last_ts_us.get(key, -1e18)
            if ts_us - last < self.step_us:
                return
            self.last_ts_us[key] = ts_us
        self.series.setdefault(key, []).append((float(ts_us), float(value)))

@dataclass
class Histogram:
    bins_us: List[float]
    counts: List[int] = field(init=False)
    def __post_init__(self):
        self.counts = [0 for _ in range(len(self.bins_us) + 1)]  # 最后一格为 overflow
    def add(self, v_us: float) -> None:
        v = float(v_us)
        for i, b in enumerate(self.bins_us):
            if v <= b:
                self.counts[i] += 1
                return
        self.counts[-1] += 1
    def as_rows(self) -> List[Tuple[str, int]]:
        rows: List[Tuple[str, int]] = []
        last = 0.0
        for i, b in enumerate(self.bins_us):
            rows.append((f"{last}-{b}", self.counts[i]))
            last = b
        rows.append((f">{self.bins_us[-1] if self.bins_us else 0}", self.counts[-1]))
        return rows

# ------------------------------- 主采集器 -------------------------------------
class MetricsCollector:
    def __init__(self, cfg: Optional[MetricsConfig] = None) -> None:
        self.cfg = cfg or MetricsConfig()
        # 队列：key=(node_id, peer_id, prio) → [(ts_us, bytes_B)]
        self.queue_ts = TimeSeriesBuffer(step_us=self.cfg.queue_sample_step_us)
        # 速率轨迹：key=flow_id → [(ts_us, rate_bps)]
        self.rate_ts = TimeSeriesBuffer(step_us=self.cfg.rate_sample_step_us)
        # PFC 事件：list of dict
        self.pfc_events: List[Dict[str, Any]] = []
        # RTT 样本：按窗口保存，另有直方图
        self.rtt_samples: Dict[Any, List[Tuple[float, float]]] = {}  # flow_id → [(ts_us, rtt_us)]
        self.rtt_hist = Histogram(self.cfg.hist_rtt_bins_us)
        # 吞吐：flow 级别记录分段 bytes 与区间（导出时计算 bps）
        self.tput_intervals: Dict[Any, List[Tuple[float, int]]] = {}  # flow_id → [(interval_us, bytes_B)]
        # FCT（Flow Completion Time）记录
        self.flow_starts: Dict[Any, Tuple[float, int]] = {}  # flow_id → (start_time_us, total_B)
        self.flow_finishes: Dict[Any, Tuple[float, float, int]] = {}  # flow_id → (finish_time_us, fct_us, total_B)
        # ECN标记统计
        self.ecn_marks: Dict[Any, List[Tuple[float, int]]] = {}  # flow_id → [(ts_us, ce_marks_count)]
        # 收敛时间记录
        self.convergence_times: Dict[Any, Tuple[float, float]] = {}  # flow_id → (convergence_time_us, ts_us)
        # 队列统计（用于计算最大值、平均值等）
        self.queue_stats: Dict[Any, List[float]] = {}  # port_id → [bytes_B, ...] 用于统计
        # 队列容量记录（用于计算利用率）
        self.queue_capacities: Dict[Any, int] = {}  # port_id → capacity_B
        # 窗口控制
        self.window_name: Optional[str] = None
        self.window_started: Optional[float] = None

    # ---------------------------- 记录接口 ----------------------------------
    def record_queue(self, port_id: Any, bytes_B: int, ts_us: float) -> None:
        """记录端口队列长度。
        port_id 建议为 (node_id, peer_id, prio) 的元组，或任何可序列化类型。
        """
        self.queue_ts.append(port_id, float(ts_us), float(bytes_B))
        # 同时记录到队列统计中（用于计算最大值、平均值等）
        if port_id not in self.queue_stats:
            self.queue_stats[port_id] = []
        self.queue_stats[port_id].append(float(bytes_B))

    def record_rtt(self, flow_id: Any, rtt_us: float, ts_us: Optional[float] = None) -> None:
        ts = float(ts_us) if ts_us is not None else float('nan')
        self.rtt_samples.setdefault(flow_id, []).append((ts, float(rtt_us)))
        self.rtt_hist.add(float(rtt_us))

    def record_pfc(self, port_id: Any, event: str, ts_us: Optional[float] = None, duration_us: float = 0.0) -> None:
        self.pfc_events.append({
            "port_id": port_id,
            "event": event,
            "ts_us": float(ts_us) if ts_us is not None else float('nan'),
            "duration_us": float(duration_us)
        })

    def record_throughput(self, flow_id: Any, bytes_B: int, interval_us: float) -> None:
        self.tput_intervals.setdefault(flow_id, []).append((float(interval_us), int(bytes_B)))

    def record_rate(self, flow_id: Any, rate_bps: float, ts_us: float) -> None:
        self.rate_ts.append(flow_id, float(ts_us), float(rate_bps))
    
    def record_flow_start(self, flow_id: Any, start_time_us: float, total_B: int) -> None:
        """记录流开始事件（用于FCT计算）。"""
        self.flow_starts[flow_id] = (float(start_time_us), int(total_B))
    
    def record_flow_finish(self, flow_id: Any, finish_time_us: float, fct_us: float, total_B: int) -> None:
        """记录流完成事件和FCT（Flow Completion Time）。"""
        self.flow_finishes[flow_id] = (float(finish_time_us), float(fct_us), int(total_B))
    
    def record_ecn_marks(self, flow_id: Any, ce_marks_count: int, ts_us: float) -> None:
        """记录ECN标记数量。"""
        self.ecn_marks.setdefault(flow_id, []).append((float(ts_us), int(ce_marks_count)))
    
    def record_convergence_time(self, flow_id: Any, convergence_time_us: float, ts_us: float) -> None:
        """记录速率收敛时间。"""
        self.convergence_times[flow_id] = (float(convergence_time_us), float(ts_us))
    
    def record_queue_capacity(self, port_id: Any, capacity_B: int) -> None:
        """记录队列容量（用于计算利用率）。"""
        self.queue_capacities[port_id] = int(capacity_B)

    # ---------------------------- 窗口控制 ----------------------------------
    def start_window(self, name: str, ts_us: Optional[float] = None) -> None:
        self.window_name = name
        self.window_started = float(ts_us) if ts_us is not None else 0.0
        # 清理窗口内数据（保留历史，可按需清空更多）
        self.queue_ts.series.clear(); self.queue_ts.last_ts_us.clear()
        self.rtt_samples.clear(); self.rtt_hist = Histogram(self.cfg.hist_rtt_bins_us)
        self.pfc_events.clear(); self.tput_intervals.clear(); self.rate_ts.series.clear(); self.rate_ts.last_ts_us.clear()
        # 清理新增的数据结构
        self.flow_starts.clear(); self.flow_finishes.clear()
        self.ecn_marks.clear(); self.convergence_times.clear()
        self.queue_stats.clear(); self.queue_capacities.clear()

    def end_window(self, name: Optional[str] = None) -> None:
        # 目前不做额外处理；导出时可带上 window_name
        pass

    # ---------------------------- 导出接口 ----------------------------------
    def export_csv(self, out_dir: Optional[str] = None) -> Dict[str, str]:
        out = self._ensure_dir(out_dir)
        files: Dict[str, str] = {}
        # 队列
        f = os.path.join(out, "queue_timeseries.csv")
        with open(f, "w", newline="") as fp:
            w = csv.writer(fp)
            w.writerow(["port_id", "ts_us", "bytes_B"])
            for key, series in self.queue_ts.series.items():
                for ts, val in series:
                    w.writerow([repr(key), f"{ts:.3f}", int(val)])
        files["queue_timeseries"] = f
        # 速率
        f = os.path.join(out, "rate_timeseries.csv")
        with open(f, "w", newline="") as fp:
            w = csv.writer(fp)
            w.writerow(["flow_id", "ts_us", "rate_bps"])
            for fid, series in self.rate_ts.series.items():
                for ts, val in series:
                    w.writerow([repr(fid), f"{ts:.3f}", f"{val:.3f}"])
        files["rate_timeseries"] = f
        # RTT 样本
        f = os.path.join(out, "rtt_samples.csv")
        with open(f, "w", newline="") as fp:
            w = csv.writer(fp)
            w.writerow(["flow_id", "ts_us", "rtt_us"])
            for fid, samples in self.rtt_samples.items():
                for ts, r in samples:
                    w.writerow([repr(fid), f"{ts:.3f}" if ts == ts else "", f"{r:.3f}"])
        files["rtt_samples"] = f
        # RTT 直方图
        f = os.path.join(out, "rtt_hist.csv")
        with open(f, "w", newline="") as fp:
            w = csv.writer(fp)
            w.writerow(["bucket_us", "count"])
            for b, c in self.rtt_hist.as_rows():
                w.writerow([b, c])
        files["rtt_hist"] = f
        # PFC 事件
        f = os.path.join(out, "pfc_events.csv")
        with open(f, "w", newline="") as fp:
            w = csv.DictWriter(fp, fieldnames=["port_id", "event", "ts_us", "duration_us"])
            w.writeheader()
            for e in self.pfc_events:
                row = dict(e)
                row["port_id"] = repr(row["port_id"])  # 可序列化
                w.writerow(row)
        files["pfc_events"] = f
        # 吞吐
        f = os.path.join(out, "throughput.csv")
        with open(f, "w", newline="") as fp:
            w = csv.writer(fp)
            w.writerow(["flow_id", "interval_us", "bytes_B", "bps"])
            for fid, segs in self.tput_intervals.items():
                for interval_us, bytes_B in segs:
                    bps = 0.0 if interval_us <= 0 else (bytes_B * 8) / (interval_us * 1e-6)
                    w.writerow([repr(fid), f"{interval_us:.3f}", int(bytes_B), f"{bps:.3f}"])
        files["throughput"] = f
        # FCT（Flow Completion Time）
        f = os.path.join(out, "fct.csv")
        with open(f, "w", newline="") as fp:
            w = csv.writer(fp)
            w.writerow(["flow_id", "start_time_us", "finish_time_us", "fct_us", "fct_ms", "total_B"])
            # 按finish_time排序，确保时间顺序
            sorted_finishes = sorted(self.flow_finishes.items(), key=lambda x: x[1][0])  # 按finish_ts排序
            for fid, (finish_ts, fct_us, total_B) in sorted_finishes:
                start_ts, _ = self.flow_starts.get(fid, (0.0, 0))
                fct_ms = fct_us / 1000.0
                w.writerow([repr(fid), f"{start_ts:.3f}", f"{finish_ts:.3f}", f"{fct_us:.3f}", f"{fct_ms:.3f}", int(total_B)])
        files["fct"] = f
        # ECN标记统计
        f = os.path.join(out, "ecn_marks.csv")
        with open(f, "w", newline="") as fp:
            w = csv.writer(fp)
            w.writerow(["flow_id", "ts_us", "ce_marks_count"])
            for fid, marks_list in self.ecn_marks.items():
                for ts, count in marks_list:
                    w.writerow([repr(fid), f"{ts:.3f}", int(count)])
        files["ecn_marks"] = f
        # 收敛时间
        f = os.path.join(out, "convergence_time.csv")
        with open(f, "w", newline="") as fp:
            w = csv.writer(fp)
            w.writerow(["flow_id", "convergence_time_us", "convergence_time_ms", "convergence_ts_us"])
            for fid, (conv_time_us, ts_us) in self.convergence_times.items():
                conv_time_ms = conv_time_us / 1000.0
                w.writerow([repr(fid), f"{conv_time_us:.3f}", f"{conv_time_ms:.3f}", f"{ts_us:.3f}"])
        files["convergence_time"] = f
        # 队列统计（最大值、平均值、利用率等）
        f = os.path.join(out, "queue_stats.csv")
        with open(f, "w", newline="") as fp:
            w = csv.writer(fp)
            w.writerow(["port_id", "capacity_B", "max_bytes_B", "avg_bytes_B", "min_bytes_B", "utilization_pct"])
            for port_id, values in self.queue_stats.items():
                if values:
                    capacity = self.queue_capacities.get(port_id, 0)
                    max_bytes = max(values)
                    avg_bytes = sum(values) / len(values)
                    min_bytes = min(values)
                    utilization = (max_bytes / max(1, capacity)) * 100.0 if capacity > 0 else 0.0
                    w.writerow([repr(port_id), int(capacity), int(max_bytes), f"{avg_bytes:.2f}", int(min_bytes), f"{utilization:.2f}"])
        files["queue_stats"] = f
        # meta
        meta = {
            "run_id": self.cfg.run_id,
            "window": self.window_name,
            "export_format": "csv",
            "created_at": time.time(),
        }
        meta_f = os.path.join(out, "meta.json")
        with open(meta_f, "w") as fp:
            json.dump(meta, fp, indent=2)
        files["meta"] = meta_f
        return files

    def export_parquet(self, out_dir: Optional[str] = None) -> Dict[str, str]:
        """可选：需要 pandas + pyarrow。若不可用则回退到 CSV。"""
        try:
            import pandas as pd  
            import pyarrow as pa  
            import pyarrow.parquet as pq  
        except Exception:
            return self.export_csv(out_dir)
        out = self._ensure_dir(out_dir)
        files: Dict[str, str] = {}
        # 队列
        import pandas as pd 
        rows = []
        for key, series in self.queue_ts.series.items():
            for ts, val in series:
                rows.append({"port_id": repr(key), "ts_us": ts, "bytes_B": int(val)})
        df = pd.DataFrame(rows)
        f = os.path.join(out, "queue_timeseries.parquet"); df.to_parquet(f)
        files["queue_timeseries"] = f
        # 速率
        rows = []
        for fid, series in self.rate_ts.series.items():
            for ts, val in series:
                rows.append({"flow_id": repr(fid), "ts_us": ts, "rate_bps": val})
        df = pd.DataFrame(rows)
        f = os.path.join(out, "rate_timeseries.parquet"); df.to_parquet(f)
        files["rate_timeseries"] = f
        # RTT 样本
        rows = []
        for fid, samples in self.rtt_samples.items():
            for ts, r in samples:
                rows.append({"flow_id": repr(fid), "ts_us": ts, "rtt_us": r})
        df = pd.DataFrame(rows)
        f = os.path.join(out, "rtt_samples.parquet"); df.to_parquet(f)
        files["rtt_samples"] = f
        # RTT 直方图
        rows = []
        for b, c in self.rtt_hist.as_rows():
            rows.append({"bucket_us": b, "count": c})
        df = pd.DataFrame(rows)
        f = os.path.join(out, "rtt_hist.parquet"); df.to_parquet(f)
        files["rtt_hist"] = f
        # PFC 事件
        rows = []
        for e in self.pfc_events:
            rows.append({"port_id": repr(e["port_id"]), "event": e["event"], "ts_us": e["ts_us"], "duration_us": e["duration_us"]})
        df = pd.DataFrame(rows)
        f = os.path.join(out, "pfc_events.parquet"); df.to_parquet(f)
        files["pfc_events"] = f
        # 吞吐
        rows = []
        for fid, segs in self.tput_intervals.items():
            for interval_us, bytes_B in segs:
                bps = 0.0 if interval_us <= 0 else (bytes_B * 8) / (interval_us * 1e-6)
                rows.append({"flow_id": repr(fid), "interval_us": interval_us, "bytes_B": int(bytes_B), "bps": bps})
        df = pd.DataFrame(rows)
        f = os.path.join(out, "throughput.parquet"); df.to_parquet(f)
        files["throughput"] = f
        # FCT（Flow Completion Time）
        rows = []
        # 按finish_time排序
        sorted_finishes = sorted(self.flow_finishes.items(), key=lambda x: x[1][0])
        for fid, (finish_ts, fct_us, total_B) in sorted_finishes:
            start_ts, _ = self.flow_starts.get(fid, (0.0, 0))
            fct_ms = fct_us / 1000.0
            rows.append({"flow_id": repr(fid), "start_time_us": start_ts, "finish_time_us": finish_ts, 
                        "fct_us": fct_us, "fct_ms": fct_ms, "total_B": int(total_B)})
        if rows:
            df = pd.DataFrame(rows)
            f = os.path.join(out, "fct.parquet"); df.to_parquet(f)
            files["fct"] = f
        # ECN标记统计
        rows = []
        for fid, marks_list in self.ecn_marks.items():
            for ts, count in marks_list:
                rows.append({"flow_id": repr(fid), "ts_us": ts, "ce_marks_count": int(count)})
        if rows:
            df = pd.DataFrame(rows)
            f = os.path.join(out, "ecn_marks.parquet"); df.to_parquet(f)
            files["ecn_marks"] = f
        # 收敛时间
        rows = []
        for fid, (conv_time_us, ts_us) in self.convergence_times.items():
            conv_time_ms = conv_time_us / 1000.0
            rows.append({"flow_id": repr(fid), "convergence_time_us": conv_time_us, 
                        "convergence_time_ms": conv_time_ms, "convergence_ts_us": ts_us})
        if rows:
            df = pd.DataFrame(rows)
            f = os.path.join(out, "convergence_time.parquet"); df.to_parquet(f)
            files["convergence_time"] = f
        # 队列统计（最大值、平均值、利用率等）
        rows = []
        for port_id, values in self.queue_stats.items():
            if values:
                capacity = self.queue_capacities.get(port_id, 0)
                max_bytes = max(values)
                avg_bytes = sum(values) / len(values)
                min_bytes = min(values)
                utilization = (max_bytes / max(1, capacity)) * 100.0 if capacity > 0 else 0.0
                rows.append({"port_id": repr(port_id), "capacity_B": int(capacity), "max_bytes_B": int(max_bytes),
                            "avg_bytes_B": avg_bytes, "min_bytes_B": int(min_bytes), "utilization_pct": utilization})
        if rows:
            df = pd.DataFrame(rows)
            f = os.path.join(out, "queue_stats.parquet"); df.to_parquet(f)
            files["queue_stats"] = f
        # meta
        meta = {
            "run_id": self.cfg.run_id,
            "window": self.window_name,
            "export_format": "parquet",
            "created_at": time.time(),
        }
        meta_f = os.path.join(out, "meta.json")
        with open(meta_f, "w") as fp:
            json.dump(meta, fp, indent=2)
        files["meta"] = meta_f
        return files

    # ---------------------------- 摘要 --------------------------------------
    def summary(self) -> Dict[str, Any]:
        """生成指标摘要，包括RTT分位、FCT分位、ECN统计、队列统计等。"""
        # RTT分位统计
        total_rtt = sum(c for c in self.rtt_hist.counts)
        rtt_p50 = self._percentile_from_hist(50.0)
        rtt_p95 = self._percentile_from_hist(95.0)
        rtt_p99 = self._percentile_from_hist(99.0)
        
        # FCT分位统计（平均、P95、P99、P99.9）
        fct_values = [fct_us for _, fct_us, _ in self.flow_finishes.values()]
        fct_summary = {}
        if fct_values:
            fct_values_sorted = sorted(fct_values)
            n = len(fct_values_sorted)
            fct_summary = {
                "fct_avg_us": sum(fct_values) / n,
                "fct_avg_ms": (sum(fct_values) / n) / 1000.0,
                "fct_p50_us": fct_values_sorted[int(n * 0.50)] if n > 0 else 0.0,
                "fct_p95_us": fct_values_sorted[int(n * 0.95)] if n > 0 else 0.0,
                "fct_p99_us": fct_values_sorted[int(n * 0.99)] if n > 0 else 0.0,
                "fct_p999_us": fct_values_sorted[int(n * 0.999)] if n > 0 else fct_values_sorted[-1],
                "fct_total": n,
            }
            # 转换为毫秒
            fct_summary["fct_p50_ms"] = fct_summary["fct_p50_us"] / 1000.0
            fct_summary["fct_p95_ms"] = fct_summary["fct_p95_us"] / 1000.0
            fct_summary["fct_p99_ms"] = fct_summary["fct_p99_us"] / 1000.0
            fct_summary["fct_p999_ms"] = fct_summary["fct_p999_us"] / 1000.0
        
        # 短RPC尾延迟（短流：<100KB，长流：>=100KB）
        short_flow_threshold_B = 100 * 1024  # 100KB
        short_fcts = [fct_us for _, fct_us, total_B in self.flow_finishes.values() if total_B < short_flow_threshold_B]
        long_fcts = [fct_us for _, fct_us, total_B in self.flow_finishes.values() if total_B >= short_flow_threshold_B]
        short_rpc_summary = {}
        if short_fcts:
            short_fcts_sorted = sorted(short_fcts)
            n_short = len(short_fcts_sorted)
            short_rpc_summary = {
                "short_rpc_count": n_short,
                "short_rpc_avg_us": sum(short_fcts) / n_short,
                "short_rpc_p95_us": short_fcts_sorted[int(n_short * 0.95)] if n_short > 0 else 0.0,
                "short_rpc_p99_us": short_fcts_sorted[int(n_short * 0.99)] if n_short > 0 else 0.0,
                "short_rpc_p999_us": short_fcts_sorted[int(n_short * 0.999)] if n_short > 0 else short_fcts_sorted[-1],
            }
            # 转换为毫秒
            short_rpc_summary["short_rpc_avg_ms"] = short_rpc_summary["short_rpc_avg_us"] / 1000.0
            short_rpc_summary["short_rpc_p95_ms"] = short_rpc_summary["short_rpc_p95_us"] / 1000.0
            short_rpc_summary["short_rpc_p99_ms"] = short_rpc_summary["short_rpc_p99_us"] / 1000.0
            short_rpc_summary["short_rpc_p999_ms"] = short_rpc_summary["short_rpc_p999_us"] / 1000.0
        
        # ECN标记统计
        total_ecn_marks = sum(sum(count for _, count in marks) for marks in self.ecn_marks.values())
        ecn_summary = {
            "total_ecn_marks": total_ecn_marks,
            "flows_with_ecn": len(self.ecn_marks),
        }
        
        # 收敛时间统计
        conv_times = [conv_time_us for conv_time_us, _ in self.convergence_times.values()]
        conv_summary = {}
        if conv_times:
            conv_summary = {
                "convergence_avg_us": sum(conv_times) / len(conv_times),
                "convergence_avg_ms": (sum(conv_times) / len(conv_times)) / 1000.0,
                "convergence_count": len(conv_times),
            }
        
        # 队列统计
        queue_summary = {}
        if self.queue_stats:
            all_max = [max(vals) if vals else 0.0 for vals in self.queue_stats.values()]
            all_avg = [sum(vals) / len(vals) if vals else 0.0 for vals in self.queue_stats.values()]
            queue_summary = {
                "queue_max_bytes": max(all_max) if all_max else 0.0,
                "queue_avg_bytes": sum(all_avg) / len(all_avg) if all_avg else 0.0,
                "queue_max_utilization_pct": 0.0,  # 需要根据capacity计算
            }
            # 计算最大利用率
            max_util = 0.0
            for port_id, values in self.queue_stats.items():
                if values:
                    capacity = self.queue_capacities.get(port_id, 0)
                    if capacity > 0:
                        max_bytes = max(values)
                        util = (max_bytes / capacity) * 100.0
                        max_util = max(max_util, util)
            queue_summary["queue_max_utilization_pct"] = max_util
        
        return {
            "window": self.window_name,
            # RTT统计
            "rtt_hist_total": total_rtt,
            "rtt_p50_us": rtt_p50,
            "rtt_p95_us": rtt_p95,
            "rtt_p99_us": rtt_p99,
            # FCT统计
            **fct_summary,
            # 短RPC尾延迟
            **short_rpc_summary,
            # ECN统计
            **ecn_summary,
            # 收敛时间
            **conv_summary,
            # 队列统计
            **queue_summary,
            # PFC事件
            "pfc_events": len(self.pfc_events),
        }

    # ---------------------------- 工具 --------------------------------------
    def _ensure_dir(self, out_dir: Optional[str]) -> str:
        out = out_dir or self.cfg.out_dir
        out = os.path.join(out, self.cfg.run_id)
        os.makedirs(out, exist_ok=True)
        return out

    def _percentile_from_hist(self, pct: float) -> float:
        if not self.rtt_hist.counts:
            return float('nan')
        target = (pct / 100.0) * sum(self.rtt_hist.counts)
        acc = 0
        last_edge = 0.0
        for edge, cnt in zip(self.rtt_hist.bins_us + [float('inf')], self.rtt_hist.counts):
            acc += cnt
            if acc >= target:
                return edge
            last_edge = edge
        return last_edge
