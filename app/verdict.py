"""字节到达核对算法。

规则（与需求逐条对应）：

1. 仅核查观察窗 [window_start, window_end) 内发送侧首次发出的字节。
   - 发送包按 (t_ms, seq, payload_len) 过滤，t_ms 落在窗内才计入发送覆盖。
   - 从窗内最早出现的发送序号开始核查，因此观察窗之前已发的字节不在结果里。
2. 截止前看到接收就算已到：接收包（含重传/重分段后的任意包）只要时间
   t_ms < window_end，其载荷序号区间即构成到达覆盖。接收覆盖按实际覆盖
   的序号区间取并集，因此重分段也能逐字节对上。
3. 没看到接收时，只有「从该字节最早发出时刻到截止」整段时间接收侧无漏采，
   才判未到（not_arrived）；否则判证据不足（insufficient_evidence）。
4. 重传按实际覆盖核对：发送侧重传包与首次发送的载荷区间取并集；某字节的
   「最早发出时刻」取覆盖它的所有发送包（含重传）里最早的 t_ms。
"""

from __future__ import annotations

from typing import Any, Dict, List, Sequence, Tuple

from . import intervals

VERDICTS = ("arrived", "not_arrived", "insufficient_evidence")

VERDICT_LABELS_ZH = {
    "arrived": "已到",
    "not_arrived": "未到",
    "insufficient_evidence": "证据不足",
}


def _earliest_segments(
    packets: Sequence[Dict[str, Any]],
) -> Tuple[List[Tuple[int, int, int]], List[Tuple[int, int]]]:
    """把发送包覆盖的序号区间，按「最早发出时刻」切成 (seq_lo, seq_hi, earliest_t)。

    扫描线：事件点上先处理结束（-1 类型）再处理开始（+1 类型），保证同一时刻
    首尾相接的包不会产生零长度的活动段。同时返回发送覆盖的合并区间。
    """
    coverage = intervals.merge(
        (p["seq"], p["seq"] + p["payload_len"]) for p in packets if p["payload_len"] > 0
    )
    events: List[Tuple[int, int, int]] = []  # (位置, 类型, 时间)，类型 0=结束 1=开始
    for p in packets:
        if p["payload_len"] <= 0:
            continue
        events.append((p["seq"], 1, p["t_ms"]))
        events.append((p["seq"] + p["payload_len"], 0, p["t_ms"]))
    events.sort(key=lambda e: (e[0], e[1]))

    active: List[int] = []
    segments: List[Tuple[int, int, int]] = []
    last_pos = None
    for pos, kind, t in events:
        if last_pos is not None and active and pos > last_pos:
            segments.append((last_pos, pos, min(active)))
        if kind == 1:
            active.append(t)
        else:
            active.remove(t)
        last_pos = pos
    return segments, coverage


def _fully_covered(start_ms: int, end_ms: int,
                   merged_periods: Sequence[Tuple[int, int]]) -> bool:
    """[start_ms, end_ms) 是否被无漏采时段的并集完整覆盖。"""
    cur = start_ms
    for ps, pe in merged_periods:
        if pe <= cur:
            continue
        if ps > cur:
            return False
        cur = max(cur, pe)
        if cur >= end_ms:
            return True
    return cur >= end_ms


def compute_verdict(
    sender_packets: Sequence[Dict[str, Any]],
    receiver_packets: Sequence[Dict[str, Any]],
    coverage_periods: Sequence[Dict[str, int]],
    window_start: int,
    window_end: int,
) -> Dict[str, Any]:
    """计算观察窗内发送字节的到达结论，按序号区间返回。"""
    # 1. 窗内发送包 -> 发送覆盖 + 每段最早发出时刻
    in_window_senders = [
        p for p in sender_packets
        if window_start <= p["t_ms"] < window_end and p["payload_len"] > 0
    ]
    earliest_segments, sender_coverage = _earliest_segments(in_window_senders)

    # 2. 截止前（t < window_end）的接收覆盖，按实际序号区间取并集
    receiver_intervals = [
        (p["seq"], p["seq"] + p["payload_len"])
        for p in receiver_packets
        if p["t_ms"] < window_end and p["payload_len"] > 0
    ]
    receiver_coverage = intervals.merge(receiver_intervals)

    # 3. 无漏采时段的并集
    gap_free = intervals.merge(
        (c["start_ms"], c["end_ms"]) for c in coverage_periods if c["end_ms"] > c["start_ms"]
    )

    arrived_pieces: List[Tuple[int, int]] = []
    not_arrived_pieces: List[Tuple[int, int]] = []
    insufficient_pieces: List[Dict[str, Any]] = []

    for lo, hi, earliest_t in earliest_segments:
        arrived_here = intervals.intersect([(lo, hi)], receiver_coverage)
        arrived_pieces.extend(arrived_here)
        missing = intervals.subtract([(lo, hi)], arrived_here)
        for mlo, mhi in missing:
            if _fully_covered(earliest_t, window_end, gap_free):
                not_arrived_pieces.append((mlo, mhi))
            else:
                insufficient_pieces.append({
                    "seq_start": mlo,
                    "seq_end": mhi,
                    "earliest_send_ms": earliest_t,
                    "check_range_ms": {"start_ms": earliest_t, "end_ms": window_end},
                    "reason": "receiver_capture_has_gaps",
                })

    arrived = intervals.merge(arrived_pieces)
    not_arrived = intervals.merge(not_arrived_pieces)
    # 证据不足段做相邻合并；合并后挂接所有落入该段的原始说明（最早发出时刻可能不同）
    insuff_raw = intervals.merge((d["seq_start"], d["seq_end"]) for d in insufficient_pieces)

    results: List[Dict[str, Any]] = []
    for s, e in arrived:
        results.append({
            "seq_start": s, "seq_end": e,
            "verdict": "arrived",
            "verdict_zh": VERDICT_LABELS_ZH["arrived"],
        })
    for s, e in not_arrived:
        results.append({
            "seq_start": s, "seq_end": e,
            "verdict": "not_arrived",
            "verdict_zh": VERDICT_LABELS_ZH["not_arrived"],
        })
    for s, e in insuff_raw:
        attached = [
            d for d in insufficient_pieces
            if d["seq_start"] < e and d["seq_end"] > s
        ]
        results.append({
            "seq_start": s, "seq_end": e,
            "verdict": "insufficient_evidence",
            "verdict_zh": VERDICT_LABELS_ZH["insufficient_evidence"],
            "details": attached,
        })
    results.sort(key=lambda r: r["seq_start"])

    total_bytes = sum(e - s for s, e in sender_coverage)
    summary = {
        "total_bytes_checked": total_bytes,
        "arrived_bytes": sum(e - s for s, e in arrived),
        "not_arrived_bytes": sum(e - s for s, e in not_arrived),
        "insufficient_evidence_bytes": sum(e - s for s, e in insuff_raw),
    }

    return {
        "window": {"start_ms": window_start, "end_ms": window_end},
        "summary": summary,
        "sender_coverage": [{"seq_start": s, "seq_end": e} for s, e in sender_coverage],
        "receiver_coverage_observed": [
            {"seq_start": s, "seq_end": e} for s, e in receiver_coverage
        ],
        "gap_free_coverage": [
            {"start_ms": s, "end_ms": e} for s, e in gap_free
        ],
        "results": results,
    }
