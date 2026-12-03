"""整数半开区间 [start, end) 的集合运算工具。

序号区间和时间区间统一用 (start, end) 元组表示，end 为排他边界。
"""

from __future__ import annotations

from typing import Iterable, List, Sequence, Tuple

Interval = Tuple[int, int]


def merge(intervals: Iterable[Interval]) -> List[Interval]:
    """合并重叠或首尾相接的区间，自动丢弃空区间。"""
    items = sorted((s, e) for s, e in intervals if e > s)
    out: List[Interval] = []
    for s, e in items:
        if out and s <= out[-1][1]:
            if e > out[-1][1]:
                out[-1] = (out[-1][0], e)
        else:
            out.append((s, e))
    return out


def subtract(a: Sequence[Interval], b: Iterable[Interval]) -> List[Interval]:
    """返回 a 减去 b 的并集后的区间列表（a 无需预先合并）。"""
    bm = merge(b)
    result: List[Interval] = []
    for s, e in merge(a):
        cur = s
        for bs, be in bm:
            if be <= cur:
                continue
            if bs >= e:
                break
            if bs > cur:
                result.append((cur, bs))
            cur = max(cur, be)
            if cur >= e:
                break
        if cur < e:
            result.append((cur, e))
    return merge(result)


def intersect(a: Iterable[Interval], b: Iterable[Interval]) -> List[Interval]:
    """返回两个区间并集的交集。"""
    bm = merge(b)
    out: List[Interval] = []
    for s, e in merge(a):
        for bs, be in bm:
            if be <= s:
                continue
            if bs >= e:
                break
            out.append((max(s, bs), min(e, be)))
    return out


def equals(a: Iterable[Interval], b: Iterable[Interval]) -> bool:
    return merge(a) == merge(b)
