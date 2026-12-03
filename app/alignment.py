"""多探针批次的同包标记对齐求解。

背景：多台探针接力抓同一条 TCP 连接时，每台探针的批次内部序号已经展开
（wrap-around 归一化），但探针之间各自展开的零点可能差若干圈，因此批次
之间的同一报文序号可能相差 2**32 的整数倍。网管给少量「共见报文」加
同包标记（packet_tag），本模块以同一连接里已对齐（alignment="aligned"）
的接收批为基准，沿多批次的标记接续求出每个待对齐批的序号偏移。

约定：
- 同一标记在同一批次内至多出现一次（入参层已保证）。
- 标记出现在批次 A、B 的两个包上时，其「同包」含义为
  seq_A + offset_A = seq_B + offset_B，即 offset_A - offset_B = seq_B - seq_A。
- 已对齐批是基准，offset 恒为 0；待对齐批的 offset 必须让对齐后全部包序号非负。
- 任意两个标记推出的偏移必须一致，且差值必须是 2**32 的整数倍，否则判定冲突。
- 找不到通往任一基准批的标记路径时，该批保持 pending（待对齐），其包与
  无漏采时段暂不采用。
"""

from __future__ import annotations

from collections import defaultdict
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

SEQ_SPACE = 1 << 32  # TCP 序号空间，偏移必须是它的整数倍


class AlignmentConflict(Exception):
    """对照冲突：同包标记推出的偏移不一致、非整圈，或对齐后出现负序号。"""


# 单个批次的原始输入
BatchInput = Dict[str, Any]


def _check_wrap_delta(delta: int, tag: str, a: str, b: str) -> None:
    if delta % SEQ_SPACE != 0:
        raise AlignmentConflict(
            f"同包标记 {tag!r} 在批次 {a} 与 {b} 间推出的序号差 {delta} "
            f"不是 2^32 的整数倍"
        )


def solve_alignment(batches: Sequence[BatchInput]) -> Dict[str, Dict[str, Any]]:
    """对一条连接的全部接收批求解对齐状态。

    参数 batches：每项形如
        {"batch_id": str, "alignment": "aligned"|"auto",
         "packets": [{"seq": int, "packet_tag": Optional[str], ...}, ...]}

    返回 {batch_id: {"alignment": ..., "seq_offset": Optional[int]}}：
    - aligned 批：seq_offset = 0；
    - auto 且能沿标记接到基准：seq_offset 为非零/零整数圈偏移（可负）；
    - auto 且无通路：seq_offset = None，状态 pending。

    任何标记冲突都抛 AlignmentConflict，调用方应拒绝整次提交/更正并保留旧证据。
    """
    # 1. 收集每个标记出现在哪些 (批次, 序号)，并校验整圈差
    tag_hits: Dict[str, List[Tuple[str, int]]] = defaultdict(list)
    for b in batches:
        seen: Set[str] = set()
        for p in b["packets"]:
            tag = p.get("packet_tag")
            if not tag:
                continue
            if tag in seen:
                raise AlignmentConflict(
                    f"同包标记 {tag!r} 在批次 {b['batch_id']} 内重复出现"
                )
            seen.add(tag)
            tag_hits[tag].append((b["batch_id"], p["seq"]))

    # 2. 以标记为约束建图：边 (A, B, d) 表示 offset_A - offset_B = d
    #    同一条边可能由多个标记推出，d 必须完全一致（隐含整圈差检查）
    edges: Dict[Tuple[str, str], Set[int]] = defaultdict(set)
    adjacency: Dict[str, List[Tuple[str, int]]] = defaultdict(list)
    for tag, hits in tag_hits.items():
        for i in range(len(hits)):
            for j in range(i + 1, len(hits)):
                a, seq_a = hits[i]
                b, seq_b = hits[j]
                d = seq_b - seq_a  # offset_a - offset_b
                _check_wrap_delta(d, tag, a, b)
                key = (a, b)
                if edges[key] and d not in edges[key]:
                    raise AlignmentConflict(
                        f"批次 {a} 与 {b} 的同包标记对照冲突：不同标记推出的偏移 "
                        f"{sorted(edges[key])} 与 {d} 不一致"
                    )
                edges[key].add(d)
                adjacency[a].append((b, d))
                adjacency[b].append((a, -d))

    # 3. 基准批（aligned）是可信零点，offset 恒为 0；从每个基准做 BFS 接续传播。
    #    注意基准根一旦定值就不可被传播改写：若经某条边到达一个已定值节点
    #    （包括另一个基准根），推出值与现值不一致即冲突。因此先把所有基准根
    #    预置为 0，再对全部节点做统一传播，保证多根之间的约束也被校验。
    offset: Dict[str, int] = {
        b["batch_id"]: 0 for b in batches if b["alignment"] == "aligned"
    }
    queue = list(offset.keys())
    head = 0
    while head < len(queue):
        node = queue[head]
        head += 1
        for nbr, d in adjacency.get(node, []):  # offset_node - offset_nbr = d
            cand = offset[node] - d
            if nbr in offset:
                if offset[nbr] != cand:
                    raise AlignmentConflict(
                        f"批次 {nbr} 的对齐偏移冲突：已定值 {offset[nbr]}，"
                        f"经 {node} 推出 {cand}（不同标记或不同基准根相互矛盾）"
                    )
                continue
            offset[nbr] = cand
            queue.append(nbr)

    # 3b. 对全部约束边再做一次终检兜底：两端都已定值时必须满足 offset_a - offset_b = d。
    for (a, b), deltas in edges.items():
        if a not in offset or b not in offset:
            continue
        for d in deltas:
            if offset[a] - offset[b] != d:
                raise AlignmentConflict(
                    f"批次 {a} 与 {b} 的同包标记对照冲突：偏移 "
                    f"{offset[a]} 与 {offset[b]} 不满足整圈约束（差值应为 {d}）"
                )

    # 4. 非负约束：待对齐批套用偏移后，每个包的序号必须 >= 0
    for b in batches:
        bid = b["batch_id"]
        if bid not in offset:
            continue
        off = offset[bid]
        min_seq = min((p["seq"] for p in b["packets"]), default=0)
        if min_seq + off < 0:
            raise AlignmentConflict(
                f"批次 {bid} 按标记对齐后最小序号 {min_seq}+({off})="
                f"{min_seq + off} 为负，对齐结果必须非负"
            )

    # 5. 组装结果；接不上基准的 auto 批保持 pending
    result: Dict[str, Dict[str, Any]] = {}
    for b in batches:
        bid = b["batch_id"]
        if b["alignment"] == "aligned":
            result[bid] = {"alignment": "aligned", "seq_offset": 0}
        elif bid in offset:
            result[bid] = {"alignment": "aligned", "seq_offset": offset[bid]}
        else:
            result[bid] = {"alignment": "pending", "seq_offset": None}
    return result


def apply_offset(packets: Sequence[Dict[str, Any]], seq_offset: int) -> List[Dict[str, Any]]:
    """把对齐偏移套到一批包上，返回序号已平移的副本（t_ms 等其余字段不变）。"""
    out: List[Dict[str, Any]] = []
    for p in packets:
        q = dict(p)
        q["seq"] = p["seq"] + seq_offset
        out.append(q)
    return out
