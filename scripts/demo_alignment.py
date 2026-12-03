#!/usr/bin/env python3
"""端到端 API 示例：多探针接力抓同一条 TCP 连接时的同包标记对齐。

场景（连接 demo-conn-2，观察窗 [1000,2000)）：
  发送侧 1100/1200 各发 100B，序号 [1000,1200)。
  探针 B（RB1，auto 待对齐）先到，内部零点比基准高一整圈，带共见标记 g1/g2；
  探针 A（RA1，aligned 基准）补交后，RB1 经 g1 求出偏移 -2^32 完成对齐；
  探针 C（RC1，auto）只与 RB1 共见 g2，沿两跳标记接续对齐。
  随后更正 RB1 拿掉 g1 切断唯一对照，RB1/RC1 同时回到待对齐；
  最后演示一次非整圈对照冲突被整次拒绝、旧证据保留。

用法：
    python scripts/demo_alignment.py
    BASE_URL=http://127.0.0.1:8000 python scripts/demo_alignment.py

仅使用标准库，可直接在容器外对运行中的服务执行。
"""

from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.request

BASE_URL = os.environ.get("BASE_URL", "http://localhost:8000").rstrip("/")
CONN = "demo-conn-2"
WRAP = 1 << 32


def call(method: str, path: str, body=None, expected=(200, 201)):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE_URL + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req) as resp:
            payload = json.loads(resp.read().decode())
            status = resp.status
    except urllib.error.HTTPError as e:
        payload = json.loads(e.read().decode())
        status = e.code
    ok = status in expected
    print(f"\n>>> {method} {path}  -> {status} {'OK' if ok else '(预期)'}")
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    if not ok:
        raise SystemExit(f"步骤失败: {method} {path} -> {status}")
    return payload


def show_alignment():
    data = call("GET", f"/api/v1/connections/{CONN}/alignment")
    print("  对齐状态:")
    for b in data["receiver_batches"]:
        print(f"    {b['batch_id']}: mode={b['alignment_mode']} "
              f"status={b['alignment']} offset={b['seq_offset']}")
    print(f"  待对齐批号: {data['pending_batches']}  证据版本: {data['evidence_revision']}")
    return data


def show_verdict():
    data = call("GET", f"/api/v1/connections/{CONN}/verdict")
    print("  结论区间:")
    for item in data["results"]:
        print(f"    [{item['seq_start']}, {item['seq_end']}) -> "
              f"{item['verdict_zh']} ({item['verdict']})")
    print(f"  汇总: {data['summary']}")
    print(f"  待对齐批号: {data['pending_batches']}  证据版本: {data['evidence_revision']}")
    return data


def main():
    print("== 0. 健康检查 ==")
    call("GET", "/health")

    print("\n== 1. 观察窗 + 发送侧 200B ==")
    call("PUT", f"/api/v1/connections/{CONN}/window",
         {"start_ms": 1000, "end_ms": 2000})
    call("POST", "/api/v1/batches", {
        "batch_id": "S2", "connection_id": CONN, "side": "sender",
        "packets": [
            {"t_ms": 1100, "seq": 1000, "payload_len": 100},
            {"t_ms": 1200, "seq": 1100, "payload_len": 100},
        ],
    })

    print("\n== 2. 探针 B 先交待对齐批（auto），此时没有基准 -> pending，证据不采用 ==")
    call("POST", "/api/v1/batches", {
        "batch_id": "RB1", "connection_id": CONN, "side": "receiver",
        "alignment": "auto",
        "packets": [
            {"t_ms": 1300, "seq": WRAP + 1000, "payload_len": 100, "packet_tag": "g1"},
            {"t_ms": 1301, "seq": WRAP + 1100, "payload_len": 100, "packet_tag": "g2"},
        ],
    })
    al = show_alignment()
    assert al["pending_batches"] == ["RB1"]
    v = show_verdict()
    assert all(r["verdict"] == "insufficient_evidence" for r in v["results"])

    print("\n== 3. 探针 A 补交已对齐基准批，共见 g1 -> RB1 偏移 -2^32 自动对齐 ==")
    call("POST", "/api/v1/batches", {
        "batch_id": "RA1", "connection_id": CONN, "side": "receiver",
        "alignment": "aligned",
        "packets": [
            {"t_ms": 1290, "seq": 1000, "payload_len": 100, "packet_tag": "g1"},
        ],
        "coverage_periods": [{"start_ms": 1000, "end_ms": 2000}],
    })
    al = show_alignment()
    rb1 = next(b for b in al["receiver_batches"] if b["batch_id"] == "RB1")
    assert rb1["alignment"] == "aligned" and rb1["seq_offset"] == -WRAP

    print("\n== 4. 探针 C 只与 RB1 共见 g2，沿两跳标记接续，偏移 -2*2^32 ==")
    call("POST", "/api/v1/batches", {
        "batch_id": "RC1", "connection_id": CONN, "side": "receiver",
        "alignment": "auto",
        "packets": [
            {"t_ms": 1400, "seq": 2 * WRAP + 1100, "payload_len": 100,
             "packet_tag": "g2"},
        ],
    })
    al = show_alignment()
    rc1 = next(b for b in al["receiver_batches"] if b["batch_id"] == "RC1")
    assert rc1["alignment"] == "aligned" and rc1["seq_offset"] == -2 * WRAP
    v = show_verdict()
    assert v["summary"]["arrived_bytes"] == 200, v["summary"]
    assert v["pending_batches"] == []

    print("\n== 5. 更正 RB1 拿掉 g1：唯一对照被切断，RB1/RC1 同时回到待对齐 ==")
    call("PUT", "/api/v1/batches/RB1", {
        "packets": [
            {"t_ms": 1301, "seq": WRAP + 1100, "payload_len": 100,
             "packet_tag": "g2"},
        ],
        "coverage_periods": [],
    })
    al = show_alignment()
    assert set(al["pending_batches"]) == {"RB1", "RC1"}
    v = show_verdict()
    # RB1/RC1 的包与覆盖停用；基准 RA1 的证据仍有效：
    # 前 100B 已到，后 100B 在 RA1 的完整无漏采时段下判未到
    assert v["summary"]["arrived_bytes"] == 100
    assert v["summary"]["not_arrived_bytes"] == 100
    assert v["counts"]["receiver_packets_aligned"] == 1
    assert v["counts"]["coverage_periods_aligned"] == 1

    print("\n== 6. 冲突演示：非整圈序号差的同包标记整次拒绝（409），原证据保留 ==")
    req = urllib.request.Request(
        BASE_URL + "/api/v1/batches",
        data=json.dumps({
            "batch_id": "RBAD", "connection_id": CONN, "side": "receiver",
            "alignment": "auto",
            "packets": [
                {"t_ms": 1500, "seq": 1007, "payload_len": 10, "packet_tag": "g1"},
            ],
        }).encode(),
        method="POST", headers={"Content-Type": "application/json"},
    )
    try:
        urllib.request.urlopen(req)
        raise SystemExit("冲突批次本应被拒绝")
    except urllib.error.HTTPError as e:
        body = json.loads(e.read().decode())
        print(f">>> POST /api/v1/batches -> {e.code}")
        print(json.dumps(body, ensure_ascii=False, indent=2))
        assert e.code == 409
    # RBAD 不存在，既有批次与结论不变
    req = urllib.request.Request(BASE_URL + "/api/v1/batches/RBAD")
    try:
        urllib.request.urlopen(req)
        raise SystemExit("RBAD 不应存在")
    except urllib.error.HTTPError as e:
        assert e.code == 404
    v = show_verdict()
    assert set(v["pending_batches"]) == {"RB1", "RC1"}

    print("\n全部对齐演示步骤通过。")


if __name__ == "__main__":
    try:
        main()
    except urllib.error.URLError as e:
        print(f"无法连接服务 {BASE_URL}: {e}", file=sys.stderr)
        sys.exit(2)
