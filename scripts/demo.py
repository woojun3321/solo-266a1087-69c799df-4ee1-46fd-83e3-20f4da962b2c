#!/usr/bin/env python3
"""端到端 API 示例：观察窗 -> 分批提交 -> 核对 -> 补交 -> 更正 -> 失败更正保留原批。

用法：
    python scripts/demo.py                 # 默认 http://localhost:8000
    BASE_URL=http://127.0.0.1:8000 python scripts/demo.py

仅使用标准库，可直接在容器外对运行中的服务执行。
"""

from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.request

BASE_URL = os.environ.get("BASE_URL", "http://localhost:8000").rstrip("/")
CONN = "demo-conn-1"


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
    print(f"\n>>> {method} {path}  -> {status} {'OK' if ok else '(预期外)'}")
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    if not ok:
        raise SystemExit(f"步骤失败: {method} {path} -> {status}")
    return payload


def show_verdict():
    data = call("GET", f"/api/v1/connections/{CONN}/verdict")
    print("  结论区间:")
    for item in data["results"]:
        extra = ""
        if item["verdict"] == "insufficient_evidence":
            extra = f"  检查时段={item['details'][0]['check_range_ms']}"
        print(f"    [{item['seq_start']}, {item['seq_end']}) -> "
              f"{item['verdict_zh']} ({item['verdict']}){extra}")
    print(f"  汇总: {data['summary']}")
    return data


def main():
    print("== 0. 健康检查 ==")
    call("GET", "/health")

    print("\n== 1. 网管指定观察时段 [1000, 2000)，截止前看到接收即算已到 ==")
    call("PUT", f"/api/v1/connections/{CONN}/window",
         {"start_ms": 1000, "end_ms": 2000})

    print("\n== 2. 发送侧分批提交：1100 发 100B，1200 发 200B ==")
    call("POST", "/api/v1/batches", {
        "batch_id": "S1", "connection_id": CONN, "side": "sender",
        "packets": [
            {"t_ms": 1100, "seq": 9000, "payload_len": 100, "retransmission": False},
            {"t_ms": 1200, "seq": 9100, "payload_len": 200, "retransmission": False},
        ],
    })

    print("\n== 3. 接收侧首批：只看到前 100B，未声明无漏采时段 ==")
    call("POST", "/api/v1/batches", {
        "batch_id": "R1", "connection_id": CONN, "side": "receiver",
        "packets": [{"t_ms": 1300, "seq": 9000, "payload_len": 100}],
        "coverage_periods": [],
    })
    v = show_verdict()
    assert v["summary"] == {
        "total_bytes_checked": 300, "arrived_bytes": 100,
        "not_arrived_bytes": 0, "insufficient_evidence_bytes": 200,
    }, "首批结论不符合预期"

    print("\n== 4. 更正 R1：补登无漏采时段 [1000,2000)，证据不足 -> 未到 ==")
    call("PUT", "/api/v1/batches/R1", {
        "packets": [{"t_ms": 1300, "seq": 9000, "payload_len": 100}],
        "coverage_periods": [{"start_ms": 1000, "end_ms": 2000}],
    })
    v = show_verdict()
    assert v["summary"]["not_arrived_bytes"] == 200

    print("\n== 5. 补交接收侧第二批 R2：1500 收到后 200B，未到 -> 已到 ==")
    call("POST", "/api/v1/batches", {
        "batch_id": "R2", "connection_id": CONN, "side": "receiver",
        "packets": [{"t_ms": 1500, "seq": 9100, "payload_len": 200}],
        "coverage_periods": [],
    })
    v = show_verdict()
    assert v["summary"]["arrived_bytes"] == 300

    print("\n== 6. 失败更正演示：sender 批不允许带无漏采时段，422 且原批保留 ==")
    call("PUT", "/api/v1/batches/S1", {
        "packets": [{"t_ms": 1100, "seq": 9000, "payload_len": 100}],
        "coverage_periods": [{"start_ms": 1000, "end_ms": 2000}],
    }, expected=(422,))
    kept = call("GET", "/api/v1/batches/S1")
    assert len(kept["packets"]) == 2 and kept["replaced_at_ms"] is None
    print("  原批完整保留，未被替换。")

    print("\n== 7. 批次清单与更正历史 ==")
    call("GET", f"/api/v1/batches?connection_id={CONN}")
    r1 = call("GET", "/api/v1/batches/R1")
    assert len(r1["corrections"]) == 1

    print("\n全部演示步骤通过。")


if __name__ == "__main__":
    try:
        main()
    except urllib.error.URLError as e:
        print(f"无法连接服务 {BASE_URL}: {e}", file=sys.stderr)
        sys.exit(2)
