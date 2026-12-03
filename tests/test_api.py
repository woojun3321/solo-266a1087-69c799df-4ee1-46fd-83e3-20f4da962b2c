"""端到端自测：覆盖判定规则、补交、更正（含失败保留原批）。"""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app.main import create_app


@pytest.fixture()
def client(tmp_path):
    app = create_app(str(tmp_path / "test.db"))
    with TestClient(app) as c:
        yield c


def set_window(client, conn="c1", start=1000, end=2000):
    r = client.put(f"/api/v1/connections/{conn}/window",
                   json={"start_ms": start, "end_ms": end})
    assert r.status_code == 200, r.text


def post_sender(client, batch_id, conn, packets):
    r = client.post("/api/v1/batches", json={
        "batch_id": batch_id, "connection_id": conn, "side": "sender",
        "packets": packets,
    })
    assert r.status_code == 201, r.text
    return r


def post_receiver(client, batch_id, conn, packets, coverage=None):
    r = client.post("/api/v1/batches", json={
        "batch_id": batch_id, "connection_id": conn, "side": "receiver",
        "packets": packets, "coverage_periods": coverage or [],
    })
    assert r.status_code == 201, r.text
    return r


def verdict_map(client, conn="c1"):
    r = client.get(f"/api/v1/connections/{conn}/verdict")
    assert r.status_code == 200, r.text
    data = r.json()
    return {item["verdict"]: [(item["seq_start"], item["seq_end"])]
            for item in data["results"]}, data


# ---------------------------------------------------------------------

def test_basic_arrived_then_insufficient_then_not_arrived_then_late_arrived(client):
    set_window(client)
    post_sender(client, "s1", "c1", [
        {"t_ms": 1100, "seq": 1000, "payload_len": 100},
        {"t_ms": 1200, "seq": 1100, "payload_len": 200},
    ])
    post_receiver(client, "r1", "c1", [
        {"t_ms": 1300, "seq": 1000, "payload_len": 100},
    ])

    vmap, data = verdict_map(client)
    assert vmap["arrived"] == [(1000, 1100)]
    # 没有无漏采时段 -> 证据不足
    assert vmap["insufficient_evidence"] == [(1100, 1300)]
    assert data["summary"] == {
        "total_bytes_checked": 300, "arrived_bytes": 100,
        "not_arrived_bytes": 0, "insufficient_evidence_bytes": 200,
    }

    # 更正接收批：补登无漏采时段 [1000,2000)，结论变为未到
    r = client.put("/api/v1/batches/r1", json={
        "packets": [{"t_ms": 1300, "seq": 1000, "payload_len": 100}],
        "coverage_periods": [{"start_ms": 1000, "end_ms": 2000}],
    })
    assert r.status_code == 200, r.text
    vmap, _ = verdict_map(client)
    assert vmap["arrived"] == [(1000, 1100)]
    assert vmap["not_arrived"] == [(1100, 1300)]
    assert "insufficient_evidence" not in vmap

    # 补交第二批接收抓包：字节到达，结论翻转为已到
    post_receiver(client, "r2", "c1", [
        {"t_ms": 1500, "seq": 1100, "payload_len": 200},
    ])
    vmap, data = verdict_map(client)
    assert vmap["arrived"] == [(1000, 1300)]
    assert "not_arrived" not in vmap
    assert data["summary"]["arrived_bytes"] == 300


def test_gap_in_capture_means_insufficient_even_with_some_coverage(client):
    set_window(client)
    post_sender(client, "s1", "c1", [{"t_ms": 1500, "seq": 0, "payload_len": 100}])
    # 无漏采时段只覆盖 [1000,1400)，而字节 1500 才发出，检查区间 [1500,2000) 有漏采
    post_receiver(client, "r1", "c1", [],
                  coverage=[{"start_ms": 1000, "end_ms": 1400}])
    vmap, _ = verdict_map(client)
    assert vmap["insufficient_evidence"] == [(0, 100)]

    # 覆盖时段补齐到截止 -> 未到
    client.put("/api/v1/batches/r1", json={
        "packets": [],
        "coverage_periods": [
            {"start_ms": 1000, "end_ms": 1400},
            {"start_ms": 1400, "end_ms": 2000},
        ],
    })
    vmap, _ = verdict_map(client)
    assert vmap["not_arrived"] == [(0, 100)]


def test_failed_correction_keeps_original_batch(client):
    set_window(client)
    post_sender(client, "s1", "c1", [{"t_ms": 1100, "seq": 0, "payload_len": 50}])

    # sender 批不允许带无漏采时段 -> 422，原批不动
    r = client.put("/api/v1/batches/s1", json={
        "packets": [{"t_ms": 1100, "seq": 0, "payload_len": 999}],
        "coverage_periods": [{"start_ms": 1000, "end_ms": 2000}],
    })
    assert r.status_code == 422
    got = client.get("/api/v1/batches/s1").json()
    assert got["packets"] == [
        {"t_ms": 1100, "seq": 0, "payload_len": 50, "retransmission": False}
    ]
    assert got["coverage_periods"] == []
    assert got["replaced_at_ms"] is None

    # 不存在的批次不能更正
    r = client.put("/api/v1/batches/nope", json={"packets": [], "coverage_periods": []})
    assert r.status_code == 404


def test_successful_correction_records_history_and_changes_verdict(client):
    set_window(client)
    post_sender(client, "s1", "c1", [{"t_ms": 1100, "seq": 0, "payload_len": 100}])
    post_receiver(client, "r1", "c1",
                  [{"t_ms": 1200, "seq": 0, "payload_len": 100}],
                  coverage=[{"start_ms": 1000, "end_ms": 2000}])
    vmap, _ = verdict_map(client)
    assert vmap["arrived"] == [(0, 100)]

    # 更正：撤掉错误的接收包 -> 未到
    r = client.put("/api/v1/batches/r1", json={
        "packets": [],
        "coverage_periods": [{"start_ms": 1000, "end_ms": 2000}],
    })
    assert r.status_code == 200
    vmap, _ = verdict_map(client)
    assert vmap["not_arrived"] == [(0, 100)]

    got = client.get("/api/v1/batches/r1").json()
    assert len(got["corrections"]) == 1
    assert got["replaced_at_ms"] is not None
    assert '"seq": 0' in got["corrections"][0]["old_snapshot"]


def test_retransmission_and_resegmentation_checked_by_actual_coverage(client):
    set_window(client)
    # 首发 1100，重传 1500，同一序号区间
    post_sender(client, "s1", "c1", [
        {"t_ms": 1100, "seq": 5000, "payload_len": 300, "retransmission": False},
        {"t_ms": 1500, "seq": 5000, "payload_len": 300, "retransmission": True},
    ])
    # 接收侧重分段为 120+180 两个包，完整覆盖 300 字节
    post_receiver(client, "r1", "c1", [
        {"t_ms": 1300, "seq": 5000, "payload_len": 120},
        {"t_ms": 1301, "seq": 5120, "payload_len": 180},
    ])
    vmap, data = verdict_map(client)
    assert vmap["arrived"] == [(5000, 5300)]
    assert data["summary"]["total_bytes_checked"] == 300

    # 更正接收批：只剩前 150 字节；无漏采时段完整 -> 后 150 字节未到。
    # 最早发出时刻取首发 1100，所以无漏采从 1100 起即足够。
    client.put("/api/v1/batches/r1", json={
        "packets": [{"t_ms": 1300, "seq": 5000, "payload_len": 150}],
        "coverage_periods": [{"start_ms": 1100, "end_ms": 2000}],
    })
    vmap, _ = verdict_map(client)
    assert vmap["arrived"] == [(5000, 5150)]
    assert vmap["not_arrived"] == [(5150, 5300)]


def test_cutoff_boundary_and_window_start_rule(client):
    set_window(client)
    # 窗外（更早）发送的字节不纳入核查
    post_sender(client, "s1", "c1", [
        {"t_ms": 900, "seq": 0, "payload_len": 100},
        {"t_ms": 1100, "seq": 100, "payload_len": 100},
    ])
    # t == window_end 的接收包不算「截止前看到」
    post_receiver(client, "r1", "c1", [
        {"t_ms": 2000, "seq": 100, "payload_len": 100},
    ], coverage=[{"start_ms": 1000, "end_ms": 2000}])
    vmap, data = verdict_map(client)
    assert data["summary"]["total_bytes_checked"] == 100
    assert vmap["not_arrived"] == [(100, 200)]

    # 更正为截止前 1ms 到达 -> 已到
    client.put("/api/v1/batches/r1", json={
        "packets": [{"t_ms": 1999, "seq": 100, "payload_len": 100}],
        "coverage_periods": [{"start_ms": 1000, "end_ms": 2000}],
    })
    vmap, _ = verdict_map(client)
    assert vmap["arrived"] == [(100, 200)]


def test_zero_length_packets_ignored_and_adjacent_intervals_merged(client):
    set_window(client)
    post_sender(client, "s1", "c1", [
        {"t_ms": 1100, "seq": 0, "payload_len": 50},
        {"t_ms": 1101, "seq": 50, "payload_len": 0},   # 纯 ACK
        {"t_ms": 1102, "seq": 50, "payload_len": 50},
    ])
    post_receiver(client, "r1", "c1", [
        {"t_ms": 1200, "seq": 0, "payload_len": 50},
        {"t_ms": 1201, "seq": 50, "payload_len": 50},
    ])
    vmap, data = verdict_map(client)
    assert vmap["arrived"] == [(0, 100)]  # 相邻同结论合并
    assert data["summary"]["arrived_bytes"] == 100


def test_earliest_send_time_uses_first_transmission_not_rexmit(client):
    # 首发 1100、重传 1500；无漏采时段只覆盖 [1500,2000)。
    # 若错误地按重传时刻起算会判未到；按最早发出时刻 1100 起算应判证据不足。
    set_window(client, "rt", start=1000, end=2000)
    post_sender(client, "s1", "rt", [
        {"t_ms": 1100, "seq": 0, "payload_len": 100, "retransmission": False},
        {"t_ms": 1500, "seq": 0, "payload_len": 100, "retransmission": True},
    ])
    post_receiver(client, "r1", "rt", [],
                  coverage=[{"start_ms": 1500, "end_ms": 2000}])
    vmap, _ = verdict_map(client, "rt")
    assert vmap["insufficient_evidence"] == [(0, 100)]

    # 无漏采补齐到首发时刻 1100 -> 未到
    client.put("/api/v1/batches/r1", json={
        "packets": [],
        "coverage_periods": [
            {"start_ms": 1100, "end_ms": 1500},
            {"start_ms": 1500, "end_ms": 2000},
        ],
    })
    vmap, _ = verdict_map(client, "rt")
    assert vmap["not_arrived"] == [(0, 100)]


def test_validation_errors(client):
    # 反向时间窗
    r = client.put("/api/v1/connections/c9/window",
                   json={"start_ms": 2000, "end_ms": 1000})
    assert r.status_code == 422

    # sender 批次不能带无漏采时段
    r = client.post("/api/v1/batches", json={
        "batch_id": "x", "connection_id": "c9", "side": "sender",
        "packets": [], "coverage_periods": [{"start_ms": 1, "end_ms": 2}],
    })
    assert r.status_code == 422

    # 未设观察窗不能核对
    r = client.get("/api/v1/connections/c9/verdict")
    assert r.status_code == 404

    # 重复 batch_id
    post_sender(client, "dup", "c9", [])
    r = client.post("/api/v1/batches", json={
        "batch_id": "dup", "connection_id": "c9", "side": "sender", "packets": [],
    })
    assert r.status_code == 409


def test_batch_listing_and_health(client):
    assert client.get("/health").json()["status"] == "ok"
    set_window(client, "cx")
    post_sender(client, "b1", "cx", [])
    post_receiver(client, "b2", "cx", [])
    listing = client.get("/api/v1/batches", params={"connection_id": "cx"}).json()
    assert {b["batch_id"] for b in listing["batches"]} == {"b1", "b2"}
    assert client.get("/api/v1/batches/missing").status_code == 404
