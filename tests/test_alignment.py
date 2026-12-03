"""同包标记对齐（多探针接力）端到端自测。

覆盖：
1. auto 批无通路 -> pending，其包与无漏采时段不参与核对；
2. 基准批补交后自动对齐，偏移为 2^32 整数倍（可负），结论刷新；
3. 多批次沿标记接续对齐（A->B->C 两跳）；
4. 对照冲突（非整圈 / 标记推出不同偏移 / 对齐后负序号）整次拒绝，旧证据保留；
5. 更正切断唯一对照 -> 受影响批次回到 pending；更正重建对照 -> 重新对齐；
6. 校验：auto 仅 receiver、auto 必须带标记、同批标记重复、sender 禁带标记；
7. verdict 与 alignment 端点的待对齐批号、证据版本号同源。
"""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app.alignment import SEQ_SPACE, AlignmentConflict, solve_alignment
from app.main import create_app

WRAP = SEQ_SPACE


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


def post_receiver(client, batch_id, conn, packets, coverage=None,
                  alignment="aligned"):
    r = client.post("/api/v1/batches", json={
        "batch_id": batch_id, "connection_id": conn, "side": "receiver",
        "alignment": alignment,
        "packets": packets, "coverage_periods": coverage or [],
    })
    assert r.status_code == 201, r.text
    return r


def status_of(client, conn, batch_id):
    data = client.get(f"/api/v1/connections/{conn}/alignment").json()
    for b in data["receiver_batches"]:
        if b["batch_id"] == batch_id:
            return b
    raise AssertionError(f"批次 {batch_id} 不在对齐状态里")


def verdict_map(client, conn="c1"):
    r = client.get(f"/api/v1/connections/{conn}/verdict")
    assert r.status_code == 200, r.text
    data = r.json()
    vmap = {item["verdict"]: [(item["seq_start"], item["seq_end"])]
            for item in data["results"]}
    return vmap, data


# ---------------------------------------------------------------------

def test_pending_batch_is_excluded_until_baseline_arrives(client):
    set_window(client)
    post_sender(client, "s1", "c1", [
        {"t_ms": 1100, "seq": 1000, "payload_len": 100},
    ])
    # 探针 B 的待对齐批：内部零点比基准高一圈，同一报文原始序号 = 1000+2^32，
    # 靠共见标记 g1 求出偏移 -2^32（负偏移）后平移回 1000
    post_receiver(client, "rB", "c1", [
        {"t_ms": 1300, "seq": 1000 + WRAP, "payload_len": 100,
         "packet_tag": "g1"},
    ], coverage=[{"start_ms": 1000, "end_ms": 2000}], alignment="auto")

    # 尚无基准（没有 aligned 接收批）-> pending，证据不采用
    st = status_of(client, "c1", "rB")
    assert st["alignment"] == "pending" and st["seq_offset"] is None
    vmap, data = verdict_map(client)
    # 发送字节仍在，但无任何已采用接收证据 -> 只能判证据不足
    assert vmap == {"insufficient_evidence": [(1000, 1100)]}
    assert data["pending_batches"] == ["rB"]
    assert data["counts"]["receiver_packets_aligned"] == 0

    # 基准批补交：同一报文 g1，序号 1000 -> rB 偏移 -WRAP，接续对齐成功
    post_receiver(client, "rA", "c1", [
        {"t_ms": 1290, "seq": 1000, "payload_len": 100, "packet_tag": "g1"},
    ])
    st = status_of(client, "c1", "rB")
    assert st["alignment"] == "aligned" and st["seq_offset"] == -WRAP
    vmap, data = verdict_map(client)
    assert vmap["arrived"] == [(1000, 1100)]
    assert data["pending_batches"] == []
    # 详情里同时给原始序号与平移后的序号
    detail = client.get("/api/v1/batches/rB").json()
    assert detail["packets"][0]["seq"] == 1000 + WRAP
    assert detail["aligned_packets"][0]["seq"] == 1000


def test_multi_hop_chain_alignment_with_negative_offset(client):
    set_window(client, conn="chain")
    post_sender(client, "s1", "chain", [
        {"t_ms": 1100, "seq": 0, "payload_len": 300},
    ])
    # 基准探针 A：覆盖 [0,100)
    post_receiver(client, "rA", "chain", [
        {"t_ms": 1200, "seq": 0, "payload_len": 100, "packet_tag": "g1"},
    ])
    # 探针 B：比 A 高一圈（同一报文 g1 的内部序号 = 0+WRAP），经 g1 接 A，
    # 偏移应为 -WRAP；g2 对齐后序号 100，平移后覆盖 [100,200)
    post_receiver(client, "rB", "chain", [
        {"t_ms": 1300, "seq": WRAP, "payload_len": 100, "packet_tag": "g1"},
        {"t_ms": 1301, "seq": WRAP + 100, "payload_len": 100, "packet_tag": "g2"},
    ], alignment="auto")
    # 探针 C：只与 B 共见 g2（同一报文内部序号 = 100+2*WRAP），
    # 偏移 -2*WRAP（两跳接续），平移后覆盖 [100,200)
    post_receiver(client, "rC", "chain", [
        {"t_ms": 1400, "seq": 2 * WRAP + 100, "payload_len": 100,
         "packet_tag": "g2"},
    ], coverage=[{"start_ms": 1000, "end_ms": 2000}], alignment="auto")

    assert status_of(client, "chain", "rB") == {
        "batch_id": "rB", "alignment_mode": "auto",
        "alignment": "aligned", "seq_offset": -WRAP,
    }
    assert status_of(client, "chain", "rC")["seq_offset"] == -2 * WRAP
    vmap, data = verdict_map(client, "chain")
    # 三个探针的包平移后覆盖 [0,200) 全部到达
    assert vmap["arrived"] == [(0, 200)]
    assert data["pending_batches"] == []


def test_conflict_non_wraparound_delta_rejects_and_keeps_evidence(client):
    set_window(client)
    post_sender(client, "s1", "c1", [{"t_ms": 1100, "seq": 0, "payload_len": 50}])
    post_receiver(client, "rA", "c1", [
        {"t_ms": 1200, "seq": 1000, "payload_len": 10, "packet_tag": "g1"},
    ])
    before = client.get("/api/v1/batches/rA").json()
    # 序号差 7 不是 2^32 整数倍 -> 冲突，整次提交拒绝
    r = client.post("/api/v1/batches", json={
        "batch_id": "rBad", "connection_id": "c1", "side": "receiver",
        "alignment": "auto",
        "packets": [
            {"t_ms": 1300, "seq": 1007, "payload_len": 10, "packet_tag": "g1"},
        ],
    })
    assert r.status_code == 409, r.text
    # 新批不存在，旧批与既有结论不动
    assert client.get("/api/v1/batches/rBad").status_code == 404
    assert client.get("/api/v1/batches/rA").json()["packets"] == before["packets"]
    assert client.get("/api/v1/connections/c1/alignment").json()["pending_batches"] == []


def test_conflict_two_tags_imply_different_offsets(client):
    set_window(client)
    post_receiver(client, "rA", "c1", [
        {"t_ms": 1200, "seq": WRAP + 100, "payload_len": 10, "packet_tag": "g1"},
        {"t_ms": 1201, "seq": WRAP + 200, "payload_len": 10, "packet_tag": "g2"},
    ])
    # g1 推出偏移 +WRAP（100 -> WRAP+100），g2 推出偏移 -WRAP（200+2WRAP -> WRAP+200），
    # 同一批两个标记自相矛盾 -> 409
    r = client.post("/api/v1/batches", json={
        "batch_id": "rBad", "connection_id": "c1", "side": "receiver",
        "alignment": "auto",
        "packets": [
            {"t_ms": 1300, "seq": 100, "payload_len": 10, "packet_tag": "g1"},
            {"t_ms": 1301, "seq": 200 + 2 * WRAP, "payload_len": 10, "packet_tag": "g2"},
        ],
    })
    assert r.status_code == 409
    assert client.get("/api/v1/batches/rBad").status_code == 404


def test_negative_aligned_seq_rejects(client):
    set_window(client)
    post_receiver(client, "rA", "c1", [
        {"t_ms": 1200, "seq": WRAP + 5, "payload_len": 10, "packet_tag": "g1"},
    ])
    # 偏移 -WRAP 后该批还有一个无标记小包 seq=3 -> 3-WRAP < 0 -> 拒绝
    r = client.post("/api/v1/batches", json={
        "batch_id": "rNeg", "connection_id": "c1", "side": "receiver",
        "alignment": "auto",
        "packets": [
            {"t_ms": 1300, "seq": 5, "payload_len": 5},
            {"t_ms": 1301, "seq": 2 * WRAP + 5, "payload_len": 10,
             "packet_tag": "g1"},
        ],
    })
    assert r.status_code == 409
    assert "为负" in r.json()["detail"]
    assert client.get("/api/v1/batches/rNeg").status_code == 404


def test_correction_cuts_unique_bridge_then_rebuilds(client):
    set_window(client, conn="chain")
    post_sender(client, "s1", "chain", [
        {"t_ms": 1100, "seq": 0, "payload_len": 200},
    ])
    post_receiver(client, "rA", "chain", [
        {"t_ms": 1200, "seq": 0, "payload_len": 100, "packet_tag": "g1"},
    ])
    # B 是桥：g1 接基准 A（同一报文内部高一圈），g2 再接 C；平移后覆盖 [100,200)
    post_receiver(client, "rB", "chain", [
        {"t_ms": 1300, "seq": WRAP, "payload_len": 100, "packet_tag": "g1"},
        {"t_ms": 1301, "seq": WRAP + 100, "payload_len": 100, "packet_tag": "g2"},
    ], alignment="auto")
    post_receiver(client, "rC", "chain", [
        {"t_ms": 1400, "seq": 2 * WRAP + 100, "payload_len": 100,
         "packet_tag": "g2"},
    ], alignment="auto")
    assert status_of(client, "chain", "rC")["alignment"] == "aligned"
    vmap, _ = verdict_map(client, "chain")
    assert vmap["arrived"] == [(0, 200)]

    # 更正 B：拿掉 g1，B、C 同时失去通往基准的路径 -> 都回 pending
    r = client.put("/api/v1/batches/rB", json={
        "packets": [
            {"t_ms": 1301, "seq": WRAP + 100, "payload_len": 100,
             "packet_tag": "g2"},
        ],
        "coverage_periods": [],
    })
    assert r.status_code == 200, r.text
    assert status_of(client, "chain", "rB")["alignment"] == "pending"
    assert status_of(client, "chain", "rC")["alignment"] == "pending"
    vmap, data = verdict_map(client, "chain")
    assert data["pending_batches"] == ["rB", "rC"]
    # 只剩基准 A 的前 100B；B/C 的包与无漏采时段都不采用，后 100B 证据不足
    assert vmap["arrived"] == [(0, 100)]
    assert vmap["insufficient_evidence"] == [(100, 200)]
    assert "not_arrived" not in vmap

    # 再更正 B 恢复 g1 -> 整条链重新对齐
    r = client.put("/api/v1/batches/rB", json={
        "packets": [
            {"t_ms": 1300, "seq": WRAP, "payload_len": 100, "packet_tag": "g1"},
            {"t_ms": 1301, "seq": WRAP + 100, "payload_len": 100,
             "packet_tag": "g2"},
        ],
        "coverage_periods": [],
    })
    assert r.status_code == 200
    assert status_of(client, "chain", "rC")["alignment"] == "aligned"
    vmap, data = verdict_map(client, "chain")
    assert data["pending_batches"] == []
    assert vmap["arrived"] == [(0, 200)]
    # 更正历史仍完整
    assert len(client.get("/api/v1/batches/rB").json()["corrections"]) == 2


def test_correction_conflict_keeps_original_alignment(client):
    set_window(client)
    post_receiver(client, "rA", "c1", [
        {"t_ms": 1200, "seq": 100, "payload_len": 10, "packet_tag": "g1"},
    ])
    post_receiver(client, "rB", "c1", [
        {"t_ms": 1300, "seq": 100 + WRAP, "payload_len": 10, "packet_tag": "g1"},
    ], alignment="auto")
    assert status_of(client, "c1", "rB")["seq_offset"] == -WRAP
    # 更正 rB 造成非整圈冲突 -> 409，rB 原包与对齐状态保留
    r = client.put("/api/v1/batches/rB", json={
        "packets": [
            {"t_ms": 1300, "seq": 103, "payload_len": 10, "packet_tag": "g1"},
        ],
        "coverage_periods": [],
    })
    assert r.status_code == 409
    got = client.get("/api/v1/batches/rB").json()
    assert got["packets"][0]["seq"] == 100 + WRAP
    assert got["alignment"] == "aligned" and got["seq_offset"] == -WRAP
    assert len(got["corrections"]) == 0


def test_validation_rules(client):
    set_window(client, "v1")
    # auto 仅 receiver
    r = client.post("/api/v1/batches", json={
        "batch_id": "x1", "connection_id": "v1", "side": "sender",
        "alignment": "auto",
        "packets": [{"t_ms": 1, "seq": 0, "payload_len": 1, "packet_tag": "g"}],
    })
    assert r.status_code == 422
    # auto 必须至少一个标记
    r = client.post("/api/v1/batches", json={
        "batch_id": "x2", "connection_id": "v1", "side": "receiver",
        "alignment": "auto", "packets": [{"t_ms": 1, "seq": 0, "payload_len": 1}],
    })
    assert r.status_code == 422
    # sender 禁带 packet_tag
    r = client.post("/api/v1/batches", json={
        "batch_id": "x3", "connection_id": "v1", "side": "sender",
        "packets": [{"t_ms": 1, "seq": 0, "payload_len": 1, "packet_tag": "g"}],
    })
    assert r.status_code == 422
    # 同批内标记重复
    r = client.post("/api/v1/batches", json={
        "batch_id": "x4", "connection_id": "v1", "side": "receiver",
        "alignment": "auto",
        "packets": [
            {"t_ms": 1, "seq": 0, "payload_len": 1, "packet_tag": "g"},
            {"t_ms": 2, "seq": 1, "payload_len": 1, "packet_tag": "g"},
        ],
    })
    assert r.status_code == 422
    # pending 批更正时丢掉全部标记 -> 422
    post_receiver(client, "x5", "v1", [
        {"t_ms": 1, "seq": 0, "payload_len": 1, "packet_tag": "g"},
    ], alignment="auto")
    r = client.put("/api/v1/batches/x5", json={
        "packets": [{"t_ms": 1, "seq": 0, "payload_len": 1}],
        "coverage_periods": [],
    })
    assert r.status_code == 422


def test_legacy_aligned_batches_still_work_without_tags(client):
    # 不带 alignment 字段默认 aligned，行为与旧接口完全一致
    set_window(client, "leg")
    post_sender(client, "s1", "leg", [
        {"t_ms": 1100, "seq": 0, "payload_len": 100},
    ])
    r = client.post("/api/v1/batches", json={
        "batch_id": "r1", "connection_id": "leg", "side": "receiver",
        "packets": [{"t_ms": 1200, "seq": 0, "payload_len": 100}],
        "coverage_periods": [],
    })
    assert r.status_code == 201
    body = r.json()
    assert body["alignment_mode"] == "aligned"
    assert body["alignment"] == "aligned" and body["seq_offset"] == 0
    assert "packet_tag" not in body["packets"][0]
    vmap, data = verdict_map(client, "leg")
    assert vmap["arrived"] == [(0, 100)]
    assert data["evidence_revision"] >= 1
    assert data["pending_batches"] == []


def test_evidence_revision_advances_and_verdict_excludes_pending_coverage(client):
    set_window(client, "rev")
    post_sender(client, "s1", "rev", [
        {"t_ms": 1500, "seq": 0, "payload_len": 100},
    ])
    # 待对齐批声明了完整无漏采时段；pending 期间该时段不得用于判未到
    post_receiver(client, "rP", "rev", [
        {"t_ms": 1600, "seq": WRAP, "payload_len": 10, "packet_tag": "g1"},
    ], coverage=[{"start_ms": 1000, "end_ms": 2000}], alignment="auto")
    vmap, data = verdict_map(client, "rev")
    assert data["pending_batches"] == ["rP"]
    # 待对齐批的包与无漏采时段均不采用：没有 arrived/not_arrived，只有证据不足
    assert vmap == {"insufficient_evidence": [(0, 100)]}
    rev_before = data["evidence_revision"]
    align = client.get("/api/v1/connections/rev/alignment").json()
    assert align["evidence_revision"] == rev_before  # 同一版证据
    assert align["pending_batches"] == ["rP"]

    # 补交基准批 -> 版本号前进，结论可正常产出
    post_receiver(client, "rA", "rev", [
        {"t_ms": 1550, "seq": 0, "payload_len": 10, "packet_tag": "g1"},
    ])
    vmap, data = verdict_map(client, "rev")
    assert data["evidence_revision"] > rev_before
    assert data["pending_batches"] == []


def test_zero_offset_auto_batch_and_multiple_baselines(client):
    set_window(client, "z")
    post_sender(client, "s1", "z", [
        {"t_ms": 1100, "seq": 0, "payload_len": 100},
    ])
    # 两个已对齐基准批共存，均为可信根
    post_receiver(client, "rA1", "z", [
        {"t_ms": 1200, "seq": 0, "payload_len": 50, "packet_tag": "g1"},
    ], coverage=[{"start_ms": 1000, "end_ms": 2000}])
    post_receiver(client, "rA2", "z", [
        {"t_ms": 1201, "seq": 50, "payload_len": 50, "packet_tag": "g2"},
    ])
    # auto 批与基准同圈：标记推出偏移 0（仍是合法的 2^32 整数倍）
    post_receiver(client, "rZ", "z", [
        {"t_ms": 1300, "seq": 0, "payload_len": 50, "packet_tag": "g1"},
        {"t_ms": 1301, "seq": 50, "payload_len": 50, "packet_tag": "g2"},
    ], alignment="auto")
    st = status_of(client, "z", "rZ")
    assert st["alignment"] == "aligned" and st["seq_offset"] == 0
    detail = client.get("/api/v1/batches/rZ").json()
    assert detail["aligned_packets"] is None  # 偏移为 0 时不重复输出平移副本
    vmap, _ = verdict_map(client, "z")
    assert vmap["arrived"] == [(0, 100)]


# ----------------------- 求解器纯单元测试 -----------------------------

def test_positive_offset_when_probe_zero_is_lower(client):
    # 探针内部零点比基准低一圈：同一报文原始序号 1000-WRAP 不允许（seq 非负），
    # 改用小序号场景：基准报文 seq=WRAP+50，探针见到 50，偏移 +WRAP 后对齐。
    set_window(client, "pos")
    post_sender(client, "s1", "pos", [
        {"t_ms": 1100, "seq": WRAP + 50, "payload_len": 50},
    ])
    post_receiver(client, "rA", "pos", [
        {"t_ms": 1200, "seq": WRAP + 50, "payload_len": 50, "packet_tag": "g1"},
    ])
    post_receiver(client, "rLow", "pos", [
        {"t_ms": 1300, "seq": 50, "payload_len": 50, "packet_tag": "g1"},
    ], alignment="auto")
    st = status_of(client, "pos", "rLow")
    assert st["alignment"] == "aligned" and st["seq_offset"] == WRAP
    detail = client.get("/api/v1/batches/rLow").json()
    assert detail["aligned_packets"][0]["seq"] == WRAP + 50
    vmap, _ = verdict_map(client, "pos")
    assert vmap["arrived"] == [(WRAP + 50, WRAP + 100)]


def test_solver_unit_multi_hop_and_conflicts():
    base = [
        {"batch_id": "A", "alignment": "aligned",
         "packets": [{"seq": 100, "packet_tag": "g1"}]},
        {"batch_id": "B", "alignment": "auto",
         "packets": [{"seq": 100 + WRAP, "packet_tag": "g1"},
                     {"seq": 200 + WRAP, "packet_tag": "g2"}]},
        {"batch_id": "C", "alignment": "auto",
         "packets": [{"seq": 200 + 2 * WRAP, "packet_tag": "g2"}]},
    ]
    res = solve_alignment(base)
    assert res["A"] == {"alignment": "aligned", "seq_offset": 0}
    assert res["B"] == {"alignment": "aligned", "seq_offset": -WRAP}
    assert res["C"] == {"alignment": "aligned", "seq_offset": -2 * WRAP}

    # 接不上基准的孤立批保持 pending
    isolated = base + [{"batch_id": "D", "alignment": "auto",
                        "packets": [{"seq": 9, "packet_tag": "gx"}]}]
    res = solve_alignment(isolated)
    assert res["D"] == {"alignment": "pending", "seq_offset": None}

    # 非整圈差
    bad = [
        {"batch_id": "A", "alignment": "aligned",
         "packets": [{"seq": 0, "packet_tag": "g"}]},
        {"batch_id": "B", "alignment": "auto",
         "packets": [{"seq": 3, "packet_tag": "g"}]},
    ]
    with pytest.raises(AlignmentConflict):
        solve_alignment(bad)

    # 同批标记重复
    dup = [
        {"batch_id": "A", "alignment": "aligned",
         "packets": [{"seq": 0, "packet_tag": "g"},
                     {"seq": 1, "packet_tag": "g"}]},
    ]
    with pytest.raises(AlignmentConflict):
        solve_alignment(dup)

    # 两个基准根经不同标记给同一 auto 批推出不同偏移 -> 冲突
    two_roots = [
        {"batch_id": "A", "alignment": "aligned",
         "packets": [{"seq": 100, "packet_tag": "g1"}]},
        {"batch_id": "B", "alignment": "aligned",
         "packets": [{"seq": 100, "packet_tag": "g2"}]},
        {"batch_id": "C", "alignment": "auto",
         "packets": [
             {"seq": 100 + WRAP, "packet_tag": "g1"},      # 推出 -WRAP
             {"seq": 100 + 2 * WRAP, "packet_tag": "g2"},  # 推出 -2WRAP
         ]},
    ]
    with pytest.raises(AlignmentConflict):
        solve_alignment(two_roots)

    # 两个基准根独立推出相同偏移 -> 一致，正常对齐
    two_roots_ok = [
        {"batch_id": "A", "alignment": "aligned",
         "packets": [{"seq": 100, "packet_tag": "g1"}]},
        {"batch_id": "B", "alignment": "aligned",
         "packets": [{"seq": 200, "packet_tag": "g2"}]},
        {"batch_id": "C", "alignment": "auto",
         "packets": [
             {"seq": 100 + WRAP, "packet_tag": "g1"},  # 推出 -WRAP
             {"seq": 200 + WRAP, "packet_tag": "g2"},  # 同样 -WRAP
         ]},
    ]
    res = solve_alignment(two_roots_ok)
    assert res["C"] == {"alignment": "aligned", "seq_offset": -WRAP}
    assert res["A"]["seq_offset"] == 0 and res["B"]["seq_offset"] == 0


def test_legacy_v1_database_migrates_and_stays_aligned(tmp_path):
    import sqlite3
    from app.db import Database

    path = tmp_path / "legacy.db"
    conn = sqlite3.connect(path)
    # 复刻 v1.0 旧结构（无 alignment / seq_offset / packet_tag / revision 表）
    conn.executescript(
        """
        CREATE TABLE windows (connection_id TEXT NOT NULL, start_ms INTEGER NOT NULL,
            end_ms INTEGER NOT NULL, PRIMARY KEY (connection_id));
        CREATE TABLE batches (batch_id TEXT NOT NULL, connection_id TEXT NOT NULL,
            side TEXT NOT NULL CHECK (side IN ('sender','receiver')),
            created_at_ms INTEGER NOT NULL, replaced_at_ms INTEGER,
            PRIMARY KEY (batch_id));
        CREATE TABLE packets (batch_id TEXT NOT NULL, connection_id TEXT NOT NULL,
            side TEXT NOT NULL, t_ms INTEGER NOT NULL, seq INTEGER NOT NULL,
            payload_len INTEGER NOT NULL, retransmission INTEGER NOT NULL);
        CREATE TABLE coverage_periods (batch_id TEXT NOT NULL, connection_id TEXT NOT NULL,
            start_ms INTEGER NOT NULL, end_ms INTEGER NOT NULL);
        CREATE TABLE corrections (batch_id TEXT NOT NULL, corrected_at_ms INTEGER NOT NULL,
            old_snapshot TEXT NOT NULL, new_snapshot TEXT NOT NULL);
        """
    )
    conn.execute("INSERT INTO windows VALUES ('old',1000,2000)")
    conn.execute("INSERT INTO batches VALUES ('r-old','old','receiver',1234,NULL)")
    conn.execute("INSERT INTO packets VALUES ('r-old','old','receiver',1300,9000,100,0)")
    conn.execute("INSERT INTO coverage_periods VALUES ('r-old','old',1000,2000)")
    conn.commit()
    conn.close()

    db = Database(str(path))
    try:
        full = db.get_batch_full("r-old")
        # 旧批默认成为已对齐基准，偏移规范化为 0，数据不丢
        assert full["meta"]["alignment_mode"] == "aligned"
        assert full["meta"]["alignment"] == "aligned"
        assert full["meta"]["seq_offset"] == 0
        assert full["data"]["packets"] == [
            {"t_ms": 1300, "seq": 9000, "payload_len": 100, "retransmission": False}
        ]
        assert full["data"]["coverage"] == [{"start_ms": 1000, "end_ms": 2000}]
        assert len(db.get_packets("old", "receiver", aligned_only=True)) == 1
        assert len(db.get_coverage("old", aligned_only=True)) == 1
    finally:
        db.close()
