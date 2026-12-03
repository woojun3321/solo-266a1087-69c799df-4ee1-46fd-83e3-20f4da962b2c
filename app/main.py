"""FastAPI 应用：TCP 字节到达核对服务。

接口一览（前缀 /api/v1）：
  PUT  /connections/{connection_id}/window        网管指定/更新观察时段
  GET  /connections/{connection_id}/window
  POST /batches                                   分批提交抓包摘要（支持补交/待对齐）
  GET  /batches                                   批次清单（可按连接过滤）
  GET  /batches/{batch_id}                        批次详情（含对齐状态与更正历史）
  PUT  /batches/{batch_id}                        更正：原子替换整批，失败保留原批
  GET  /connections/{connection_id}/alignment    对齐状态（偏移、待对齐批号、证据版本）
  GET  /connections/{connection_id}/verdict       按序号区间返回核对结论
  GET  /health
"""

from __future__ import annotations

import os
import tempfile
import time
from typing import Optional

from fastapi import FastAPI, HTTPException, Query

from . import __version__
from .alignment import AlignmentConflict, apply_offset, solve_alignment
from .db import Database
from .schemas import BatchCorrectionIn, BatchIn, WindowIn
from .verdict import compute_verdict


def _default_db_path() -> str:
    env = os.environ.get("TCP_AUDIT_DB")
    if env:
        return env
    # 容器内 /data 由卷挂载；本地开发无 /data 写权限时回退到临时目录
    if os.path.isdir("/data") and os.access("/data", os.W_OK):
        return "/data/tcp_audit.db"
    return os.path.join(tempfile.gettempdir(), "tcp_audit.db")


def create_app(db_path: Optional[str] = None) -> FastAPI:
    db_path = db_path or _default_db_path()
    app = FastAPI(
        title="跨机房 TCP 字节到达核对服务",
        version=__version__,
        description="基于同连接两端单向抓包摘要，核对观察窗内发出的 TCP 字节是否到达对侧；"
        "支持多探针接收批按同包标记接力对齐。",
    )
    app.state.db = Database(db_path)

    def db() -> Database:
        return app.state.db

    @app.get("/health")
    def health():
        return {"status": "ok", "version": __version__}

    # ---- 观察窗 -------------------------------------------------------

    @app.put("/api/v1/connections/{connection_id}/window")
    def put_window(connection_id: str, body: WindowIn):
        db().upsert_window(connection_id, body.start_ms, body.end_ms)
        return {"connection_id": connection_id, "start_ms": body.start_ms, "end_ms": body.end_ms}

    @app.get("/api/v1/connections/{connection_id}/window")
    def get_window(connection_id: str):
        win = db().get_window(connection_id)
        if win is None:
            raise HTTPException(404, "该连接尚未指定观察时段")
        return win

    # ---- 批次提交 / 查询 / 更正 ---------------------------------------

    @app.post("/api/v1/batches", status_code=201)
    def post_batch(body: BatchIn):
        database = db()
        packets = [p.model_dump() for p in body.packets]
        coverage = [c.model_dump() for c in body.coverage_periods]
        now = int(time.time() * 1000)
        with database.lock:
            if database.batch_exists(body.batch_id):
                raise HTTPException(
                    409,
                    f"批次 {body.batch_id} 已存在；更正请使用 PUT /batches/{body.batch_id}",
                )
            try:
                with database.tx() as conn:
                    # 先以 pending 占位写入，求解后在同一事务内更新为最终状态；
                    # 求解抛冲突则整个事务回滚，此前证据完整保留。
                    initial = "pending" if body.alignment == "auto" else "aligned"
                    initial_off = None if initial == "pending" else 0
                    database.insert_batch(
                        conn, body.batch_id, body.connection_id, body.side, now,
                        packets, coverage, body.alignment, initial, initial_off,
                    )
                    if body.side == "receiver":
                        statuses = _resolve_connection(database, body.connection_id)
                        database.apply_alignment_statuses(conn, statuses)
                    database.bump_revision(conn, body.connection_id)
            except AlignmentConflict as exc:
                raise HTTPException(409, f"同包标记对照冲突，已拒绝本次提交并保留原有证据: {exc}") from exc
        return _batch_response(body.batch_id)

    @app.get("/api/v1/batches")
    def list_batches(connection_id: Optional[str] = Query(None)):
        return {"batches": db().list_batches(connection_id)}

    @app.get("/api/v1/batches/{batch_id}")
    def get_batch(batch_id: str):
        return _batch_response(batch_id)

    @app.put("/api/v1/batches/{batch_id}")
    def correct_batch(batch_id: str, body: BatchCorrectionIn):
        database = db()
        with database.lock:
            existing = database.get_batch(batch_id)
            if existing is None:
                raise HTTPException(404, f"批次 {batch_id} 不存在，无法更正")
            # 与原批方向一致的约束：sender 批不允许附带无漏采时段与同包标记
            if existing["side"] == "sender":
                if body.coverage_periods:
                    raise HTTPException(422, "sender 批次不能包含 coverage_periods")
                if any(p.packet_tag for p in body.packets):
                    raise HTTPException(422, "sender 批次不能包含 packet_tag 同包标记")
            # 待对齐批（auto 模式）更正后仍须保留至少一个共见标记，否则永远无法接续
            if existing["alignment_mode"] == "auto" and not any(
                p.packet_tag for p in body.packets
            ):
                raise HTTPException(422, "待对齐批的更正必须保留至少一个 packet_tag 共见报文")
            packets = [p.model_dump() for p in body.packets]
            coverage = [c.model_dump() for c in body.coverage_periods]
            try:
                with database.tx() as conn:
                    database.replace_batch(
                        conn, batch_id, packets, coverage, int(time.time() * 1000)
                    )
                    # 更正可能切断或重建对照：整条连接重新求解，
                    # 受影响（失去唯一对照路径）的批次自动回到 pending。
                    statuses = _resolve_connection(database, existing["connection_id"])
                    database.apply_alignment_statuses(conn, statuses)
                    database.bump_revision(conn, existing["connection_id"])
            except AlignmentConflict as exc:
                raise HTTPException(409, f"同包标记对照冲突，已拒绝本次更正并保留原批: {exc}") from exc
            except Exception as exc:  # 任何其它失败也回滚，原批保留
                raise HTTPException(500, f"更正失败，已保留原批: {exc}") from exc
        return _batch_response(batch_id)

    # ---- 对齐状态 -----------------------------------------------------

    @app.get("/api/v1/connections/{connection_id}/alignment")
    def get_alignment(connection_id: str):
        database = db()
        batches = database.list_batches(connection_id)
        receiver = [b for b in batches if b["side"] == "receiver"]
        if not batches:
            raise HTTPException(404, "该连接尚无任何批次")
        pending = database.get_pending_batches(connection_id)
        return {
            "connection_id": connection_id,
            "evidence_revision": database.get_revision(connection_id),
            "receiver_batches": [
                {
                    "batch_id": b["batch_id"],
                    "alignment_mode": b["alignment_mode"],
                    "alignment": b["alignment"],
                    "seq_offset": b["seq_offset"],
                }
                for b in receiver
            ],
            "pending_batches": pending,
        }

    # ---- 核对结论 -----------------------------------------------------

    @app.get("/api/v1/connections/{connection_id}/verdict")
    def get_verdict(connection_id: str):
        database = db()
        win = database.get_window(connection_id)
        if win is None:
            raise HTTPException(404, "该连接尚未指定观察时段，无法核对")
        with database.lock:
            # 同一把锁内一次性取齐：结论与待对齐批号必然来自同一版证据
            sender_packets = database.get_packets(connection_id, "sender")
            # 待对齐批的包和无漏采时段暂不采用
            receiver_packets = database.get_packets(
                connection_id, "receiver", aligned_only=True
            )
            coverage = database.get_coverage(connection_id, aligned_only=True)
            pending = database.get_pending_batches(connection_id)
            revision = database.get_revision(connection_id)
            result = compute_verdict(
                sender_packets, receiver_packets, coverage,
                win["start_ms"], win["end_ms"],
            )
        result["connection_id"] = connection_id
        result["evidence_revision"] = revision
        result["pending_batches"] = pending
        result["counts"] = {
            "sender_packets": len(sender_packets),
            "receiver_packets_aligned": len(receiver_packets),
            "coverage_periods_aligned": len(coverage),
            "pending_batches": len(pending),
        }
        return result

    # ---- 辅助 ---------------------------------------------------------

    def _resolve_connection(database: Database, connection_id: str):
        """读取连接内全部接收批（含事务内刚写入的新批），求解并返回落库状态。

        db 层方法与当前事务共用同一 SQLite 连接，未提交的占位行同样可见。
        """
        return solve_alignment(
            database.get_receiver_batches_for_alignment(connection_id)
        )

    def _batch_response(batch_id: str):
        full = db().get_batch_full(batch_id)
        if full is None:
            raise HTTPException(404, f"批次 {batch_id} 不存在")
        meta, data = full["meta"], full["data"]
        # 已对齐的待对齐批同时给出平移后的序号，便于直接核对；原始 seq 仍在 packets 内
        aligned_packets = None
        if meta["alignment"] == "aligned" and meta["seq_offset"]:
            aligned_packets = apply_offset(data["packets"], meta["seq_offset"])
        return {
            "batch_id": meta["batch_id"],
            "connection_id": meta["connection_id"],
            "side": meta["side"],
            "alignment_mode": meta["alignment_mode"],
            "alignment": meta["alignment"],
            "seq_offset": meta["seq_offset"],
            "aligned_packets": aligned_packets,
            "created_at_ms": meta["created_at_ms"],
            "replaced_at_ms": meta["replaced_at_ms"],
            "packets": data["packets"],
            "coverage_periods": data["coverage"],
            "corrections": [
                {
                    "corrected_at_ms": c["corrected_at_ms"],
                    "old_snapshot": c["old_snapshot"],
                    "new_snapshot": c["new_snapshot"],
                }
                for c in full["corrections"]
            ],
        }

    return app


app = create_app()
