"""FastAPI 应用：TCP 字节到达核对服务。

接口一览（前缀 /api/v1）：
  PUT  /connections/{connection_id}/window        网管指定/更新观察时段
  GET  /connections/{connection_id}/window
  POST /batches                                   分批提交抓包摘要（支持补交）
  GET  /batches                                   批次清单（可按连接过滤）
  GET  /batches/{batch_id}                        批次详情（含更正历史）
  PUT  /batches/{batch_id}                        更正：原子替换整批，失败保留原批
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
        description="基于同连接两端单向抓包摘要，核对观察窗内发出的 TCP 字节是否到达对侧。",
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
        with database.lock:
            if database.batch_exists(body.batch_id):
                raise HTTPException(409, f"批次 {body.batch_id} 已存在；更正请使用 PUT /batches/{body.batch_id}")
            now = int(time.time() * 1000)
            packets = [p.model_dump() for p in body.packets]
            coverage = [c.model_dump() for c in body.coverage_periods]
            database.insert_batch(
                body.batch_id, body.connection_id, body.side, now, packets, coverage
            )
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
            # 与原批方向一致的约束：sender 批不允许附带无漏采时段
            if existing["side"] == "sender" and body.coverage_periods:
                raise HTTPException(422, "sender 批次不能包含 coverage_periods")
            packets = [p.model_dump() for p in body.packets]
            coverage = [c.model_dump() for c in body.coverage_periods]
            try:
                database.replace_batch(
                    batch_id, packets, coverage, int(time.time() * 1000)
                )
            except Exception as exc:  # 任何失败都回滚，原批保留
                raise HTTPException(500, f"更正失败，已保留原批: {exc}") from exc
        return _batch_response(batch_id)

    # ---- 核对结论 -----------------------------------------------------

    @app.get("/api/v1/connections/{connection_id}/verdict")
    def get_verdict(connection_id: str):
        database = db()
        win = database.get_window(connection_id)
        if win is None:
            raise HTTPException(404, "该连接尚未指定观察时段，无法核对")
        with database.lock:
            sender_packets = database.get_packets(connection_id, "sender")
            receiver_packets = database.get_packets(connection_id, "receiver")
            coverage = database.get_coverage(connection_id)
            result = compute_verdict(
                sender_packets, receiver_packets, coverage,
                win["start_ms"], win["end_ms"],
            )
        result["connection_id"] = connection_id
        result["counts"] = {
            "sender_packets": len(sender_packets),
            "receiver_packets": len(receiver_packets),
            "coverage_periods": len(coverage),
        }
        return result

    def _batch_response(batch_id: str):
        full = db().get_batch_full(batch_id)
        if full is None:
            raise HTTPException(404, f"批次 {batch_id} 不存在")
        meta, data = full["meta"], full["data"]
        return {
            "batch_id": meta["batch_id"],
            "connection_id": meta["connection_id"],
            "side": meta["side"],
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
