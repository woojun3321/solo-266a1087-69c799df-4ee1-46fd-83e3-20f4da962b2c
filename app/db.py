"""SQLite 持久化层。

每个批（batch）是一次不可变的提交；更正时整批在同一个事务里替换，
失败（校验/约束错误）则原批完整保留。
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
from contextlib import contextmanager
from typing import Any, Dict, List, Optional

SCHEMA = """
CREATE TABLE IF NOT EXISTS windows (
    connection_id TEXT NOT NULL,
    start_ms      INTEGER NOT NULL,
    end_ms        INTEGER NOT NULL,
    PRIMARY KEY (connection_id)
);

CREATE TABLE IF NOT EXISTS batches (
    batch_id      TEXT NOT NULL,
    connection_id TEXT NOT NULL,
    side          TEXT NOT NULL CHECK (side IN ('sender', 'receiver')),
    created_at_ms INTEGER NOT NULL,
    replaced_at_ms INTEGER,
    PRIMARY KEY (batch_id)
);

CREATE TABLE IF NOT EXISTS packets (
    batch_id      TEXT NOT NULL,
    connection_id TEXT NOT NULL,
    side          TEXT NOT NULL,
    t_ms          INTEGER NOT NULL,
    seq           INTEGER NOT NULL,
    payload_len   INTEGER NOT NULL,
    retransmission INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS coverage_periods (
    batch_id      TEXT NOT NULL,
    connection_id TEXT NOT NULL,
    start_ms      INTEGER NOT NULL,
    end_ms        INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS corrections (
    batch_id       TEXT NOT NULL,
    corrected_at_ms INTEGER NOT NULL,
    old_snapshot   TEXT NOT NULL,
    new_snapshot   TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_pk_conn ON packets (connection_id, side);
CREATE INDEX IF NOT EXISTS idx_cov_conn ON coverage_periods (connection_id);
CREATE INDEX IF NOT EXISTS idx_batches_conn ON batches (connection_id);
"""


class Database:
    def __init__(self, path: str):
        self.path = path
        directory = os.path.dirname(os.path.abspath(path))
        os.makedirs(directory, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        with self._conn:
            self._conn.executescript(SCHEMA)

    @property
    def lock(self) -> threading.RLock:
        return self._lock

    @contextmanager
    def tx(self):
        with self._lock:
            try:
                yield self._conn
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise

    # ---- 观察窗 -------------------------------------------------------

    def upsert_window(self, connection_id: str, start_ms: int, end_ms: int) -> None:
        with self.tx() as conn:
            conn.execute(
                "INSERT INTO windows(connection_id, start_ms, end_ms) VALUES (?,?,?) "
                "ON CONFLICT(connection_id) DO UPDATE SET start_ms=excluded.start_ms, end_ms=excluded.end_ms",
                (connection_id, start_ms, end_ms),
            )

    def get_window(self, connection_id: str) -> Optional[Dict[str, Any]]:
        cur = self._conn.execute(
            "SELECT connection_id, start_ms, end_ms FROM windows WHERE connection_id=?",
            (connection_id,),
        )
        row = cur.fetchone()
        return dict(row) if row else None

    # ---- 批 / 包 / 覆盖时段 -------------------------------------------

    def batch_exists(self, batch_id: str) -> bool:
        cur = self._conn.execute("SELECT 1 FROM batches WHERE batch_id=?", (batch_id,))
        return cur.fetchone() is not None

    def get_batch(self, batch_id: str) -> Optional[Dict[str, Any]]:
        cur = self._conn.execute("SELECT * FROM batches WHERE batch_id=?", (batch_id,))
        row = cur.fetchone()
        return dict(row) if row else None

    def insert_batch(
        self,
        batch_id: str,
        connection_id: str,
        side: str,
        created_at_ms: int,
        packets: List[Dict[str, Any]],
        coverage: List[Dict[str, int]],
    ) -> None:
        with self.tx() as conn:
            conn.execute(
                "INSERT INTO batches(batch_id, connection_id, side, created_at_ms) VALUES (?,?,?,?)",
                (batch_id, connection_id, side, created_at_ms),
            )
            conn.executemany(
                "INSERT INTO packets(batch_id, connection_id, side, t_ms, seq, payload_len, retransmission) "
                "VALUES (?,?,?,?,?,?,?)",
                [
                    (batch_id, connection_id, side, p["t_ms"], p["seq"], p["payload_len"],
                     1 if p.get("retransmission") else 0)
                    for p in packets
                ],
            )
            conn.executemany(
                "INSERT INTO coverage_periods(batch_id, connection_id, start_ms, end_ms) VALUES (?,?,?,?)",
                [(batch_id, connection_id, c["start_ms"], c["end_ms"]) for c in coverage],
            )

    def replace_batch(
        self,
        batch_id: str,
        packets: List[Dict[str, Any]],
        coverage: List[Dict[str, int]],
        corrected_at_ms: int,
    ) -> None:
        """整批原子替换。任一步失败抛异常，事务回滚，原批保留。"""
        old = self.get_batch_full(batch_id)
        assert old is not None
        with self.tx() as conn:
            conn.execute("DELETE FROM packets WHERE batch_id=?", (batch_id,))
            conn.execute("DELETE FROM coverage_periods WHERE batch_id=?", (batch_id,))
            side = old["meta"]["side"]
            connection_id = old["meta"]["connection_id"]
            conn.executemany(
                "INSERT INTO packets(batch_id, connection_id, side, t_ms, seq, payload_len, retransmission) "
                "VALUES (?,?,?,?,?,?,?)",
                [
                    (batch_id, connection_id, side, p["t_ms"], p["seq"], p["payload_len"],
                     1 if p.get("retransmission") else 0)
                    for p in packets
                ],
            )
            conn.executemany(
                "INSERT INTO coverage_periods(batch_id, connection_id, start_ms, end_ms) VALUES (?,?,?,?)",
                [(batch_id, connection_id, c["start_ms"], c["end_ms"]) for c in coverage],
            )
            conn.execute(
                "UPDATE batches SET replaced_at_ms=? WHERE batch_id=?",
                (corrected_at_ms, batch_id),
            )
            conn.execute(
                "INSERT INTO corrections(batch_id, corrected_at_ms, old_snapshot, new_snapshot) "
                "VALUES (?,?,?,?)",
                (batch_id, corrected_at_ms, json.dumps(old["data"], sort_keys=True),
                 json.dumps({"packets": packets, "coverage": coverage}, sort_keys=True)),
            )

    def get_batch_full(self, batch_id: str) -> Optional[Dict[str, Any]]:
        meta = self.get_batch(batch_id)
        if meta is None:
            return None
        packets = [
            dict(r)
            for r in self._conn.execute(
                "SELECT t_ms, seq, payload_len, retransmission FROM packets WHERE batch_id=? ORDER BY rowid",
                (batch_id,),
            ).fetchall()
        ]
        for p in packets:
            p["retransmission"] = bool(p["retransmission"])
        coverage = [
            {"start_ms": r["start_ms"], "end_ms": r["end_ms"]}
            for r in self._conn.execute(
                "SELECT start_ms, end_ms FROM coverage_periods WHERE batch_id=? ORDER BY start_ms",
                (batch_id,),
            ).fetchall()
        ]
        corrections = [
            dict(r)
            for r in self._conn.execute(
                "SELECT corrected_at_ms, old_snapshot, new_snapshot FROM corrections "
                "WHERE batch_id=? ORDER BY corrected_at_ms",
                (batch_id,),
            ).fetchall()
        ]
        return {"meta": meta, "data": {"packets": packets, "coverage": coverage},
                "corrections": corrections}

    def list_batches(self, connection_id: Optional[str] = None) -> List[Dict[str, Any]]:
        if connection_id is None:
            rows = self._conn.execute(
                "SELECT * FROM batches ORDER BY connection_id, created_at_ms"
            ).fetchall()
        else:
            rows = self._conn.execute(
                "SELECT * FROM batches WHERE connection_id=? ORDER BY created_at_ms",
                (connection_id,),
            ).fetchall()
        return [dict(r) for r in rows]

    # ---- 核对所需的原始数据 -------------------------------------------

    def get_packets(self, connection_id: str, side: str) -> List[Dict[str, Any]]:
        rows = self._conn.execute(
            "SELECT t_ms, seq, payload_len, retransmission FROM packets "
            "WHERE connection_id=? AND side=? ORDER BY t_ms, rowid",
            (connection_id, side),
        ).fetchall()
        out = [dict(r) for r in rows]
        for p in out:
            p["retransmission"] = bool(p["retransmission"])
        return out

    def get_coverage(self, connection_id: str) -> List[Dict[str, int]]:
        rows = self._conn.execute(
            "SELECT start_ms, end_ms FROM coverage_periods WHERE connection_id=? ORDER BY start_ms",
            (connection_id,),
        ).fetchall()
        return [dict(r) for r in rows]

    def close(self) -> None:
        self._conn.close()
