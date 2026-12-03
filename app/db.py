"""SQLite 持久化层。

每个批（batch）是一次不可变的提交；更正时整批在同一个事务里替换，
失败（校验/约束错误）则原批完整保留。

对齐相关：
- batches.alignment：aligned（已对齐，含基准批与已求出偏移的待对齐批）/
  pending（待对齐，尚无通往基准的标记路径）。
- batches.seq_offset：对齐偏移（2^32 整数倍，可负）；pending 时为 NULL。
- packets.packet_tag：网管给共见报文加的同包标记。
- connection_revisions：每条连接一个单调递增的证据版本号，提交/更正/
  观察窗变更成功后 +1；查询返回的结论与待对齐批号取自同一版本。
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
    alignment_mode TEXT NOT NULL DEFAULT 'aligned'
                   CHECK (alignment_mode IN ('aligned', 'auto')),
    alignment     TEXT NOT NULL DEFAULT 'aligned'
                  CHECK (alignment IN ('aligned', 'pending')),
    seq_offset    INTEGER,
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
    retransmission INTEGER NOT NULL,
    packet_tag    TEXT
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

CREATE TABLE IF NOT EXISTS connection_revisions (
    connection_id TEXT NOT NULL,
    revision      INTEGER NOT NULL,
    PRIMARY KEY (connection_id)
);

CREATE INDEX IF NOT EXISTS idx_pk_conn ON packets (connection_id, side);
CREATE INDEX IF NOT EXISTS idx_cov_conn ON coverage_periods (connection_id);
CREATE INDEX IF NOT EXISTS idx_batches_conn ON batches (connection_id);
"""

# 旧库（v1.0，无对齐概念）的增量迁移
_MIGRATIONS = [
    ("batches", "alignment",
     "ALTER TABLE batches ADD COLUMN alignment TEXT NOT NULL DEFAULT 'aligned'"),
    ("batches", "seq_offset",
     "ALTER TABLE batches ADD COLUMN seq_offset INTEGER"),
    ("batches", "alignment_mode",
     "ALTER TABLE batches ADD COLUMN alignment_mode TEXT NOT NULL DEFAULT 'aligned'"),
    ("packets", "packet_tag",
     "ALTER TABLE packets ADD COLUMN packet_tag TEXT"),
]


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
            self._migrate()

    def _migrate(self) -> None:
        for table, column, ddl in _MIGRATIONS:
            cols = {
                r["name"] for r in self._conn.execute(
                    f"PRAGMA table_info({table})"
                ).fetchall()
            }
            if column not in cols:
                self._conn.execute(ddl)
        # 旧库的批次全部视为已对齐基准，空偏移规范化为 0
        self._conn.execute(
            "UPDATE batches SET seq_offset=0 "
            "WHERE alignment='aligned' AND seq_offset IS NULL"
        )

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

    # ---- 证据版本 -----------------------------------------------------

    def bump_revision(self, conn: sqlite3.Connection, connection_id: str) -> int:
        conn.execute(
            "INSERT INTO connection_revisions(connection_id, revision) VALUES (?, 1) "
            "ON CONFLICT(connection_id) DO UPDATE SET revision = revision + 1",
            (connection_id,),
        )
        row = conn.execute(
            "SELECT revision FROM connection_revisions WHERE connection_id=?",
            (connection_id,),
        ).fetchone()
        return row["revision"]

    def get_revision(self, connection_id: str) -> int:
        row = self._conn.execute(
            "SELECT revision FROM connection_revisions WHERE connection_id=?",
            (connection_id,),
        ).fetchone()
        return row["revision"] if row else 0

    # ---- 观察窗 -------------------------------------------------------

    def upsert_window(self, connection_id: str, start_ms: int, end_ms: int) -> None:
        with self.tx() as conn:
            conn.execute(
                "INSERT INTO windows(connection_id, start_ms, end_ms) VALUES (?,?,?) "
                "ON CONFLICT(connection_id) DO UPDATE SET start_ms=excluded.start_ms, end_ms=excluded.end_ms",
                (connection_id, start_ms, end_ms),
            )
            self.bump_revision(conn, connection_id)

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

    @staticmethod
    def _packet_rows(conn: sqlite3.Connection, batch_id: str) -> List[Dict[str, Any]]:
        packets = [
            dict(r)
            for r in conn.execute(
                "SELECT t_ms, seq, payload_len, retransmission, packet_tag "
                "FROM packets WHERE batch_id=? ORDER BY rowid",
                (batch_id,),
            ).fetchall()
        ]
        for p in packets:
            p["retransmission"] = bool(p["retransmission"])
            # 不带同包标记的包保持旧接口报文形状（不输出 packet_tag 键）
            if p.get("packet_tag") is None:
                p.pop("packet_tag", None)
        return packets

    def insert_batch(
        self,
        conn: sqlite3.Connection,
        batch_id: str,
        connection_id: str,
        side: str,
        created_at_ms: int,
        packets: List[Dict[str, Any]],
        coverage: List[Dict[str, int]],
        alignment_mode: str,
        alignment: str,
        seq_offset: Optional[int],
    ) -> None:
        conn.execute(
            "INSERT INTO batches(batch_id, connection_id, side, alignment_mode, alignment, "
            "seq_offset, created_at_ms) VALUES (?,?,?,?,?,?,?)",
            (batch_id, connection_id, side, alignment_mode, alignment,
             seq_offset, created_at_ms),
        )
        conn.executemany(
            "INSERT INTO packets(batch_id, connection_id, side, t_ms, seq, payload_len, "
            "retransmission, packet_tag) VALUES (?,?,?,?,?,?,?,?)",
            [
                (batch_id, connection_id, side, p["t_ms"], p["seq"], p["payload_len"],
                 1 if p.get("retransmission") else 0, p.get("packet_tag"))
                for p in packets
            ],
        )
        conn.executemany(
            "INSERT INTO coverage_periods(batch_id, connection_id, start_ms, end_ms) "
            "VALUES (?,?,?,?)",
            [(batch_id, connection_id, c["start_ms"], c["end_ms"]) for c in coverage],
        )

    def replace_batch(
        self,
        conn: sqlite3.Connection,
        batch_id: str,
        packets: List[Dict[str, Any]],
        coverage: List[Dict[str, int]],
        corrected_at_ms: int,
    ) -> None:
        """整批原子替换。任一步失败抛异常，外层事务回滚，原批保留。"""
        old = self.get_batch_full(batch_id)
        assert old is not None
        conn.execute("DELETE FROM packets WHERE batch_id=?", (batch_id,))
        conn.execute("DELETE FROM coverage_periods WHERE batch_id=?", (batch_id,))
        side = old["meta"]["side"]
        connection_id = old["meta"]["connection_id"]
        conn.executemany(
            "INSERT INTO packets(batch_id, connection_id, side, t_ms, seq, payload_len, "
            "retransmission, packet_tag) VALUES (?,?,?,?,?,?,?,?)",
            [
                (batch_id, connection_id, side, p["t_ms"], p["seq"], p["payload_len"],
                 1 if p.get("retransmission") else 0, p.get("packet_tag"))
                for p in packets
            ],
        )
        conn.executemany(
            "INSERT INTO coverage_periods(batch_id, connection_id, start_ms, end_ms) "
            "VALUES (?,?,?,?)",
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

    def apply_alignment_statuses(
        self,
        conn: sqlite3.Connection,
        statuses: Dict[str, Dict[str, Any]],
    ) -> None:
        """把求解结果落库：每个批的 alignment / seq_offset。"""
        conn.executemany(
            "UPDATE batches SET alignment=?, seq_offset=? WHERE batch_id=?",
            [
                (st["alignment"], st["seq_offset"], bid)
                for bid, st in statuses.items()
            ],
        )

    def get_batch_full(self, batch_id: str) -> Optional[Dict[str, Any]]:
        meta = self.get_batch(batch_id)
        if meta is None:
            return None
        packets = self._packet_rows(self._conn, batch_id)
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

    # ---- 对齐求解所需的全量接收批 -------------------------------------

    def get_receiver_batches_for_alignment(
        self, connection_id: str
    ) -> List[Dict[str, Any]]:
        """返回一条连接全部接收批（含 pending）的原始包与对齐模式，供求解器使用。

        包序号保持提交时的原始值（未套偏移）；packet_tag 原样带出。
        """
        rows = self._conn.execute(
            "SELECT batch_id, alignment_mode FROM batches "
            "WHERE connection_id=? AND side='receiver' ORDER BY created_at_ms",
            (connection_id,),
        ).fetchall()
        out: List[Dict[str, Any]] = []
        for r in rows:
            bid = r["batch_id"]
            out.append({
                "batch_id": bid,
                # 求解器只看提交模式：aligned 模式是基准根，auto 模式靠标记接续
                "alignment": r["alignment_mode"],
                "packets": self._packet_rows(self._conn, bid),
            })
        return out

    # ---- 核对所需的原始数据 -------------------------------------------

    def get_packets(
        self, connection_id: str, side: str, aligned_only: bool = False
    ) -> List[Dict[str, Any]]:
        sql = (
            "SELECT p.t_ms, p.seq, p.payload_len, p.retransmission, p.packet_tag, "
            "b.seq_offset AS seq_offset FROM packets p "
            "JOIN batches b ON b.batch_id = p.batch_id "
            "WHERE p.connection_id=? AND p.side=?"
        )
        params: List[Any] = [connection_id, side]
        if aligned_only:
            sql += " AND b.alignment='aligned'"
        sql += " ORDER BY p.t_ms, p.rowid"
        rows = self._conn.execute(sql, params).fetchall()
        out: List[Dict[str, Any]] = []
        for r in rows:
            item = dict(r)
            item["retransmission"] = bool(item["retransmission"])
            # 已对齐的待对齐批：把求出的偏移套到序号上再参与核对
            off = item.pop("seq_offset")
            if off:
                item["seq"] += off
            out.append(item)
        return out

    def get_coverage(
        self, connection_id: str, aligned_only: bool = False
    ) -> List[Dict[str, int]]:
        sql = (
            "SELECT c.start_ms, c.end_ms FROM coverage_periods c "
            "JOIN batches b ON b.batch_id = c.batch_id "
            "WHERE c.connection_id=?"
        )
        params: List[Any] = [connection_id]
        if aligned_only:
            sql += " AND b.alignment='aligned'"
        sql += " ORDER BY c.start_ms"
        rows = self._conn.execute(sql, params).fetchall()
        return [dict(r) for r in rows]

    def get_pending_batches(self, connection_id: str) -> List[str]:
        rows = self._conn.execute(
            "SELECT batch_id FROM batches WHERE connection_id=? AND alignment='pending' "
            "ORDER BY created_at_ms",
            (connection_id,),
        ).fetchall()
        return [r["batch_id"] for r in rows]

    def close(self) -> None:
        self._conn.close()
