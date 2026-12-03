"""Pydantic 请求/响应模型。"""

from __future__ import annotations

from typing import List, Literal, Optional

from pydantic import BaseModel, Field, model_validator

Side = Literal["sender", "receiver"]
AlignmentMode = Literal["aligned", "auto"]


class WindowIn(BaseModel):
    start_ms: int = Field(..., description="观察窗起点（对齐后的毫秒时间戳，含）")
    end_ms: int = Field(..., description="观察窗截止（毫秒时间戳，不含）；截止前看到接收即算已到")

    @model_validator(mode="after")
    def _check(self):
        if self.end_ms <= self.start_ms:
            raise ValueError("end_ms 必须大于 start_ms")
        return self


class PacketIn(BaseModel):
    t_ms: int = Field(..., description="对齐后的抓包时间（毫秒）")
    seq: int = Field(..., ge=0, description="本批内已展开的 TCP 序号（载荷起始序号）")
    payload_len: int = Field(..., ge=0, description="载荷长度（字节）；纯 ACK 记 0，不参与覆盖")
    retransmission: bool = Field(False, description="是否为重传包；重传按实际覆盖核对")
    packet_tag: Optional[str] = Field(
        None,
        min_length=1,
        description="同包标记：同一标记表示不同探针批次见到的同一个报文，"
        "仅 receiver 批次可携带；用于待对齐批沿标记接续对齐",
    )


class TimePeriod(BaseModel):
    start_ms: int
    end_ms: int

    @model_validator(mode="after")
    def _check(self):
        if self.end_ms <= self.start_ms:
            raise ValueError("无漏采时段 end_ms 必须大于 start_ms")
        return self


class BatchIn(BaseModel):
    batch_id: str = Field(..., min_length=1)
    connection_id: str = Field(..., min_length=1)
    side: Side
    alignment: AlignmentMode = Field(
        "aligned",
        description="aligned=已对齐批（基准，序号直接采用，兼容旧接口）；"
        "auto=待对齐批，须靠同包标记对齐，仅 receiver 可用",
    )
    packets: List[PacketIn] = Field(default_factory=list)
    coverage_periods: List[TimePeriod] = Field(
        default_factory=list,
        description="接收侧无漏采时段；仅 receiver 批次允许提供",
    )

    @model_validator(mode="after")
    def _check(self):
        if self.side == "sender" and self.coverage_periods:
            raise ValueError("coverage_periods 仅接收侧 (receiver) 批次可提供")
        tagged = [p for p in self.packets if p.packet_tag]
        if self.side == "sender" and tagged:
            raise ValueError("packet_tag 同包标记仅接收侧 (receiver) 批次可携带")
        if self.alignment == "auto":
            if self.side != "receiver":
                raise ValueError("alignment=auto 仅接收侧 (receiver) 批次可用")
            if not tagged:
                raise ValueError(
                    "待对齐批 (alignment=auto) 至少需要一个带 packet_tag 的共见报文"
                )
        # 同批内同包标记不得重复
        tags = [p.packet_tag for p in tagged]
        if len(tags) != len(set(tags)):
            dup = sorted({t for t in tags if tags.count(t) > 1})
            raise ValueError(f"同包标记在同一批次内重复: {dup}")
        return self


class BatchCorrectionIn(BaseModel):
    """更正批次：整批替换包记录和覆盖时段，批次身份与方向不变。

    待对齐批更正后仍按原 alignment 模式重新参与对齐求解。
    """

    packets: List[PacketIn] = Field(default_factory=list)
    coverage_periods: List[TimePeriod] = Field(default_factory=list)

    @model_validator(mode="after")
    def _check(self):
        tags = [p.packet_tag for p in self.packets if p.packet_tag]
        if len(tags) != len(set(tags)):
            dup = sorted({t for t in tags if tags.count(t) > 1})
            raise ValueError(f"同包标记在同一批次内重复: {dup}")
        return self


class BatchOut(BaseModel):
    batch_id: str
    connection_id: str
    side: Side
    alignment_mode: AlignmentMode
    alignment: Literal["aligned", "pending"]
    seq_offset: Optional[int]
    created_at_ms: int
    replaced_at_ms: Optional[int]
    packets: List[PacketIn]
    coverage_periods: List[TimePeriod]
    corrections: list = Field(default_factory=list)
