"""M1 数据契约：船舶靠泊档期规格、增量事件与隔离报告。"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class BerthSlotSpec:
    """规范化后的单条泊位靠泊窗口记录（半开区间 [start_ts_utc, end_ts_utc)）。

    `revision` 为该 slot_key 的现行修订号：仅允许不低于现行修订的更新覆盖，
    晚到的更旧修订在入库前隔离（TRAP-57），缺省为 0（兼容无修订遗留事件）。
    """

    slot_key: str
    quay_code: str
    berth_no: str
    vessel_imo: str
    voyage_code: str
    start_ts_utc: str
    end_ts_utc: str
    draft_depth_m: float
    crane_count: int
    reefer_plugs: int
    cargo_tags: tuple[str, ...] = field(default_factory=tuple)
    is_tombstone: bool = False
    revision: int = 0

    def berth_uid(self) -> str:
        return f"{self.quay_code}:{self.berth_no}"

    def to_dict(self) -> dict[str, Any]:
        return {
            "slot_key": self.slot_key,
            "quay_code": self.quay_code,
            "berth_no": self.berth_no,
            "vessel_imo": self.vessel_imo,
            "voyage_code": self.voyage_code,
            "start_ts_utc": self.start_ts_utc,
            "end_ts_utc": self.end_ts_utc,
            "draft_depth_m": self.draft_depth_m,
            "crane_count": self.crane_count,
            "reefer_plugs": self.reefer_plugs,
            "cargo_tags": list(self.cargo_tags),
            "is_tombstone": self.is_tombstone,
            "revision": self.revision,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "BerthSlotSpec":
        tags_raw = raw.get("cargo_tags") or ()
        tags = tuple(sorted({str(t).strip().lower() for t in tags_raw if str(t).strip()}))
        return cls(
            slot_key=str(raw["slot_key"]).strip(),
            quay_code=str(raw["quay_code"]).strip().upper(),
            berth_no=str(raw["berth_no"]).strip().upper(),
            vessel_imo=str(raw["vessel_imo"]).strip().upper(),
            voyage_code=str(raw["voyage_code"]).strip().upper(),
            start_ts_utc=str(raw["start_ts_utc"]).strip(),
            end_ts_utc=str(raw["end_ts_utc"]).strip(),
            draft_depth_m=round(float(raw["draft_depth_m"]), 3),
            crane_count=int(raw["crane_count"]),
            reefer_plugs=int(raw["reefer_plugs"]),
            cargo_tags=tags,
            is_tombstone=bool(raw.get("is_tombstone", False)),
            revision=int(raw.get("revision", 0) or 0),
        )


@dataclass(frozen=True)
class VesselDeltaEvent:
    """通过格式与边界校验的单条船舶档期增量变更。"""

    event_id: str
    op: str
    slot: BerthSlotSpec
    fingerprint: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "op": self.op,
            "slot": self.slot.to_dict(),
            "fingerprint": self.fingerprint,
        }


@dataclass(frozen=True)
class QuarantinedEvent:
    """被隔离的脏数据、越界数据或窗口冲突事件。"""

    event_id: str
    slot_key: str
    code: str
    reason: str
    raw_snippet: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "slot_key": self.slot_key,
            "code": self.code,
            "reason": self.reason,
            "raw_snippet": dict(self.raw_snippet),
        }


@dataclass(frozen=True)
class DeltaBatchResult:
    """单个增量批次的解析、去重、修订守卫与泊位窗冲突检测汇总。

    - `accepted_upserts` / `accepted_withdrawals`：通过校验的事件流水（按到达顺序）。
    - `merged_live_slots`：批次折叠后的存活档期（发布新世代的 live 部分）。
    - `merged_tombstones`：批次折叠后的全部墓碑记录（既有墓碑结转 + 本批新撤，
      被同批复活的除外），随世代一并落库，供下游倒排管线与对账检索（TRAP-59）。
    - `withdrawn_tombstones`：本批 WITHDRAW 新产生且批次结束时仍存疑的墓碑子集，
      发布入口据此写入统一 `tombstone_registry`。
    """

    batch_id: str
    accepted_upserts: tuple[BerthSlotSpec, ...]
    accepted_withdrawals: tuple[str, ...]
    duplicate_event_ids: tuple[str, ...]
    quarantined: tuple[QuarantinedEvent, ...]
    merged_live_slots: tuple[BerthSlotSpec, ...]
    merged_tombstones: tuple[BerthSlotSpec, ...] = ()
    withdrawn_tombstones: tuple[BerthSlotSpec, ...] = ()

    def merged_slots(self) -> tuple[BerthSlotSpec, ...]:
        """返回应整体发布到新时代的存活 + 墓碑记录全集。"""
        return self.merged_live_slots + self.merged_tombstones

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "accepted_upsert_count": len(self.accepted_upserts),
            "accepted_withdrawal_count": len(self.accepted_withdrawals),
            "duplicate_count": len(self.duplicate_event_ids),
            "quarantined_count": len(self.quarantined),
            "merged_live_count": len(self.merged_live_slots),
            "merged_tombstone_count": len(self.merged_tombstones),
            "withdrawn_tombstone_count": len(self.withdrawn_tombstones),
            "accepted_upserts": [s.to_dict() for s in self.accepted_upserts],
            "accepted_withdrawals": list(self.accepted_withdrawals),
            "duplicate_event_ids": list(self.duplicate_event_ids),
            "quarantined": [q.to_dict() for q in self.quarantined],
            "merged_live_slots": [s.to_dict() for s in self.merged_live_slots],
            "merged_tombstones": [s.to_dict() for s in self.merged_tombstones],
            "withdrawn_tombstones": [s.to_dict() for s in self.withdrawn_tombstones],
        }
