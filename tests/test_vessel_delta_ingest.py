"""M1 单元测试：船舶靠泊增量事件解析、半开时间窗边界（TRAP-23）与脏数据幂等隔离（TRAP-25）。"""

from __future__ import annotations

import math
import unittest
from pathlib import Path

from berth_slot_index.core.quay_wal_store import load_terminal_config
from berth_slot_index.vessel_delta_ingest.service import VesselDeltaIngestService


def _make_raw_event(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "event_id": "EV-1",
        "op": "UPSERT",
        "slot_key": "YS4-Q1-B01-00",
        "quay_code": "Q1",
        "berth_no": "B01",
        "vessel_imo": "IMO9811001",
        "voyage_code": "V-01",
        "start_ts": "2026-12-04T00:00:00Z",
        "end_ts": "2026-12-04T08:00:00Z",
        "draft_depth_m": 15.5,
        "crane_count": 6,
        "reefer_plugs": 320,
        "cargo_tags": ["ulcv", "reefer"],
    }
    base.update(overrides)
    return base


class TestVesselDeltaIngest(unittest.TestCase):
    def setUp(self) -> None:
        self.config = load_terminal_config()
        self.svc = VesselDeltaIngestService(self.config)

    def test_trap23_half_open_exact_adjacency_allowed(self) -> None:
        """TRAP-23: 同一泊位半开区间 [00:00, 08:00) 与 [08:00, 16:00) 精确邻接不冲突。"""
        ev1 = _make_raw_event(
            event_id="EV-ADJ-1",
            slot_key="S-ADJ-1",
            start_ts="2026-12-04T00:00:00Z",
            end_ts="2026-12-04T08:00:00Z",
        )
        ev2 = _make_raw_event(
            event_id="EV-ADJ-2",
            slot_key="S-ADJ-2",
            vessel_imo="IMO9811002",
            voyage_code="V-02",
            start_ts="2026-12-04T08:00:00Z",
            end_ts="2026-12-04T16:00:00Z",
        )
        res = self.svc.ingest_batch("B-ADJ", [ev1, ev2])
        self.assertEqual(len(res.accepted_upserts), 2)
        self.assertEqual(len(res.quarantined), 0)
        self.assertFalse(self.svc.check_overlap(res.accepted_upserts[0], res.accepted_upserts[1]))

    def test_trap23_overlap_and_timezone_normalization_detected(self) -> None:
        """TRAP-23: 带 +08:00 偏移的窗口归一化为 UTC 后检出 1 分钟重叠并拒绝，零长度窗口亦被拦截。"""
        ev1 = _make_raw_event(
            event_id="EV-TZ-1",
            slot_key="S-TZ-1",
            start_ts="2026-12-04T08:00:00+08:00",  # 00:00Z
            end_ts="2026-12-04T16:01:00+08:00",    # 08:01Z
        )
        ev2 = _make_raw_event(
            event_id="EV-TZ-2",
            slot_key="S-TZ-2",
            vessel_imo="IMO9811003",
            voyage_code="V-03",
            start_ts="2026-12-04T08:00:00Z",
            end_ts="2026-12-04T14:00:00Z",
        )
        ev_zero = _make_raw_event(
            event_id="EV-ZERO",
            slot_key="S-ZERO",
            berth_no="B02",
            start_ts="2026-12-04T10:00:00Z",
            end_ts="2026-12-04T10:00:00Z",
        )
        res = self.svc.ingest_batch("B-OVL", [ev1, ev2, ev_zero])
        self.assertEqual(len(res.accepted_upserts), 1)
        self.assertEqual(res.accepted_upserts[0].start_ts_utc, "2026-12-04T00:00:00Z")
        codes = {q.event_id: q.code for q in res.quarantined}
        self.assertEqual(codes["EV-TZ-2"], "BERTH_WINDOW_OVERLAP")
        self.assertEqual(codes["EV-ZERO"], "EMPTY_OR_REVERSED_WINDOW")

    def test_trap25_idempotent_dedup_and_dirty_bounds_quarantine(self) -> None:
        """TRAP-25: 重复事件幂等去重，NaN/负水深/非法 IMO/缺字段隔离而不污染干净批次。"""
        clean = _make_raw_event(event_id="EV-CLEAN-1", slot_key="S-CLEAN-1")
        dup = _make_raw_event(event_id="EV-CLEAN-1-RETRY", slot_key="S-CLEAN-1")
        nan_draft = _make_raw_event(
            event_id="EV-NAN",
            slot_key="S-NAN",
            berth_no="B02",
            draft_depth_m=math.nan,
        )
        neg_draft = _make_raw_event(
            event_id="EV-NEG",
            slot_key="S-NEG",
            berth_no="B03",
            draft_depth_m=-2.0,
        )
        bad_imo = _make_raw_event(
            event_id="EV-IMO",
            slot_key="S-IMO",
            berth_no="B04",
            vessel_imo="BAD123",
        )
        non_dict = "corrupted-line"

        res = self.svc.ingest_batch("B-DIRTY", [clean, dup, nan_draft, neg_draft, bad_imo, non_dict])
        self.assertEqual(len(res.accepted_upserts), 1)
        self.assertEqual(res.duplicate_event_ids, ("EV-CLEAN-1-RETRY",))
        codes = {q.event_id: q.code for q in res.quarantined}
        self.assertEqual(codes["EV-NAN"], "INVALID_NUMERIC_FIELD")
        self.assertEqual(codes["EV-NEG"], "DRAFT_OUT_OF_RANGE")
        self.assertEqual(codes["EV-IMO"], "INVALID_IMO")
        self.assertEqual(codes["UNKNOWN"], "MALFORMED_RECORD")

    def test_withdraw_op_removes_existing_slot_and_quarantines_missing(self) -> None:
        """WITHDRAW 增量事件可移除已存在档期，对不存在的 slot_key 记录隔离告警。"""
        first = self.svc.ingest_batch("B-1", [_make_raw_event(slot_key="S-LIVE-1")])
        withdraw_ok = {"event_id": "EV-W1", "op": "WITHDRAW", "slot_key": "S-LIVE-1"}
        withdraw_miss = {"event_id": "EV-W2", "op": "WITHDRAW", "slot_key": "S-NO-SUCH"}
        second = self.svc.ingest_batch(
            "B-2",
            [withdraw_ok, withdraw_miss],
            existing_live_slots=first.merged_live_slots,
        )
        self.assertEqual(second.accepted_withdrawals, ("S-LIVE-1",))
        self.assertEqual(len(second.merged_live_slots), 0)
        self.assertEqual(second.quarantined[0].code, "WITHDRAW_TARGET_MISSING")

    def test_same_slot_key_update_replaces_without_self_conflict(self) -> None:
        """同 slot_key 的修订事件覆盖旧窗而不与自身旧记录误报泊位重叠。"""
        initial = self.svc.ingest_batch("B-INIT", [_make_raw_event(slot_key="S-UPD-1", draft_depth_m=15.0)])
        updated = self.svc.ingest_batch(
            "B-UPD",
            [
                _make_raw_event(
                    event_id="EV-UPD",
                    slot_key="S-UPD-1",
                    start_ts="2026-12-04T01:00:00Z",
                    end_ts="2026-12-04T09:00:00Z",
                    draft_depth_m=16.0,
                )
            ],
            existing_live_slots=initial.merged_live_slots,
        )
        self.assertEqual(len(updated.quarantined), 0)
        self.assertEqual(len(updated.merged_live_slots), 1)
        self.assertEqual(updated.merged_live_slots[0].draft_depth_m, 16.0)

    def test_sample_degraded_file_isolation(self) -> None:
        """验证仓库自带脏数据样例能精确分离 2 条合法邻接窗、1 条重复与 4 条异常。"""
        sample_path = Path(__file__).resolve().parents[1] / "sample_data" / "berth_schedule_degraded.json"
        res = self.svc.ingest_json_file(sample_path)
        self.assertEqual(len(res.accepted_upserts), 2)
        self.assertEqual(len(res.duplicate_event_ids), 1)
        self.assertEqual(len(res.quarantined), 4)
        self.assertEqual(len(res.merged_live_slots), 2)

    def test_stale_revision_cannot_overwrite_newer_schedule(self) -> None:
        """TRAP-57: 晚到的旧修订更新不得顶掉新档期，更高修订可正常覆盖。"""
        first = self.svc.ingest_batch(
            "B-REV-1",
            [_make_raw_event(event_id="EV-R5", slot_key="S-REV-1", draft_depth_m=16.0, revision=5)],
        )
        self.assertEqual(first.merged_live_slots[0].revision, 5)

        stale = self.svc.ingest_batch(
            "B-REV-2",
            [_make_raw_event(event_id="EV-R3", slot_key="S-REV-1", draft_depth_m=12.0, revision=3)],
            existing_live_slots=first.merged_live_slots,
        )
        self.assertEqual(len(stale.accepted_upserts), 0)
        self.assertEqual(stale.quarantined[0].code, "STALE_REVISION")
        self.assertEqual(stale.quarantined[0].event_id, "EV-R3")
        self.assertEqual(len(stale.merged_live_slots), 1)
        self.assertEqual(stale.merged_live_slots[0].draft_depth_m, 16.0)
        self.assertEqual(stale.merged_live_slots[0].revision, 5)

        newer = self.svc.ingest_batch(
            "B-REV-3",
            [_make_raw_event(event_id="EV-R7", slot_key="S-REV-1", draft_depth_m=17.0, revision=7)],
            existing_live_slots=stale.merged_live_slots,
        )
        self.assertEqual(len(newer.quarantined), 0)
        self.assertEqual(newer.merged_live_slots[0].draft_depth_m, 17.0)
        self.assertEqual(newer.merged_live_slots[0].revision, 7)

    def test_stale_revision_withdraw_cannot_remove_newer_schedule(self) -> None:
        """TRAP-57: 晚到的旧修订撤船同样被拦截，新档期不丢；足额修订撤船生效。"""
        first = self.svc.ingest_batch(
            "B-REVW-1",
            [_make_raw_event(event_id="EV-RW5", slot_key="S-REVW-1", revision=5)],
        )
        stale_wd = self.svc.ingest_batch(
            "B-REVW-2",
            [{"event_id": "EV-WD-OLD", "op": "WITHDRAW", "slot_key": "S-REVW-1", "revision": 2}],
            existing_live_slots=first.merged_live_slots,
        )
        self.assertEqual(len(stale_wd.accepted_withdrawals), 0)
        self.assertEqual(stale_wd.quarantined[0].code, "STALE_REVISION")
        self.assertEqual(len(stale_wd.merged_live_slots), 1)

        ok_wd = self.svc.ingest_batch(
            "B-REVW-3",
            [{"event_id": "EV-WD-NEW", "op": "WITHDRAW", "slot_key": "S-REVW-1", "revision": 5}],
            existing_live_slots=stale_wd.merged_live_slots,
        )
        self.assertEqual(ok_wd.accepted_withdrawals, ("S-REVW-1",))
        self.assertEqual(len(ok_wd.merged_live_slots), 0)

    def test_invalid_revision_quarantined(self) -> None:
        """TRAP-57: 显式负修订或非整数修订视为脏数据隔离，缺省修订按 0 兼容。"""
        neg = _make_raw_event(event_id="EV-REV-NEG", slot_key="S-REV-NEG", revision=-1)
        bad_type = _make_raw_event(event_id="EV-REV-FLOAT", slot_key="S-REV-FLOAT", revision=2.5)
        res = self.svc.ingest_batch("B-REV-BAD", [neg, bad_type])
        codes = {q.event_id: q.code for q in res.quarantined}
        self.assertEqual(codes["EV-REV-NEG"], "INVALID_REVISION")
        self.assertEqual(codes["EV-REV-FLOAT"], "INVALID_REVISION")
        self.assertEqual(len(res.accepted_upserts), 0)

    def test_vessel_double_booking_cross_berth_blocked(self) -> None:
        """TRAP-58: 同船在重叠时段跨泊位双占入库前拦下；精确邻接与异船不误伤。"""
        ev_base = _make_raw_event(
            event_id="EV-DB-1",
            slot_key="S-DB-1",
            vessel_imo="IMO9811009",
            start_ts="2026-12-04T00:00:00Z",
            end_ts="2026-12-04T08:00:00Z",
        )
        ev_double = _make_raw_event(
            event_id="EV-DB-2",
            slot_key="S-DB-2",
            berth_no="B05",
            quay_code="Q2",
            vessel_imo="IMO9811009",
            voyage_code="V-DB-2",
            start_ts="2026-12-04T06:00:00Z",
            end_ts="2026-12-04T12:00:00Z",
        )
        ev_adjacent = _make_raw_event(
            event_id="EV-DB-3",
            slot_key="S-DB-3",
            berth_no="B05",
            quay_code="Q2",
            vessel_imo="IMO9811009",
            voyage_code="V-DB-3",
            start_ts="2026-12-04T08:00:00Z",
            end_ts="2026-12-04T12:00:00Z",
        )
        ev_other_vessel = _make_raw_event(
            event_id="EV-DB-4",
            slot_key="S-DB-4",
            berth_no="B06",
            quay_code="Q2",
            vessel_imo="IMO9811010",
            voyage_code="V-DB-4",
            start_ts="2026-12-04T06:00:00Z",
            end_ts="2026-12-04T12:00:00Z",
        )
        res = self.svc.ingest_batch("B-DB", [ev_base, ev_double, ev_adjacent, ev_other_vessel])
        self.assertEqual(len(res.accepted_upserts), 3)
        self.assertEqual(len(res.quarantined), 1)
        self.assertEqual(res.quarantined[0].event_id, "EV-DB-2")
        self.assertEqual(res.quarantined[0].code, "VESSEL_DOUBLE_BOOKED")
        accepted_keys = {s.slot_key for s in res.merged_live_slots}
        self.assertEqual(accepted_keys, {"S-DB-1", "S-DB-3", "S-DB-4"})
        self.assertTrue(
            self.svc.check_vessel_double_booking(res.merged_live_slots[0], res.merged_live_slots[1])
            is False
        )

    def test_vessel_double_booking_same_berth_still_berth_overlap(self) -> None:
        """TRAP-58: 同船同泊位重叠仍按 BERTH_WINDOW_OVERLAP 拦截，不重复计数。"""
        ev1 = _make_raw_event(event_id="EV-SB-1", slot_key="S-SB-1")
        ev2 = _make_raw_event(
            event_id="EV-SB-2",
            slot_key="S-SB-2",
            start_ts="2026-12-04T04:00:00Z",
            end_ts="2026-12-04T12:00:00Z",
        )
        res = self.svc.ingest_batch("B-SB", [ev1, ev2])
        self.assertEqual(len(res.quarantined), 1)
        self.assertEqual(res.quarantined[0].code, "BERTH_WINDOW_OVERLAP")

    def test_streaming_withdraw_leaves_unified_tombstone(self) -> None:
        """TRAP-59: 流式 WITHDRAW 折叠为墓碑记录随合并结果结转，保留原窗口与船舶信息。"""
        first = self.svc.ingest_batch(
            "B-TOMB-1",
            [_make_raw_event(event_id="EV-T1", slot_key="S-TOMB-1", revision=4)],
        )
        second = self.svc.ingest_batch(
            "B-TOMB-2",
            [{"event_id": "EV-T2", "op": "WITHDRAW", "slot_key": "S-TOMB-1", "revision": 6}],
            existing_live_slots=first.merged_live_slots,
        )
        self.assertEqual(second.accepted_withdrawals, ("S-TOMB-1",))
        self.assertEqual(len(second.merged_live_slots), 0)
        self.assertEqual(len(second.merged_tombstones), 1)
        tomb = second.merged_tombstones[0]
        self.assertTrue(tomb.is_tombstone)
        self.assertEqual(tomb.slot_key, "S-TOMB-1")
        self.assertEqual(tomb.vessel_imo, "IMO9811001")
        self.assertEqual(tomb.start_ts_utc, "2026-12-04T00:00:00Z")
        self.assertEqual(tomb.revision, 6)
        self.assertEqual(second.withdrawn_tombstones, (tomb,))
        self.assertEqual(len(second.merged_slots()), 1)

    def test_tombstone_carried_forward_and_stale_guard_after_withdraw(self) -> None:
        """TRAP-57/59: 墓碑跨批次结转后，更旧修订仍不得复活档期，更高修订可复活并清除墓碑。"""
        first = self.svc.ingest_batch(
            "B-CF-1",
            [_make_raw_event(event_id="EV-CF-1", slot_key="S-CF-1", revision=4)],
        )
        second = self.svc.ingest_batch(
            "B-CF-2",
            [{"event_id": "EV-CF-2", "op": "WITHDRAW", "slot_key": "S-CF-1", "revision": 6}],
            existing_live_slots=first.merged_live_slots,
        )
        stale_revive = self.svc.ingest_batch(
            "B-CF-3",
            [_make_raw_event(event_id="EV-CF-3", slot_key="S-CF-1", berth_no="B09", revision=5)],
            existing_live_slots=second.merged_live_slots,
            existing_tombstoned_slots=second.merged_tombstones,
        )
        self.assertEqual(len(stale_revive.accepted_upserts), 0)
        self.assertEqual(stale_revive.quarantined[0].code, "STALE_REVISION")
        self.assertEqual(len(stale_revive.merged_tombstones), 1)

        revived = self.svc.ingest_batch(
            "B-CF-4",
            [_make_raw_event(event_id="EV-CF-4", slot_key="S-CF-1", berth_no="B09", revision=7)],
            existing_live_slots=stale_revive.merged_live_slots,
            existing_tombstoned_slots=stale_revive.merged_tombstones,
        )
        self.assertEqual(len(revived.quarantined), 0)
        self.assertEqual(len(revived.merged_live_slots), 1)
        self.assertEqual(revived.merged_live_slots[0].revision, 7)
        self.assertEqual(len(revived.merged_tombstones), 0)
        self.assertEqual(len(revived.withdrawn_tombstones), 0)


if __name__ == "__main__":
    unittest.main()
