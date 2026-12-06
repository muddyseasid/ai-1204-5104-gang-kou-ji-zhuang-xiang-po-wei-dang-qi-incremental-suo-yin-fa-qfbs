"""端到端集成测试：CLI、ThreadingHTTPServer（端口 0）、跨模块 WAL 状态传播与反天真反例验证。"""

from __future__ import annotations

import io
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from contextlib import redirect_stdout
from pathlib import Path

from berth_slot_index.berth_search_exec.contracts import BerthSearchQuery
from berth_slot_index.berth_search_exec.service import BerthSearchExecService
from berth_slot_index.cli import main as cli_main
from berth_slot_index.core.quay_wal_store import QuayWalStore, load_terminal_config
from berth_slot_index.draft_inverted_seg.service import DraftInvertedSegService
from berth_slot_index.port_replay_verifier.service import PortReplayVerifierService
from berth_slot_index.quay_epoch_catalog.service import QuayEpochCatalogService
from berth_slot_index.server import create_http_server
from berth_slot_index.storm_withdraw_mgr.contracts import (
    StormRollbackRequest,
    VesselWithdrawalRequest,
)
from berth_slot_index.storm_withdraw_mgr.service import StormWithdrawMgrService
from berth_slot_index.tombstone_compactor.service import TombstoneCompactorService
from berth_slot_index.vessel_delta_ingest.service import VesselDeltaIngestService


def _http_json(
    base_url: str,
    path: str,
    method: str = "GET",
    payload: dict[str, object] | None = None,
) -> tuple[int, dict[str, object]]:
    data = None
    headers: dict[str, str] = {}
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(f"{base_url}{path}", data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


class TestEndToEndWorkflow(unittest.TestCase):
    def setUp(self) -> None:
        self.repo_root = Path(__file__).resolve().parents[1]
        self.cfg_path = self.repo_root / "configs" / "terminal_index_cfg.json"
        self.normal_sample = self.repo_root / "sample_data" / "berth_schedule_normal.json"
        self.storm_sample = self.repo_root / "sample_data" / "berth_schedule_delta_storm.json"
        self.degraded_sample = self.repo_root / "sample_data" / "berth_schedule_degraded.json"

    def test_cli_demo_returns_valid_json_and_passes_audit(self) -> None:
        """CLI demo 完整串通发布 -> 增发 -> 封港回滚 -> 定向撤船 -> 合并 -> 审计。"""
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli_main(["demo"])
        self.assertEqual(code, 0)
        payload = json.loads(buf.getvalue())
        self.assertEqual(payload["wal_journal_mode"], "wal")
        self.assertTrue(payload["replay_audit"]["passed"])
        self.assertEqual(payload["replay_audit"]["conservation"]["ghost_berth_count"], 0)
        self.assertTrue(payload["evidence_files_written"]["voucher_exists"])
        self.assertTrue(payload["evidence_files_written"]["audit_exists"])

    def test_cli_degraded_isolates_dirty_records_and_protects_empty_query(self) -> None:
        """CLI degraded 隔离脏事件与重叠窗，并验证超深空命中保护不崩溃。"""
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli_main(["degraded"])
        self.assertEqual(code, 0)
        payload = json.loads(buf.getvalue())
        self.assertEqual(payload["publish"]["ingest"]["accepted_upsert_count"], 2)
        self.assertEqual(payload["publish"]["ingest"]["duplicate_count"], 1)
        self.assertEqual(payload["publish"]["ingest"]["quarantined_count"], 4)
        batch_resps = payload["batch_search"]["responses"]
        self.assertEqual(batch_resps[0]["hit_count"], 2)
        self.assertEqual(batch_resps[1]["hit_count"], 0)
        self.assertIsNotNone(batch_resps[1]["empty_reason"])
        self.assertTrue(payload["replay_audit"]["passed"])

    def test_http_server_full_lifecycle_on_ephemeral_port(self) -> None:
        """纯标准库 ThreadingHTTPServer 绑定端口 0 验证 /healthz、/routes 及全套发布/检索/回滚/合并/审计 API。"""
        with tempfile.TemporaryDirectory() as tmp_dir:
            db_path = Path(tmp_dir) / "http_wal.db"
            httpd = create_http_server(
                host="127.0.0.1",
                port=0,
                db_path=db_path,
                config_path=self.cfg_path,
            )
            port = httpd.server_address[1]
            base_url = f"http://127.0.0.1:{port}"
            thread = threading.Thread(target=httpd.serve_forever, daemon=True)
            thread.start()
            try:
                st, health = _http_json(base_url, "/healthz")
                self.assertEqual(st, 200)
                self.assertEqual(health["journal_mode"], "wal")

                st, routes = _http_json(base_url, "/routes")
                self.assertEqual(st, 200)
                self.assertGreaterEqual(len(routes["routes"]), 10)  # type: ignore[arg-type]

                normal_body = json.loads(self.normal_sample.read_text(encoding="utf-8"))
                normal_body["version_tag"] = "http-ep1"
                st, pub1 = _http_json(base_url, "/api/publish", method="POST", payload=normal_body)
                self.assertEqual(st, 200)
                self.assertEqual(pub1["epoch"]["slot_count"], 6)  # type: ignore[index]

                storm_body = json.loads(self.storm_sample.read_text(encoding="utf-8"))
                storm_body["version_tag"] = "http-ep2"
                st, pub2 = _http_json(base_url, "/api/publish", method="POST", payload=storm_body)
                self.assertEqual(st, 200)
                self.assertEqual(pub2["epoch"]["slot_count"], 8)  # type: ignore[index]

                # 模拟并发过期 CAS 锁返回 409 Conflict
                stale_body = dict(storm_body)
                stale_body["version_tag"] = "http-stale"
                stale_body["expected_lock_version"] = 1
                st_conflict, _ = _http_json(base_url, "/api/publish", method="POST", payload=stale_body)
                self.assertEqual(st_conflict, 409)

                # 批量检索
                st, search_res = _http_json(
                    base_url,
                    "/api/search",
                    method="POST",
                    payload={
                        "queries": [
                            {"query_id": "HTTP-Q1", "required_draft_m": 15.0, "min_cranes": 6, "cargo_keywords": ["ulcv", "reefer"]},
                            {"query_id": "HTTP-Q2", "required_draft_m": 21.8, "min_cranes": 8},
                        ]
                    },
                )
                self.assertEqual(st, 200)
                self.assertEqual(search_res["query_count"], 2)

                # 封港回滚回 ep1
                st, rb = _http_json(
                    base_url,
                    "/api/rollback",
                    method="POST",
                    payload={"storm_notice_id": "HTTP-STORM-01", "target_epoch_id": 1},
                )
                self.assertEqual(st, 200)
                self.assertEqual(rb["new_active_epoch_id"], 1)

                # 定向撤船 + 合并 + 重放审计
                st, wd = _http_json(
                    base_url,
                    "/api/withdraw",
                    method="POST",
                    payload={"storm_notice_id": "HTTP-GUST-Q2", "quay_codes": ["Q2"]},
                )
                self.assertEqual(st, 200)
                self.assertEqual(wd["tombstones_recorded"], 2)

                st, cmp_res = _http_json(base_url, "/api/compact", method="POST", payload={"retain_recent_epochs": 2})
                self.assertEqual(st, 200)
                self.assertEqual(cmp_res["ghost_berths_remaining"], 0)

                ev_path = Path(tmp_dir) / "http_audit.json"
                st, ver_res = _http_json(
                    base_url,
                    "/api/verify",
                    method="POST",
                    payload={"evidence_output_path": str(ev_path)},
                )
                self.assertEqual(st, 200)
                self.assertTrue(ver_res["passed"])
                self.assertTrue(ev_path.is_file())

                st, vouchers = _http_json(base_url, "/api/vouchers")
                self.assertEqual(st, 200)
                self.assertEqual(vouchers["voucher_count"], 2)
            finally:
                httpd.shutdown()
                httpd.server_close()
                thread.join(timeout=3)

    def test_cross_module_wal_propagation_and_anti_naive_ghost_check(self) -> None:
        """跨全部 7 模块的 SQLite WAL 世代传播与反天真校验：回滚后增发泊位零幽灵残留且可泊窗口守恒。"""
        with tempfile.TemporaryDirectory() as tmp_dir:
            store = QuayWalStore(Path(tmp_dir) / "prop_wal.db")
            cfg = load_terminal_config(self.cfg_path)
            ingest = VesselDeltaIngestService(cfg)
            seg_svc = DraftInvertedSegService(cfg)
            catalog = QuayEpochCatalogService(store)
            search = BerthSearchExecService(catalog, cfg)
            withdraw = StormWithdrawMgrService(store, catalog, cfg)
            compactor = TombstoneCompactorService(store, catalog, cfg)
            verifier = PortReplayVerifierService(store, catalog, cfg)

            b1 = ingest.ingest_json_file(self.normal_sample)
            m1, _ = catalog.publish_epoch("p1", b1.merged_live_slots, seg_svc.build_segment(b1.merged_live_slots).snapshot)

            b2 = ingest.ingest_json_file(self.storm_sample, existing_live_slots=b1.merged_live_slots)
            catalog.publish_epoch("p2", b2.merged_live_slots, seg_svc.build_segment(b2.merged_live_slots).snapshot)

            # 反天真检查：封港回滚后，p2 增发的两艘船 IMO9888907 / IMO9888908 绝不能出现在检索视图中
            withdraw.rollback_for_storm(StormRollbackRequest(storm_notice_id="STORM-PROP", target_epoch_id=m1.epoch_id))
            broad = search.search_single(
                BerthSearchQuery(query_id="BROAD", required_draft_m=6.0, min_cranes=1, require_ukc_margin=False, top_k=20)
            )
            returned_imos = {h.vessel_imo for h in broad.hits}
            self.assertNotIn("IMO9888907", returned_imos)
            self.assertNotIn("IMO9888908", returned_imos)
            self.assertEqual(len(broad.hits), 6)

            # 定向撤船 + 合并 + 重放守恒
            withdraw.withdraw_vessels(VesselWithdrawalRequest(storm_notice_id="WD-1", vessel_imos=("IMO9760105",)))
            cmp_rep = compactor.compact_active_epoch()
            self.assertEqual(cmp_rep.surviving_live_slots, 5)
            audit = verifier.verify_active_epoch()
            self.assertTrue(audit.passed)
            self.assertEqual(audit.conservation.search_reachable_live, 5)

    def test_anti_naive_batch_invariance_under_adversarial_queries(self) -> None:
        """反天真反例（TRAP-43）：若采用跨查询 min-max 批内归一化则会破坏拼批不变性，本系统严格逐条不变。"""
        with tempfile.TemporaryDirectory() as tmp_dir:
            store = QuayWalStore(Path(tmp_dir) / "inv_wal.db")
            cfg = load_terminal_config(self.cfg_path)
            ingest = VesselDeltaIngestService(cfg)
            seg_svc = DraftInvertedSegService(cfg)
            catalog = QuayEpochCatalogService(store)
            search = BerthSearchExecService(catalog, cfg)

            b1 = ingest.ingest_json_file(self.normal_sample)
            catalog.publish_epoch("inv-1", b1.merged_live_slots, seg_svc.build_segment(b1.merged_live_slots).snapshot)

            q_main = BerthSearchQuery(
                query_id="MAIN",
                required_draft_m=14.5,
                min_cranes=5,
                cargo_keywords=("ulcv", "reefer"),
                top_k=5,
            )
            q_extreme = BerthSearchQuery(
                query_id="ADVERSARIAL-SCALE",
                required_draft_m=10.0,
                min_cranes=2,
                score_scale=1e5,
                top_k=5,
            )
            solo = search.search_single(q_main)
            batched = search.search_batch([q_extreme, q_main])
            self.assertEqual(solo.to_dict(), batched.responses[1].to_dict())

    def test_cli_publish_search_rollback_verify_subcommands(self) -> None:
        """验证 CLI publish / search / rollback / verify 子命令共享同一 SQLite WAL 状态文件。"""
        with tempfile.TemporaryDirectory() as tmp_dir:
            db = str(Path(tmp_dir) / "cli_shared.db")
            voucher_out = str(Path(tmp_dir) / "cli_voucher.json")
            audit_out = str(Path(tmp_dir) / "cli_audit.json")

            for argv in (
                ["--db", db, "publish", "--input", str(self.normal_sample), "--version-tag", "cli-e1"],
                ["--db", db, "publish", "--input", str(self.storm_sample), "--version-tag", "cli-e2"],
                ["--db", db, "search", "--draft", "14.0", "--cranes", "5", "--keywords", "reefer ulcv"],
                ["--db", db, "rollback", "--storm-notice", "CLI-STORM", "--target-epoch", "1", "--voucher-out", voucher_out],
                ["--db", db, "verify", "--evidence-out", audit_out],
            ):
                buf = io.StringIO()
                with redirect_stdout(buf):
                    rc = cli_main(argv)
                self.assertEqual(rc, 0)
                parsed = json.loads(buf.getvalue())
                self.assertIsInstance(parsed, dict)

            self.assertTrue(Path(voucher_out).is_file())
            self.assertTrue(Path(audit_out).is_file())

    def test_publish_entry_guards_stale_revision_double_booking_and_unified_tombstones(self) -> None:
        """现发布入口验收：晚到旧修订被拦、同船跨泊位双占被拦、流式/应急撤船统一墓碑可核验。"""
        with tempfile.TemporaryDirectory() as tmp_dir:
            db_path = Path(tmp_dir) / "entry_wal.db"
            httpd = create_http_server(host="127.0.0.1", port=0, db_path=db_path, config_path=self.cfg_path)
            port = httpd.server_address[1]
            base_url = f"http://127.0.0.1:{port}"
            thread = threading.Thread(target=httpd.serve_forever, daemon=True)
            thread.start()
            try:
                # 第一批：S-A rev5（Q1:B01）与 S-B rev1（Q2:B05），异船
                batch1 = {
                    "batch_id": "ENTRY-1",
                    "events": [
                        {
                            "event_id": "EV-A5", "op": "UPSERT", "slot_key": "S-A",
                            "quay_code": "Q1", "berth_no": "B01", "vessel_imo": "IMO9811001",
                            "voyage_code": "V-A", "start_ts": "2026-12-04T00:00:00Z",
                            "end_ts": "2026-12-04T08:00:00Z", "draft_depth_m": 16.0,
                            "crane_count": 6, "reefer_plugs": 300, "cargo_tags": ["reefer"],
                            "revision": 5,
                        },
                        {
                            "event_id": "EV-B1", "op": "UPSERT", "slot_key": "S-B",
                            "quay_code": "Q2", "berth_no": "B05", "vessel_imo": "IMO9811002",
                            "voyage_code": "V-B", "start_ts": "2026-12-04T00:00:00Z",
                            "end_ts": "2026-12-04T08:00:00Z", "draft_depth_m": 14.0,
                            "crane_count": 5, "reefer_plugs": 200, "cargo_tags": ["feeder"],
                            "revision": 1,
                        },
                    ],
                }
                st, pub1 = _http_json(base_url, "/api/publish", method="POST", payload=batch1)
                self.assertEqual(st, 200)
                self.assertEqual(pub1["epoch"]["slot_count"], 2)  # type: ignore[index]

                # 第二批：晚到旧修订（rev3 顶 rev5）+ 同船跨泊位双占 + 1 条干净新增
                batch2 = {
                    "batch_id": "ENTRY-2",
                    "events": [
                        {
                            "event_id": "EV-A3-STALE", "op": "UPSERT", "slot_key": "S-A",
                            "quay_code": "Q1", "berth_no": "B01", "vessel_imo": "IMO9811001",
                            "voyage_code": "V-A", "start_ts": "2026-12-04T01:00:00Z",
                            "end_ts": "2026-12-04T09:00:00Z", "draft_depth_m": 12.0,
                            "crane_count": 4, "reefer_plugs": 100, "cargo_tags": ["reefer"],
                            "revision": 3,
                        },
                        {
                            "event_id": "EV-A-DBL", "op": "UPSERT", "slot_key": "S-A-DBL",
                            "quay_code": "Q3", "berth_no": "B09", "vessel_imo": "IMO9811001",
                            "voyage_code": "V-A2", "start_ts": "2026-12-04T04:00:00Z",
                            "end_ts": "2026-12-04T10:00:00Z", "draft_depth_m": 15.0,
                            "crane_count": 5, "reefer_plugs": 100, "cargo_tags": ["ulcv"],
                            "revision": 6,
                        },
                        {
                            "event_id": "EV-C1", "op": "UPSERT", "slot_key": "S-C",
                            "quay_code": "Q3", "berth_no": "B10", "vessel_imo": "IMO9811003",
                            "voyage_code": "V-C", "start_ts": "2026-12-04T00:00:00Z",
                            "end_ts": "2026-12-04T06:00:00Z", "draft_depth_m": 13.0,
                            "crane_count": 4, "reefer_plugs": 100, "cargo_tags": ["ulcv"],
                            "revision": 1,
                        },
                    ],
                }
                st, pub2 = _http_json(base_url, "/api/publish", method="POST", payload=batch2)
                self.assertEqual(st, 200)
                quarantine = {q["event_id"]: q["code"] for q in pub2["ingest"]["quarantined"]}  # type: ignore[index]
                self.assertEqual(quarantine["EV-A3-STALE"], "STALE_REVISION")
                self.assertEqual(quarantine["EV-A-DBL"], "VESSEL_DOUBLE_BOOKED")
                self.assertEqual(pub2["ingest"]["accepted_upsert_count"], 1)  # type: ignore[index]
                # 新档期未被旧修订顶掉：S-A 仍为 rev5 与原始吃水 16.0
                live_slots = {s["slot_key"]: s for s in pub2["ingest"]["merged_live_slots"]}  # type: ignore[index]
                self.assertEqual(live_slots["S-A"]["revision"], 5)
                self.assertEqual(live_slots["S-A"]["draft_depth_m"], 16.0)

                # 第三批：流式撤船 WITHDRAW S-A（足额修订），留下统一墓碑
                batch3 = {
                    "batch_id": "ENTRY-3",
                    "events": [
                        {"event_id": "EV-WD-A", "op": "WITHDRAW", "slot_key": "S-A", "revision": 5},
                    ],
                }
                st, pub3 = _http_json(base_url, "/api/publish", method="POST", payload=batch3)
                self.assertEqual(st, 200)
                self.assertEqual(pub3["ingest"]["accepted_withdrawal_count"], 1)  # type: ignore[index]
                self.assertEqual(pub3["ingest"]["withdrawn_tombstone_count"], 1)  # type: ignore[index]
                self.assertEqual(pub3["ingest"]["streaming_tombstones_recorded"], 1)  # type: ignore[index]
                self.assertEqual(pub3["epoch"]["tombstone_count"], 1)  # type: ignore[index]

                # 统一墓碑登记：流式撤船与应急撤船同表可查
                st, tombs = _http_json(base_url, "/api/tombstones")
                self.assertEqual(st, 200)
                stream_rows = [t for t in tombs["tombstones"] if str(t["reason"]).startswith("stream_withdraw:")]  # type: ignore[index]
                self.assertEqual(len(stream_rows), 1)
                self.assertEqual(stream_rows[0]["slot_key"], "S-A")
                self.assertEqual(stream_rows[0]["vessel_imo"], "IMO9811001")

                # 撤船后检索不可见（零僵尸泊位）
                st, search_res = _http_json(
                    base_url,
                    "/api/search",
                    method="POST",
                    payload={"query_id": "POST-WD", "required_draft_m": 6.0, "min_cranes": 1, "top_k": 20},
                )
                self.assertEqual(st, 200)
                hit_keys = {h["slot_key"] for h in search_res["hits"]}  # type: ignore[index]
                self.assertNotIn("S-A", hit_keys)

                # 应急撤船（定向 Q2）与流式撤船共用同一墓碑登记表
                st, wd = _http_json(
                    base_url,
                    "/api/withdraw",
                    method="POST",
                    payload={"storm_notice_id": "ENTRY-GUST-Q2", "quay_codes": ["Q2"]},
                )
                self.assertEqual(st, 200)
                self.assertEqual(wd["tombstones_recorded"], 1)

                st, tombs2 = _http_json(base_url, "/api/tombstones")
                reasons = sorted(str(t["reason"]) for t in tombs2["tombstones"])  # type: ignore[index]
                self.assertEqual(len(reasons), 2)
                self.assertTrue(any(r.startswith("stream_withdraw:") for r in reasons))
                self.assertTrue(any(r.startswith("targeted_withdraw:") for r in reasons))

                # 重放对账：守恒通过、双占违例为 0、墓碑计数一致
                st, ver = _http_json(base_url, "/api/verify", method="POST", payload={})
                self.assertEqual(st, 200)
                self.assertTrue(ver["passed"])
                self.assertEqual(ver["conservation"]["tombstoned_slots"], 2)  # type: ignore[index]
                self.assertEqual(ver["conservation"]["vessel_double_booking_count"], 0)  # type: ignore[index]

                # 墓碑合并后零僵尸且审计依旧通过
                st, cmp_res = _http_json(base_url, "/api/compact", method="POST", payload={})
                self.assertEqual(st, 200)
                self.assertEqual(cmp_res["purged_tombstone_slots"], 2)
                self.assertEqual(cmp_res["ghost_berths_remaining"], 0)
                st, ver2 = _http_json(base_url, "/api/verify", method="POST", payload={})
                self.assertTrue(ver2["passed"])
            finally:
                httpd.shutdown()
                httpd.server_close()
                thread.join(timeout=3)

    def test_cli_publish_entry_blocks_stale_revision_and_records_streaming_tombstone(self) -> None:
        """CLI 现入口：旧修订发布被隔离且新吃水不丢，流式撤船墓碑入统一登记表。"""
        with tempfile.TemporaryDirectory() as tmp_dir:
            db = str(Path(tmp_dir) / "cli_entry.db")
            batch1_path = Path(tmp_dir) / "batch1.json"
            batch2_path = Path(tmp_dir) / "batch2.json"
            batch3_path = Path(tmp_dir) / "batch3.json"
            batch1_path.write_text(
                json.dumps({
                    "batch_id": "CLI-ENTRY-1",
                    "events": [{
                        "event_id": "EV-CA5", "op": "UPSERT", "slot_key": "S-CA",
                        "quay_code": "Q1", "berth_no": "B01", "vessel_imo": "IMO9811001",
                        "voyage_code": "V-CA", "start_ts": "2026-12-04T00:00:00Z",
                        "end_ts": "2026-12-04T08:00:00Z", "draft_depth_m": 16.0,
                        "crane_count": 6, "reefer_plugs": 300, "cargo_tags": ["reefer"],
                        "revision": 5,
                    }],
                }),
                encoding="utf-8",
            )
            batch2_path.write_text(
                json.dumps({
                    "batch_id": "CLI-ENTRY-2",
                    "events": [{
                        "event_id": "EV-CA3", "op": "UPSERT", "slot_key": "S-CA",
                        "quay_code": "Q1", "berth_no": "B01", "vessel_imo": "IMO9811001",
                        "voyage_code": "V-CA", "start_ts": "2026-12-04T02:00:00Z",
                        "end_ts": "2026-12-04T10:00:00Z", "draft_depth_m": 11.0,
                        "crane_count": 4, "reefer_plugs": 100, "cargo_tags": ["reefer"],
                        "revision": 3,
                    }],
                }),
                encoding="utf-8",
            )
            batch3_path.write_text(
                json.dumps({
                    "batch_id": "CLI-ENTRY-3",
                    "events": [
                        {"event_id": "EV-CA-WD", "op": "WITHDRAW", "slot_key": "S-CA", "revision": 5},
                    ],
                }),
                encoding="utf-8",
            )

            outputs: list[dict[str, object]] = []
            for argv in (
                ["--db", db, "publish", "--input", str(batch1_path)],
                ["--db", db, "publish", "--input", str(batch2_path)],
                ["--db", db, "publish", "--input", str(batch3_path)],
                ["--db", db, "verify"],
            ):
                buf = io.StringIO()
                with redirect_stdout(buf):
                    rc = cli_main(argv)
                self.assertEqual(rc, 0)
                outputs.append(json.loads(buf.getvalue()))

            stale_codes = [q["code"] for q in outputs[1]["ingest"]["quarantined"]]  # type: ignore[index]
            self.assertEqual(stale_codes, ["STALE_REVISION"])
            self.assertEqual(outputs[1]["epoch"]["slot_count"], 1)  # type: ignore[index]
            self.assertEqual(outputs[2]["ingest"]["streaming_tombstones_recorded"], 1)  # type: ignore[index]
            self.assertEqual(outputs[2]["epoch"]["tombstone_count"], 1)  # type: ignore[index]
            self.assertTrue(outputs[3]["passed"])

            # 落库修订号未被晚到旧修订顶掉：活跃世代中 S-CA 墓碑保留 rev5 修订轨迹
            store = QuayWalStore(db)
            snap = QuayEpochCatalogService(store).load_active_snapshot()
            self.assertEqual(len(snap.live_slots()), 0)
            self.assertEqual(len(snap.tombstoned_slots()), 1)
            self.assertEqual(snap.tombstoned_slots()[0].revision, 5)
            self.assertEqual(snap.tombstoned_slots()[0].draft_depth_m, 16.0)


if __name__ == "__main__":
    unittest.main()
