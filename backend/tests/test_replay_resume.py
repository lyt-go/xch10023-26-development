"""跨留存期重放续办：R26 (18–20) 的取证、续办与不可重派。

场景固定为：18 从未产生；19 封存暂不可读；20 在库等待派发。核准尚未返回时
先尝试领 20，再补交 19 的归档证明；随后用 R26 重新查询并领用，核对 18 的
拒绝缘由、19 的实际续办资格和 20 是否已经派过。
"""

import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from app import store as store_module
from app.dispatch_feature import (
    Checkpoint,
    EvidenceFiling,
    Lease,
    ReplayApproval,
    approve_replay,
    claim_from_record,
    claim_sequence,
    evidence_receipt,
    list_evidence,
    read_record,
    refile_evidence,
    register_stock,
    request_record,
)
from fastapi import HTTPException


class ReplayResumeTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        database = str(Path(temp) / "workbench.sqlite3")
        self.enterContext(
            patch.dict(os.environ, {
                "DISPATCH_DB": str(Path(temp) / "deliveries.db"),
                "WORKBENCH_DB": database,
            })
        )
        # app.store 是模块级单例，指向新数据库后必须重建，否则沿用上一条用例的办结记录。
        self.enterContext(
            patch.object(store_module, "store", store_module.Store())
        )
        register_stock(Checkpoint(sequence="18", state="never"))
        register_stock(
            Checkpoint(sequence="19", state="sealed", evidence_ref="ARC-19-A")
        )
        register_stock(Checkpoint(sequence="20", state="available"))

    def approve(self, **kwargs):
        return approve_replay(
            ReplayApproval(
                request_id="R26", start="18", end="20",
                reason="跨留存期重放", **kwargs
            )
        )

    def outcome(self, result, sequence):
        return next(
            item for item in result["outcomes"] if item["sequence"] == sequence
        )

    def test_never_produced_reports_source_gap_without_evidence_item(self):
        result = self.approve()
        gone = self.outcome(result, "18")
        self.assertEqual(gone["result"], "source_gap")
        self.assertEqual(gone["status"], "来源缺口")
        self.assertIn("来源缺口", gone["reason"])
        self.assertEqual(
            [item["sequence"] for item in list_evidence()], ["19", "20"]
        )
        with self.assertRaises(HTTPException) as error:
            claim_sequence("18", Lease(worker="值班人"))
        self.assertEqual(error.exception.status_code, 409)
        self.assertIn("从未产生", error.exception.detail)

    def test_sealed_and_in_stock_are_distinguishable(self):
        result = self.approve()
        sealed = self.outcome(result, "19")
        stock = self.outcome(result, "20")
        self.assertEqual(sealed["result"], "pending_evidence")
        self.assertEqual(sealed["status"], "待取证")
        self.assertNotEqual(sealed["status"], stock["status"])
        self.assertEqual(stock["result"], "claimed")
        self.assertEqual(stock["status"], "执行中")
        self.assertIn("token", stock)

    def test_pending_approval_claims_20_first_then_late_19_evidence(self):
        # 核准尚未返回：先尝试领 20。
        first = claim_sequence("20", Lease(worker="值班人"))
        self.assertEqual(first["state"], "dispatched")

        # 迟到但已确认可用的 20：核准时只能回读，不再派发。
        approved = self.approve()
        self.assertEqual(self.outcome(approved, "20")["result"], "already_dispatched")
        self.assertEqual(self.outcome(approved, "20")["status"], "已派发")
        self.assertEqual(approved["consumed"], [])

        # 补交 19 的归档证明，保留此前未能找回的原因。
        filed = refile_evidence(
            "19", EvidenceFiling(sequence="19", evidence_ref="ARC-19-B",
                                 request_id="R26")
        )
        self.assertEqual(filed["state"], "available")
        self.assertIn("ARC-19-B 已补交", filed["reason"])

        # 用 R26 重新查询并领用。
        queried = request_record("R26")
        self.assertEqual(
            [(item["sequence"], item["result"]) for item in queried["续办结果"]],
            [("18", "source_gap"), ("19", "available"), ("20", "already_dispatched")],
        )
        claim = claim_from_record("R26", Lease(worker="值班人"))
        self.assertEqual(claim["granted"], "19")
        self.assertEqual(
            [(item["sequence"], item["result"]) for item in claim["outcomes"]],
            [("18", "source_gap"), ("19", "claimed"), ("20", "already_dispatched")],
        )

    def test_dispatched_number_never_redispatched(self):
        first = claim_sequence("20", Lease(worker="值班人"))
        replayed = self.approve()
        self.assertNotIn("token", self.outcome(replayed, "20"))
        with self.assertRaises(HTTPException) as error:
            claim_sequence("20", Lease(worker="另一人"))
        self.assertEqual(error.exception.status_code, 409)
        self.assertIn("不可再派", error.exception.detail)
        # 再次核准同一申请：已派发结论保留在办结记录里，也不会重派。
        again = self.approve()
        self.assertEqual(self.outcome(again, "20")["result"], "already_dispatched")
        self.assertEqual(again["consumed"], [])
        self.assertEqual(
            [item["sequence"] for item in list_evidence() if item["done"]], []
        )
        receipt = evidence_receipt("20")
        self.assertEqual(receipt["status"], "执行中")
        self.assertEqual(receipt["claims"][0]["token"], first["token"])

    def test_record_keeps_completion_evidence_after_archive_switch(self):
        claim_sequence("20", Lease(worker="值班人"))
        first = self.approve()
        self.assertEqual(first["record"]["核准状态"], "待取证")
        self.assertEqual(first["record"]["已派发序号"], ["20"])
        first_time = first["record"]["首次核准时刻"]

        refile_evidence("19", EvidenceFiling(sequence="19", evidence_ref="ARC-19-B"))
        claim_from_record("R26", Lease(worker="值班人"))

        record = request_record("R26")
        self.assertEqual(record["首次核准时刻"], first_time)
        self.assertEqual(record["已派发序号"], ["19", "20"])
        self.assertEqual(record["待续办序号"], [])
        self.assertEqual(
            [item["sequence"] for item in record["未能找回"]], ["18"]
        )
        # 后续操作仍依据办结记录，重复领用不会再派已派出的编号。
        second = claim_from_record("R26", Lease(worker="值班人"))
        self.assertIsNone(second["granted"])
        self.assertEqual(
            [item["result"] for item in second["outcomes"]],
            ["source_gap", "already_dispatched", "already_dispatched"],
        )

    def test_sealed_number_cannot_be_claimed_before_evidence(self):
        self.approve()
        with self.assertRaises(HTTPException) as error:
            claim_sequence("19", Lease(worker="值班人"))
        self.assertEqual(error.exception.status_code, 409)
        self.assertIn("封存", error.exception.detail)
        filed = refile_evidence(
            "19", EvidenceFiling(sequence="19", evidence_ref="ARC-19-B")
        )
        self.assertEqual(filed["status"], "待领取")

    def test_repo_replay_record_is_authoritative(self):
        self.approve()
        stored = read_record("R26")
        self.assertEqual(stored["申请编号"], "R26")
        self.assertEqual(stored["起始序号"], "18")
        self.assertEqual(stored["截止序号"], "20")
        self.assertEqual([item["sequence"] for item in stored["续办结果"]],
                         ["18", "19", "20"])


if __name__ == "__main__":
    unittest.main()
