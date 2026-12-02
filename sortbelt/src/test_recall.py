"""到馆召回服务验收：推断规则、登记校验、重叠核查、召回口径、借还、
并发顺序审计、WAL 冷启动恢复、与封车清单集成、CLI 本地入口。

与 test_loading.py 一样是可直接运行的脚本：

    cd src
    python3 -I test_recall.py

全部 WAL 写在临时目录，不污染 ../data 与 ../data_loading。
"""
from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import threading

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from loading import LoadingYard
from recall import (
    AlreadyLoaned,
    BagAlreadyRegistered,
    BarcodeAlreadyUsed,
    BranchMismatch,
    LoanBlocked,
    ManifestUnknown,
    NoOpenLoan,
    RecallDesk,
    RecallError,
    VerificationContradiction,
    analyze_theory,
    audit_wal,
)
from storage import DurableLog

CHECKS: list[tuple[str, bool, str]] = []


def expect(name: str, cond: bool, detail: str = "") -> None:
    CHECKS.append((name, bool(cond), detail))
    print(f"[{'PASS' if cond else 'FAIL'}] {name}"
          + (f"  :: {detail}" if detail and not cond else ""))


def new_desk(tmp: str, node: str = "RECALL", echo: bool = False):
    wal = DurableLog(node, tmp)
    return wal, RecallDesk(wal, echo=echo)


def main() -> int:
    tmp = tempfile.mkdtemp(prefix="recall_test_")
    try:
        # ================================================ 1. 推断引擎
        sat, poss = analyze_theory(3, [1, 1, 1], [])
        expect("三袋各 1 册无核查：理论可满足", sat)
        expect("无核查时每册可能属于任意袋",
               all(p == frozenset({0, 1, 2}) for p in poss), str(poss))
        sat, poss = analyze_theory(4, [2, 2], [])
        expect("两袋各 2 册：每册两袋皆可能",
               all(p == frozenset({0, 1}) for p in poss))
        sat, poss = analyze_theory(
            4, [2, 2], [(0b0011, 0, 2)])   # {c1,c2} 恰 2 册来自袋0
        expect("组内 2 册全部来自袋0 的约束可满足", sat)
        expect("该约束迫使 c1,c2 确定袋0",
               poss[0] == frozenset({0}) and poss[1] == frozenset({0}),
               str(poss))
        expect("c3,c4 随之确定袋1（配额 2）",
               poss[2] == frozenset({1}) and poss[3] == frozenset({1}),
               str(poss))
        sat, _ = analyze_theory(
            4, [2, 2], [(0b0011, 0, 3)])   # 组内只有 2 册却要求 3
        expect("超过组大小的基数约束不可满足", not sat)
        sat, _ = analyze_theory(
            4, [1, 3], [(0b1111, 0, 2)])   # 袋0 配额仅 1 却要 2
        expect("与袋配额冲突的约束不可满足", not sat)
        # 重叠核查联合推导（演示核心结构的最小版）
        # 6 册 b5..b10，R 配额 3/C 配额 3；两组重叠 {b7,b8}
        # G2={b5,b6,b7,b8} R=2；G3={b7,b8,b9,b10} R=2
        mask_a = sum(1 << i for i in (4, 5, 6, 7))
        mask_b = sum(1 << i for i in (6, 7, 8, 9))
        sat, poss = analyze_theory(
            10, [4, 3, 3],
            [(sum(1 << i for i in (0, 1, 2, 3)), 0, 4),
             (mask_a, 1, 2), (mask_b, 1, 2)])
        expect("重叠核查 V2+V3 联合理论可满足", sat)
        expect("V2+V3 后无任何册被单独确定（成对平衡）",
               all(len(p) == 2 for p in poss[4:10])
               and all(poss[i] == frozenset({0}) for i in range(4)),
               str([sorted(p) for p in poss]))
        # 再加 V4={b5,b6,b7} R=1：联合导出 b7->C、b8->R
        mask_c = sum(1 << i for i in (4, 5, 6))
        sat, poss = analyze_theory(
            10, [4, 3, 3],
            [(sum(1 << i for i in (0, 1, 2, 3)), 0, 4),
             (mask_a, 1, 2), (mask_b, 1, 2), (mask_c, 1, 1)])
        expect("V4 联合后 b8 确定来自召回袋 BB(下标1)",
               poss[7] == frozenset({1}), str(poss[7]))
        expect("V4 联合后 b7 确定来自 BC(下标2) 被排除",
               poss[6] == frozenset({2}), str(poss[6]))
        expect("b5/b6 仍在 BB/BC 间可能",
               poss[4] == frozenset({1, 2}) and poss[5] == frozenset({1, 2}))
        expect("b9/b10 仍在 BB/BC 间可能",
               poss[8] == frozenset({1, 2}) and poss[9] == frozenset({1, 2}))

        # ================================================ 2. 登记校验
        d2tmp = tempfile.mkdtemp(prefix="recall_valid_")
        try:
            wal, d = new_desk(d2tmp)
            d.register_manifest("M", [("A", ["g1", "g2", "g4"]), ("B", ["g3"])])
            expect("清单导入成功", "M" in d.manifests)
            # 收货馆授权
            try:
                d.open_registration("R1", "B", [("M", "g1")], [1], ["c1"])
                expect("非清单收货馆登记被拒", False)
            except BranchMismatch:
                expect("非清单收货馆登记被拒（BranchMismatch）", True)
            # 未知清单 / 未知袋
            for label, fn in [
                ("未知清单", lambda: d.open_registration("RX", "A", [("MX", "g1")], [1], ["c"])),
                ("清单内未知袋", lambda: d.open_registration("RX", "A", [("M", "gx")], [1], ["c"])),
            ]:
                try:
                    fn(); expect(label + " 被拒", False)
                except ManifestUnknown:
                    expect(label + " 被拒（ManifestUnknown）", True)
            # 册数和不符 / 超 16 / 条码重复 / 袋重复 / 正整数
            bad_cases = [
                ("册数之和≠条码数", dict(reg_id="R2", branch="A",
                    bags=[("M", "g1"), ("M", "g2")], counts=[1, 1],
                    barcodes=["c1"])),
                ("一次超过 16 册", dict(reg_id="R3", branch="A",
                    bags=[("M", "g1")], counts=[17],
                    barcodes=[f"c{i}" for i in range(17)])),
                ("批内条码重复", dict(reg_id="R4", branch="A",
                    bags=[("M", "g1")], counts=[2], barcodes=["c1", "c1"])),
                ("同次登记袋重复", dict(reg_id="R5", branch="A",
                    bags=[("M", "g1"), ("M", "g1")], counts=[1, 1],
                    barcodes=["c1", "c2"])),
                ("册数为 0", dict(reg_id="R6", branch="A",
                    bags=[("M", "g1")], counts=[0], barcodes=[])),
                ("册数为小数", dict(reg_id="R7", branch="A",
                    bags=[("M", "g1")], counts=[1.5], barcodes=["c1.5"])),
                ("空条码列表但册数匹配", dict(reg_id="R8", branch="A",
                    bags=[("M", "g1")], counts=[1], barcodes=[])),
            ]
            for label, kw in bad_cases:
                try:
                    d.open_registration(**kw)
                    expect(label + " 被拒", False, "未抛异常")
                except RecallError:
                    expect(label + " 被拒", True)
            # 合法登记
            reg = d.open_registration("ROK", "A",
                                      [("M", "g1"), ("M", "g2")], [1, 1],
                                      ["c1", "c2"], op_id="OP-OPEN-OK")
            expect("合法开袋登记成功（2 袋 2 册）", reg.reg_id == "ROK")
            # 每袋只能登记一次
            try:
                d.open_registration("RAG", "A", [("M", "g1")], [1], ["c3"])
                expect("同一袋第二次登记被拒", False)
            except BagAlreadyRegistered:
                expect("同一袋第二次登记被拒（BagAlreadyRegistered）", True)
            # 条码全局唯一（用尚未登记的 A 馆袋 g4，先过袋授权）
            try:
                d.open_registration("RBC", "A", [("M", "g4")], [1], ["c1"])
                expect("跨登记重复条码被拒", False)
            except BarcodeAlreadyUsed:
                expect("跨登记重复条码被拒（BarcodeAlreadyUsed）", True)
            # 重复 reg_id / op_id 幂等
            again = d.open_registration("ROK", "A",
                                        [("M", "g1"), ("M", "g2")], [1, 1],
                                        ["c1", "c2"], op_id="OP-OPEN-OK")
            expect("同 reg_id+op 重送返回原登记（幂等）",
                   again.reg_id == "ROK" and len(d.registrations) == 1)
            n_open_events = sum(1 for e in wal.replay()
                                if e["event"] == "REGISTRATION_OPENED")
            expect("WAL 中 REGISTRATION_OPENED 仅 1 条（失败不留痕、重送不重复）",
                   n_open_events == 1, f"count={n_open_events}")
            wal.close()
        finally:
            shutil.rmtree(d2tmp, ignore_errors=True)

        # ================================================ 3. 拼图主流程（按时间顺序 staged）
        ptmp = tempfile.mkdtemp(prefix="recall_puzzle_")
        try:
            wal, d = new_desk(ptmp)
            d.register_manifest("M1", [("A", ["BA", "BB", "BC"]), ("B", ["BD"])],
                               truck_id="T1")
            d.open_registration("R1", "A",
                                [("M1", "BA"), ("M1", "BB"), ("M1", "BC")],
                                [4, 3, 3], [f"b{i:02d}" for i in range(1, 11)])
            # 召回前先有三笔借阅（无管控）
            d.loan_book("b01", "Lin", op_id="L1")
            d.loan_book("b05", "Chen", op_id="L2")
            d.loan_book("b08", "Zhou", op_id="L3")
            d.recall_bag("M1", "BB", reason="批次召回")
            vv = d.recall_view("M1", "BB")
            expect("召回 BB 已登记：初始无确定、10 册皆可能",
                   vv.registered and vv.definite == []
                   and vv.possible == [f"b{i:02d}" for i in range(1, 11)],
                   str(vv.possible))
            expect("召回后在馆 7 册扣留",
                   sorted(a.barcode for a in d.detain_list())
                   == ["b02", "b03", "b04", "b06", "b07", "b09", "b10"])
            expect("召回后外借 3 册待联系且带借阅人",
                   sorted((a.barcode, a.borrower) for a in d.contact_list())
                   == [("b01", "Lin"), ("b05", "Chen"), ("b08", "Zhou")])
            # 管控中借出被拒并留审计（此刻尚无任何核查，b03 仍可能来自 BB）
            try:
                d.loan_book("b03", "Zhao")
                expect("管控中书 b03 新借出被拒", False)
            except LoanBlocked:
                expect("管控中书 b03 新借出被拒（LoanBlocked）", True)
            expect("拒绝借出写 LOAN_DENIED 审计",
                   any(e["event"] == "LOAN_DENIED"
                       and e["barcode"] == "b03"
                       and e["reason_code"] == "RECALL_CONTROL"
                       for e in wal.replay()))
            # 同一册重复借出
            try:
                d.loan_book("b01", "Other")
                expect("已在借 b01 重复借出被拒", False)
            except AlreadyLoaned:
                expect("同一册同时只能一笔未还借阅", True)
            # V1：{b01..b04} 恰 4 册来自 BA（BA 配额 4 填满）
            ch1 = d.add_verification("V1", "R1", ("M1", "BA"),
                                     ["b01", "b02", "b03", "b04"], 4)[1]
            expect("V1 接受后自动放行 b01..b04",
                   ch1["released"] == ["b01", "b02", "b03", "b04"], str(ch1))
            expect("V1 后待联系只剩 b05/b08（b01 借阅事实保留但不再待联系）",
                   sorted(a.barcode for a in d.contact_list()) == ["b05", "b08"])
            # V2、V3：两组重叠 {b07,b08} 的 BB 基数核查
            d.add_verification("V2", "R1", ("M1", "BB"),
                               ["b05", "b06", "b07", "b08"], 2)
            d.add_verification("V3", "R1", ("M1", "BB"),
                               ["b07", "b08", "b09", "b10"], 2)
            expect("V2+V3 后 b05..b10 仍全部可能来自 BB（成对平衡，无单册确定）",
                   d.recall_view("M1", "BB").possible
                   == ["b05", "b06", "b07", "b08", "b09", "b10"])
            # 矛盾核查整笔拒绝（与 V2+V3 联合导出的结构冲突）
            ctrl_before = {a.barcode for a in d.affected_books() if a.status != "FREE"}
            try:
                d.add_verification("VX", "R1", ("M1", "BB"),
                                   ["b05", "b09", "b10"], 0)
                expect("矛盾核查 VX 被拒", False)
            except VerificationContradiction:
                expect("矛盾核查 VX 整笔拒绝（VerificationContradiction）", True)
            expect("矛盾记录不落事件、不进记录集",
                   "VX" not in d.verifications
                   and not any(e.get("record_id") == "VX"
                               for e in wal.replay()))
            ctrl_after = {a.barcode for a in d.affected_books() if a.status != "FREE"}
            expect("矛盾被拒后原有管控继续有效（受影响集合仍为 b05..b10）",
                   ctrl_before == ctrl_after ==
                   {"b05", "b06", "b07", "b08", "b09", "b10"})
            # V4：与重叠资料联合，导出 b8 确定 BB、b7 确定 BC
            d.add_verification("V4", "R1", ("M1", "BB"),
                               ["b05", "b06", "b07"], 1)
            # 最终视图
            vv = d.recall_view("M1", "BB")
            expect("重叠核查联合后 b08 确定来自 BB",
                   vv.definite == ["b08"], str(vv.definite))
            expect("b05/b06/b09/b10 仍可能来自 BB",
                   vv.possible == ["b05", "b06", "b09", "b10"], str(vv.possible))
            expect("b07 被证据排除出 BB（自动解除）",
                   d.control_state("b07")["controlled"] is False
                   and d.control_state("b07")["possible_bag_indices"] == [2])
            expect("b01..b04 确定 BA 且解除 BB 管控（原借阅保留 b01）",
                   all(d.control_state(b)["controlled"] is False
                       for b in ("b01", "b02", "b03", "b04"))
                   and d.open_loans["b01"].reader_id == "Lin")
            # 归还语义
            r1 = d.return_book("b01")
            expect("已排除召回的 b01 归还照常且 still_controlled=False",
                   r1["still_controlled"] is False and "b01" not in d.open_loans)
            r5 = d.return_book("b05")
            expect("仍受影响的 b05 归还成功且标记 still_controlled=True",
                   r5["still_controlled"] is True)
            expect("b05 归还后由待联系转为扣留",
                   any(a.barcode == "b05" and a.status == "DETAIN"
                       for a in d.affected_books())
                   and not any(a.barcode == "b05" for a in d.contact_list()))
            d.return_book("b08")
            expect("确定召回书 b08 归还后列为扣留且 forced_recall",
                   any(a.barcode == "b08" and a.status == "DETAIN"
                       and a.forced_recall for a in d.affected_books()))
            expect("全部待联系已清零", d.contact_list() == [])
            # 再借受控书被拒；放行书可借
            for bc in ("b05", "b08"):
                try:
                    d.loan_book(bc, "X")
                    expect(f"归还后受控书 {bc} 仍不能新借出", False)
                except LoanBlocked:
                    expect(f"归还后受控书 {bc} 仍不能新借出", True)
            rw = d.loan_book("b07", "Wu", op_id="L-B07")
            expect("证据放行的 b07 可借给新读者", not rw["replayed"])
            r1b = d.loan_book("b01", "Sun", op_id="L-B01-FINAL")
            expect("已归还且放行的 b01 可再次借出", r1b["reader_id"] == "Sun")
            # 无未还借阅归还报错
            try:
                d.return_book("b02")
                expect("无未还借阅的归还被拒", False)
            except NoOpenLoan:
                expect("无未还借阅的归还被拒（NoOpenLoan）", True)
            # 早于登记的召回（第二份清单）
            d.register_manifest("M2", [("A", ["BX"])])
            d.recall_bag("M2", "BX", reason="提前召回")
            early = d.recall_view("M2", "BX")
            expect("召回早于开袋登记：视图 UNREGISTERED",
                   early.status == "UNREGISTERED" and early.registered is False)
            d.open_registration("R2", "A", [("M2", "BX")], [2],
                                 ["x01", "x02"])
            late = d.recall_view("M2", "BX")
            expect("登记后同一召回转为 REGISTERED，两册确定来自 BX",
                   late.status == "REGISTERED" and late.definite == ["x01", "x02"]
                   and late.possible == [])
            # 顺序审计（主 WAL 含成功/拒绝/归还全部决策）
            rep = audit_wal(wal)
            expect("主流程 WAL 处理顺序审计全部一致", rep["ok"], str(rep["errors"]))
            wal.close()

            # ================================================ 4. 重启恢复
            wal2 = DurableLog("RECALL", ptmp)
            d2 = RecallDesk(wal2, echo=False)
            expect("重启恢复 2 份清单", set(d2.manifests) == {"M1", "M2"})
            expect("重启恢复 2 次登记与 4 条核查（VX 不存在）",
                   set(d2.registrations) == {"R1", "R2"}
                   and set(d2.verifications) == {"V1", "V2", "V3", "V4"})
            expect("重启恢复 2 条召回",
                   set(d2.recalls) == {("M1", "BB"), ("M2", "BX")})
            expect("重启恢复未还借阅（b07->Wu, b01->Sun）",
                   dict((b, l.reader_id) for b, l in d2.open_loans.items())
                   == {"b07": "Wu", "b01": "Sun"},
                   str(d2.open_loans))
            vv2 = d2.recall_view("M1", "BB")
            expect("重启后推断结论一致（b08 确定，b05/06/09/10 可能）",
                   vv2.definite == ["b08"]
                   and vv2.possible == ["b05", "b06", "b09", "b10"])
            replay = d2.loan_book("b01", "Sun", op_id="L-B01-FINAL")
            expect("跨重启重送借出 op_id 幂等（不产生第二笔借阅）",
                   replay["replayed"]
                   and list(d2.open_loans.values()) and d2.open_loans["b01"].reader_id == "Sun")
            expect("跨重启后 WAL 中 LOAN_ISSUED 对 b01 仅 2 条（Lin 归还后 Sun）",
                   sum(1 for e in wal2.replay()
                       if e["event"] == "LOAN_ISSUED" and e["barcode"] == "b01") == 2)
            rep2 = audit_wal(wal2)
            expect("重启后审计仍全部一致", rep2["ok"], str(rep2["errors"]))
            wal2.close()
        finally:
            shutil.rmtree(ptmp, ignore_errors=True)

        # ================================================ 5. 并发顺序
        ctmp = tempfile.mkdtemp(prefix="recall_conc_")
        try:
            wal, d = new_desk(ctmp, node="RACE")
            d.register_manifest("MR", [("A", ["RA", "RB"])])
            d.open_registration("RR", "A",
                                 [("MR", "RA"), ("MR", "RB")], [2, 2],
                                 ["r1", "r2", "r3", "r4"])
            barrier = threading.Barrier(6)
            outcomes: list[tuple] = []
            olock = threading.Lock()

            def record(t: str, key: str, ok: bool, extra: str = "") -> None:
                with olock:
                    outcomes.append((t, key, ok, extra))

            def loan_thread(bc: str, reader: str) -> None:
                barrier.wait()
                try:
                    r = d.loan_book(bc, reader)
                    record("loan", bc, True, f"seq={r['wal_seq']}")
                except RecallError as e:
                    record("loan", bc, False, type(e).__name__)

            def recall_thread() -> None:
                barrier.wait()
                d.recall_bag("MR", "RB", reason="并发召回")
                record("recall", "RB", True)

            def verify_thread() -> None:
                barrier.wait()
                try:
                    d.add_verification("VR", "RR", ("MR", "RA"),
                                        ["r1", "r2"], 2)
                    record("verify", "VR", True)
                except VerificationContradiction as e:
                    record("verify", "VR", False, str(e)[:60])

            threads = [threading.Thread(target=loan_thread,
                                         args=(f"r{i}", f"RD{i}"))
                       for i in range(1, 5)]
            threads += [threading.Thread(target=recall_thread),
                        threading.Thread(target=verify_thread)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=30)
            expect("6 个并发线程全部结束（无卡死）",
                   all(not t.is_alive() for t in threads))
            expect("并发操作都产生了结果记录", len(outcomes) == 6,
                   str(outcomes))
            rep = audit_wal(wal)
            expect("并发交错下每条借出/拒绝都对应 WAL 唯一处理顺序且一致",
                   rep["ok"], str(rep["errors"]))
            issued = [e for e in wal.replay() if e["event"] == "LOAN_ISSUED"]
            expect("并发下每册至多一笔未还/已发借阅（无重复借出）",
                   len({e["barcode"] for e in issued}) == len(issued))
            # 任何在召回生效前已发出的借阅事实都保留：审计通过即说明前缀合法
            expect("并发后服务台状态可继续查询（看板可渲染）",
                   "召回管控看板" in d.board_text())
            wal.close()
        finally:
            shutil.rmtree(ctmp, ignore_errors=True)

        # ================================================ 6. 与封车流程集成
        itmp = tempfile.mkdtemp(prefix="recall_integ_")
        try:
            lwal = DurableLog("LOADING", itmp)
            yard = LoadingYard(lwal)  # 默认 landed=恒真：无需分拣带即可封车
            yard.register_truck("T9", ["A", "B"], [("L1", 4)], 100)
            yard.register_order("O9", 1, "A", ["pa", "pb"],
                                {"pa": 1, "pb": 1})
            yard.register_order("O9B", 2, "B", ["pc"], {"pc": 1})
            yard.plan()
            for tid, lanes in yard.current_plan.sequences.items():
                for lid, seq in lanes.items():
                    for i, b in enumerate(seq):
                        yard.load_bag(f"OP-L-{tid}-{lid}-{i}", tid, lid, b)
            manifest = yard.seal_truck("SEAL-9", "T9")
            rwal = DurableLog("RECALL", itmp)
            rd = RecallDesk(rwal, echo=False)
            n = rd.import_loading_yard(yard)
            expect("import_loading_yard 导入 1 份真实封车清单", n == 1)
            expect("导入清单号与 SealManifest 一致",
                   manifest.manifest_id in rd.manifests)
            expect("清单收货馆映射正确（pa/pb→A，pc→B）",
                   rd.manifests[manifest.manifest_id].branch_of("pa") == "A"
                   and rd.manifests[manifest.manifest_id].branch_of("pc") == "B")
            rd.open_registration("RI", "A",
                                 [(manifest.manifest_id, "pa"),
                                  (manifest.manifest_id, "pb")],
                                 [1, 1], ["ca", "cb"])
            rd.add_verification("VI", "RI",
                                (manifest.manifest_id, "pa"), ["ca"], 1)
            rd.recall_bag(manifest.manifest_id, "pa")
            view = rd.recall_view(manifest.manifest_id, "pa")
            expect("集成场景：核查后 ca 确定来自被召回袋 pa",
                   view.definite == ["ca"] and view.possible == [],
                   str((view.definite, view.possible)))
            try:
                rd.loan_book("ca", "R1")
                expect("确定召回书 ca 借出被拒", False)
            except LoanBlocked:
                expect("确定召回书 ca 借出被拒", True)
            ok = rd.loan_book("cb", "R2")
            expect("非召回袋 pb 的 cb 可正常借出", ok["barcode"] == "cb")
            rep = audit_wal(rwal)
            expect("集成 WAL 审计一致", rep["ok"], str(rep["errors"]))
            lwal.close(); rwal.close()
        finally:
            shutil.rmtree(itmp, ignore_errors=True)

        # ================================================ 7. CLI 本地入口
        cliroot = tempfile.mkdtemp(prefix="recall_cli_")
        try:
            cli = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                               "recall_cli.py")

            def run_cli(*args: str) -> subprocess.CompletedProcess:
                return subprocess.run(
                    [sys.executable, "-I", cli, "--root", cliroot, *args],
                    capture_output=True, text=True, timeout=60)

            p = run_cli("manifest", "add", "--id", "MCLI",
                        "--deliver", "A:g1,g2")
            expect("CLI manifest add 退出 0", p.returncode == 0, p.stderr[-300:])
            p = run_cli("open", "--reg", "RC", "--branch", "A",
                        "--bag", "MCLI:g1:1", "--bag", "MCLI:g2:1",
                        "--barcodes", "c1,c2")
            expect("CLI open 退出 0", p.returncode == 0, p.stderr[-300:])
            p = run_cli("recall", "--manifest", "MCLI", "--bag", "g1")
            expect("CLI recall 退出 0 且打印视图",
                   p.returncode == 0 and "召回清单" in p.stdout, p.stderr[-300:])
            p = run_cli("verify", "--reg", "RC", "--id", "VC",
                        "--bag", "MCLI:g1", "--group", "c1", "--count", "1")
            expect("CLI verify 退出 0", p.returncode == 0, p.stderr[-300:])
            p = run_cli("board")
            expect("CLI board 显示 c1 确定来自召回袋 g1",
                   p.returncode == 0 and "确定来自该袋（1 册" in p.stdout
                   and "c1" in p.stdout, p.stdout[-400:])
            p = run_cli("loan", "--barcode", "c1", "--reader", "R9")
            expect("CLI 借出受控书返回退出码 2（业务拒绝）",
                   p.returncode == 2 and "LoanBlocked" in p.stderr, p.stderr[-200:])
            p = run_cli("loan", "--barcode", "c2", "--reader", "R2")
            expect("CLI 借出放行书 c2 退出 0",
                   p.returncode == 0 and '"replayed": false' in p.stdout,
                   p.stderr[-300:])
            p = run_cli("return", "--barcode", "c2")
            expect("CLI return 退出 0", p.returncode == 0, p.stderr[-300:])
            p = run_cli("audit")
            expect("CLI audit 报告 ok",
                   p.returncode == 0 and '"ok": true' in p.stdout, p.stdout[-300:])
            p = run_cli("open", "--reg", "BAD", "--branch", "B",
                        "--bag", "MCLI:g1:1", "--barcodes", "zz")
            expect("CLI 越馆登记返回退出码 2", p.returncode == 2, p.stderr[-200:])
        except Exception as exc:  # noqa: BLE001
            expect("CLI 子进程测试无异常", False, repr(exc))
        finally:
            shutil.rmtree(cliroot, ignore_errors=True)

    finally:
        shutil.rmtree(tmp, ignore_errors=True)

    # ================================================================ 汇总
    print("\n" + "=" * 78)
    width = max(len(n) for n, _ok, _d in CHECKS)
    passed = sum(1 for _n, ok, _d in CHECKS if ok)
    for name, ok, detail in CHECKS:
        print(f"[{'PASS' if ok else 'FAIL'}] {name.ljust(width)}"
              + (f"  {detail}" if detail and not ok else ""))
    print(f"\n{passed}/{len(CHECKS)} 项验收通过")
    print("=" * 78)
    return 0 if passed == len(CHECKS) else 1


if __name__ == "__main__":
    sys.exit(main())
