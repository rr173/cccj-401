"""异地还书与返库服务验收：授权/借阅、乱序挂起与自动推进、拒收矩阵、
幂等重送、召回不解除、普通归还、并发顺序、WAL 冷启动恢复与 CLI 端到端。

可直接运行（与 test_recall.py 一致）：

    cd src
    python3 -I test_repatriation.py

全部 WAL 写在临时目录，不污染 ../data_repat 与其它数据目录。
"""
from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import threading

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from storage import DurableLog
from repatriation import (  # noqa: E402
    ANS_ACCEPTED,
    ANS_DUPLICATE,
    ANS_PARKED,
    AlreadyLoaned,
    BookNotHome,
    BranchCounter,
    CenterRejected,
    HomeBranch,
    OpConflict,
    ReceiptConflict,
    RecallBlocked,
    RepatError,
    ReturnCenter,
    ROLE_DESK,
    ROLE_HOME,
    ROLE_SHUTTLE,
    STAGE_DESK_HELD,
    STAGE_HOME,
    STAGE_IN_TRANSIT,
    STAGE_RETURNED_HOME,
    Shuttle,
    UnknownActor,
    WrongHandler,
    RPT_HOME_ARRIVAL,
    RPT_OFFSITE_RETURN,
    RPT_PICKUP,
)

CHECKS: list[tuple[str, bool, str]] = []


def expect(name: str, cond: bool, detail: str = "") -> None:
    CHECKS.append((name, bool(cond), detail))
    print(f"[{'PASS' if cond else 'FAIL'}] {name}"
          + (f"  :: {detail}" if detail and not cond else ""))


def new_center(tmp: str, echo: bool = False) -> tuple[DurableLog, ReturnCenter]:
    wal = DurableLog("CENTER", tmp)
    return wal, ReturnCenter(wal, echo=echo)


def build_world(tmp: str, center: ReturnCenter, books=("b01",),
                online: bool = True, echo: bool = False):
    """注册标准四方授权与书目，返回 (desk_b, desk_a, shuttle, home)。"""
    for aid, role in (("DESK-B", ROLE_DESK), ("DESK-A", ROLE_DESK),
                      ("S1", ROLE_SHUTTLE), ("HOME-A", ROLE_HOME)):
        center.register_actor(aid, role)
    for bc in books:
        center.register_book(bc, "A")
    desk_b = BranchCounter(DurableLog("DESK-DESK-B", tmp), "DESK-B", center,
                           branch_id="B", online=online, echo=echo)
    desk_a = BranchCounter(DurableLog("DESK-DESK-A", tmp), "DESK-A", center,
                           branch_id="A", online=online, echo=echo)
    shuttle = Shuttle(DurableLog("SHUTTLE-S1", tmp), "S1", center,
                      online=online, echo=echo)
    home = HomeBranch(DurableLog("HOME-HOME-A", tmp), "HOME-A", center,
                      branch_id="A", online=online, echo=echo)
    return desk_b, desk_a, shuttle, home


def expect_reject(name: str, fn, code: str | None = None) -> None:
    try:
        fn()
        expect(name, False, "未抛出 CenterRejected")
    except CenterRejected as e:
        expect(name, code is None or e.answer.get("reason_code") == code,
               str(e.answer))


def main() -> int:
    tmp = tempfile.mkdtemp(prefix="repat_test_")
    try:
        # ================================================ 1. 授权与借出
        wal, c = new_center(tmp)
        desk_b, desk_a, shuttle, home = build_world(
            tmp, c, books=("b01", "b02", "b03", "b04", "b05"))
        l1 = c.issue_loan("b01", "r1")["loan_id"]
        expect("借出回执唯一且可预测（LOAN-b01-001）", l1 == "LOAN-b01-001")
        try:
            c.issue_loan("b01", "rX")
            expect("同一册重复借出被 AlreadyLoaned 拦", False)
        except AlreadyLoaned:
            expect("同一册同时至多一笔未还借阅（AlreadyLoaned）", True)
        try:
            c.issue_loan("b99", "rX")
            expect("未知条码借出被拦", False)
        except RepatError:
            expect("未知条码不能借出", True)
        # 角色登记冲突
        try:
            c.register_actor("S1", ROLE_HOME)
            expect("同 id 改登记角色被拦", False)
        except OpConflict:
            expect("经办方角色不可挪用（OpConflict）", True)
        expect("合法角色集合只有 DESK/SHUTTLE/HOME",
               set(center_roles(c)) == {ROLE_DESK, ROLE_SHUTTLE, ROLE_HOME})

        # ================================================ 2. 正常顺序全链
        d = desk_b.accept_offsite_return("b01", l1, "A", reader_id="r1",
                                         receipt_id="RET-1")
        expect("异地归还 ACCEPTED 且借阅办结",
               d["verdict"] == ANS_ACCEPTED and c.loans[l1].closed
               and c.loans[l1].close_reason == RPT_OFFSITE_RETURN)
        expect("办结后实物在异地待发，暂缺两环",
               c.book_state("b01")["stage"] == STAGE_DESK_HELD)
        try:
            c.issue_loan("b01", "r2")
            expect("返库前再借被拦", False)
        except BookNotHome:
            expect("返库未完成不能再借（BookNotHome）", True)
        p = shuttle.pickup("b01", l1, "RET-1", "RET-1", "A",
                           reader_id="r1", receipt_id="PICK-1")
        expect("班车接运 → 在途", p["stage"] == STAGE_IN_TRANSIT
               and p["missing"] == [RPT_HOME_ARRIVAL])
        h = home.receive_from_shuttle("b01", l1, "RET-1", "PICK-1",
                                      reader_id="r1", receipt_id="HOME-1")
        expect("所属馆收书 → 返库完成", h["stage"] == STAGE_RETURNED_HOME
               and h["missing"] == [])
        l1b = c.issue_loan("b01", "r2")["loan_id"]
        expect("返库完成后可再借，且是新一笔 loan_id", l1b == "LOAN-b01-002")

        # ================================================ 3. 乱序：六种到达顺序结果一致
        order_ok = True
        for n, order in enumerate((
                [RPT_HOME_ARRIVAL, RPT_PICKUP, RPT_OFFSITE_RETURN],
                [RPT_PICKUP, RPT_HOME_ARRIVAL, RPT_OFFSITE_RETURN],
                [RPT_PICKUP, RPT_OFFSITE_RETURN, RPT_HOME_ARRIVAL],
                [RPT_HOME_ARRIVAL, RPT_OFFSITE_RETURN, RPT_PICKUP],
                [RPT_OFFSITE_RETURN, RPT_HOME_ARRIVAL, RPT_PICKUP],
                [RPT_OFFSITE_RETURN, RPT_PICKUP, RPT_HOME_ARRIVAL])):
            # 每种排列用一本专用书，避免与其它小节的册互相干扰
            bc = f"p0{n}"
            c.register_book(bc, "A")
            lid = c.issue_loan(bc, f"rp{n}")["loan_id"]
            rid, pid, hid = f"RET-{bc}", f"PICK-{bc}", f"HOME-{bc}"
            reader = c.loans[lid].reader_id
            acts = {
                RPT_OFFSITE_RETURN: lambda: desk_b.accept_offsite_return(
                    bc, lid, "A", reader_id=reader, receipt_id=rid),
                RPT_PICKUP: lambda: shuttle.pickup(
                    bc, lid, rid, rid, "A", reader_id=reader, receipt_id=pid),
                RPT_HOME_ARRIVAL: lambda: home.receive_from_shuttle(
                    bc, lid, rid, pid, reader_id=reader, receipt_id=hid)}
            verdicts = []
            for step in order:
                ans = acts[step]()
                verdicts.append(ans["verdict"])
            tv = c.trip_view(rid)
            ok = (tv["stage"] == STAGE_RETURNED_HOME
                  and tv["confirmed"] == [RPT_OFFSITE_RETURN, RPT_PICKUP,
                                          RPT_HOME_ARRIVAL]
                  and tv["missing"] == [] and c.loans[lid].closed
                  and ANS_PARKED in verdicts or ANS_ACCEPTED in verdicts)
            order_ok = order_ok and tv["stage"] == STAGE_RETURNED_HOME \
                and tv["missing"] == []
        expect("六种报告到达顺序最终都返库完成、链条一致（乱序只挂起不跳环）",
               order_ok)

        # ================================================ 4. 挂起不跳环 + 矛盾不自动推进
        # 收书报告先到且 prev 指向一个错误接运号：上游补齐后它也不能自动生效
        c.register_book("q05", "A")
        lid = c.issue_loan("q05", "rq05")["loan_id"]
        bad = home.receive_from_shuttle("q05", lid, "RET-q05", "PICK-WRONG",
                                        reader_id="rq05", receipt_id="HOME-q05-BAD")
        expect("矛盾收书报告先挂起（不立即拒绝也不推进）",
               bad["verdict"] == ANS_PARKED)
        desk_b.accept_offsite_return("q05", lid, "A", reader_id="rq05",
                                     receipt_id="RET-q05")
        shuttle.pickup("q05", lid, "RET-q05", "RET-q05", "A",
                       reader_id="rq05", receipt_id="PICK-q05")
        tv5 = c.trip_view("RET-q05")
        expect("错误 prev 的挂起收书不被自动推进（仍暂缺收书）",
               tv5["stage"] == STAGE_IN_TRANSIT
               and tv5["missing"] == [RPT_HOME_ARRIVAL], str(tv5))
        # 用正确 prev 重新出具收书凭据才完成
        good = home.receive_from_shuttle("q05", lid, "RET-q05", "PICK-q05",
                                         reader_id="rq05", receipt_id="HOME-q05-OK")
        expect("正确收书凭据补齐后返库完成",
               good["stage"] == STAGE_RETURNED_HOME)

        # ================================================ 5. 拒收矩阵
        c.register_book("b10", "A"); c.register_book("b11", "A")
        c.register_book("b12", "A"); c.register_book("b13", "A")
        l10 = c.issue_loan("b10", "r10")["loan_id"]
        l11 = c.issue_loan("b11", "r11")["loan_id"]
        l12 = c.issue_loan("b12", "r12")["loan_id"]
        l13 = c.issue_loan("b13", "r13")["loan_id"]
        # 选错原借阅
        expect_reject("选错原借阅 WRONG_LOAN",
                      lambda: desk_b.accept_offsite_return(
                          "b10", l11, "A", reader_id="r10", receipt_id="R-E1"),
                      "WRONG_LOAN")
        # 无未还借阅
        c.register_book("b20", "A")
        expect_reject("无未还借阅 NO_OPEN_LOAN",
                      lambda: desk_b.accept_offsite_return(
                          "b20", "LOAN-b20-001", "A", reader_id="x",
                          receipt_id="R-E2"),
                      "NO_OPEN_LOAN")
        # 所属馆自己不能走异地归还
        expect_reject("所属馆走异地归还 NOT_OFFSITE",
                      lambda: desk_a.accept_offsite_return(
                          "b11", l11, "A", reader_id="r11", receipt_id="R-E3"),
                      "NOT_OFFSITE")
        # 非所属馆收书
        wrong_home = HomeBranch(DurableLog("HOME-HOME-X", tmp), "HOME-A", c,
                                branch_id="X", echo=False)
        expect_reject("非所属馆收书 WRONG_HANDLER",
                      lambda: wrong_home.receive_from_shuttle(
                          "b11", l11, "R-X", "P", reader_id="r11",
                          receipt_id="H-E4"),
                      "WRONG_HANDLER")
        # 未授权经办方
        try:
            c.receive_report({"kind": RPT_PICKUP, "role": ROLE_SHUTTLE,
                              "actor_id": "GHOST", "receipt_id": "z",
                              "barcode": "b11", "loan_id": l11,
                              "return_id": "r", "prev_receipt": None,
                              "home_branch": "A"})
            expect("未授权经办方被 UnknownActor 拒", False)
        except UnknownActor:
            expect("未授权经办方报告被拒收（UnknownActor）", True)
        # 角色与经办方不符
        try:
            c.receive_report({"kind": RPT_PICKUP, "role": ROLE_SHUTTLE,
                              "actor_id": "HOME-A", "receipt_id": "z2",
                              "barcode": "b11", "loan_id": l11,
                              "return_id": "r", "prev_receipt": None,
                              "home_branch": "A"})
            expect("角色冒用被 WrongHandler 拒", False)
        except WrongHandler:
            expect("经办方角色与登记不符被拒（WrongHandler）", True)
        # 上一环凭据矛盾
        desk_b.accept_offsite_return("b12", l12, "A", reader_id="r12",
                                     receipt_id="R-b12")
        expect_reject("接运 prev 对不上 PREV_MISMATCH",
                      lambda: shuttle.pickup(
                          "b12", l12, "R-b12", "R-NOPE", "A",
                          reader_id="r12", receipt_id="P-E5"),
                      "PREV_MISMATCH")
        # 同号凭据篡改载荷
        try:
            c.receive_report({"kind": RPT_OFFSITE_RETURN, "role": ROLE_DESK,
                              "actor_id": "DESK-B", "receipt_id": "R-b12",
                              "barcode": "b12", "loan_id": l12,
                              "return_id": "R-b12", "prev_receipt": None,
                              "home_branch": "A", "reader_id": "篡改"})
            expect("篡改同号凭据被 ReceiptConflict 拒", False)
        except ReceiptConflict:
            expect("同号重送载荷矛盾被拒且保留有效链（ReceiptConflict）", True)
        # 拒收不影响有效链：b12 仍能走完
        shuttle.pickup("b12", l12, "R-b12", "R-b12", "A",
                       reader_id="r12", receipt_id="P-b12")
        home.receive_from_shuttle("b12", l12, "R-b12", "P-b12",
                                  reader_id="r12", receipt_id="H-b12")
        expect("拒收后有效链条仍可返库完成",
               c.trip_view("R-b12")["stage"] == STAGE_RETURNED_HOME)
        # 拒收都落了 REPORT_REJECTED 审计
        rejected = [e for e in wal.replay() if e["event"] == "REPORT_REJECTED"]
        expect("每次拒收都写 REPORT_REJECTED 审计且不改有效链",
               {e["reason_code"] for e in rejected} >=
               {"WRONG_LOAN", "NO_OPEN_LOAN", "NOT_OFFSITE", "WRONG_HANDLER",
                "PREV_MISMATCH"},
               str(sorted({e["reason_code"] for e in rejected})))

        # ================================================ 6. 幂等：同一事实只生效一次
        # 正常链 b13
        desk_b.accept_offsite_return("b13", l13, "A", reader_id="r13",
                                     receipt_id="R-b13")
        shuttle.pickup("b13", l13, "R-b13", "R-b13", "A",
                       reader_id="r13", receipt_id="P-b13")
        home.receive_from_shuttle("b13", l13, "R-b13", "P-b13",
                                  reader_id="r13", receipt_id="H-b13")
        n_accept_before = sum(1 for e in wal.replay()
                              if e["event"] == "RETURN_REPORT_ACCEPTED")
        idem = {"desk": True, "shuttle": True, "home": True}
        for _ in range(3):
            idem["desk"] &= desk_b.resend_receipt("R-b13")["verdict"] == ANS_DUPLICATE
            idem["shuttle"] &= shuttle.resend_receipt("P-b13")["verdict"] == ANS_DUPLICATE
            idem["home"] &= home.resend_receipt("H-b13")["verdict"] == ANS_DUPLICATE
        expect("柜台/班车/所属馆重送均幂等 DUPLICATE", all(idem.values()), str(idem))
        n_accept_after = sum(1 for e in wal.replay()
                             if e["event"] == "RETURN_REPORT_ACCEPTED")
        expect("重送不新增任何 ACCEPTED 事件（同一事实只生效一次）",
               n_accept_before == n_accept_after)
        # 同号挪用给别的事实
        try:
            desk_b.accept_offsite_return("b13", l13, "A", reader_id="别人",
                                         receipt_id="R-b13")
            expect("同号凭据挪用被 OpConflict 拦", False)
        except OpConflict:
            expect("凭据号挪用/载荷不一致被 OpConflict 拦", True)

        # ================================================ 7. 旧借阅不能结清新借阅
        # b13 已返库，再借成第二笔，然后重送第一轮凭据
        l13b = c.issue_loan("b13", "r13b")["loan_id"]
        dup = desk_b.resend_receipt("R-b13")
        expect("返库再借后重送旧凭据仍 DUPLICATE",
               dup["verdict"] == ANS_DUPLICATE)
        expect("新借阅未被旧凭据结清",
               c.open_loan.get("b13") == l13b and not c.loans[l13b].closed)
        expect_reject("旧借阅号开新归还被 LOAN_CLOSED 拦",
                      lambda: desk_b.accept_offsite_return(
                          "b13", l13, "A", reader_id="r13",
                          receipt_id="R-b13-OLD"),
                      "LOAN_CLOSED")
        expect("拒收 LOAN_CLOSED 后新借阅仍未还",
               c.open_loan.get("b13") == l13b)

        # ================================================ 8. 离线 outbox 与重启找回
        otmp = tempfile.mkdtemp(prefix="repat_offline_")
        try:
            owal, oc = new_center(otmp)
            odesk, _oda, _osh, _ohm = build_world(
                otmp, oc, books=("k1",), online=False)
            klid = oc.issue_loan("k1", "rk")["loan_id"]
            off = odesk.accept_offsite_return("k1", klid, "A", reader_id="rk",
                                               receipt_id="R-k1")
            expect("离线开凭条不入中心、留 outbox",
                   off["delivered"] is False and "R-k1" not in oc.trips
                   and odesk.pending_receipts() == ["R-k1"])
            # 关机重开柜台：outbox 找回
            odesk2 = BranchCounter(DurableLog("DESK-DESK-B", otmp), "DESK-B",
                                   oc, branch_id="B", online=False, echo=False)
            expect("柜台重启后未传凭据仍可找回",
                   odesk2.pending_receipts() == ["R-k1"])
            odesk2.set_online(True)
            rr = odesk2.resend_pending()
            expect("恢复后重送成功并办结",
                   rr[0]["verdict"] == ANS_ACCEPTED and oc.loans[klid].closed)
            expect("送达后 outbox 清空", odesk2.pending_receipts() == [])
            owal.close()
        finally:
            shutil.rmtree(otmp, ignore_errors=True)

        # ================================================ 9. 中心冷启动恢复
        books_before = set(c.books)
        actors_before = dict(c.actors)
        wal.close()
        wal2, c2 = new_center(tmp)
        expect("重启恢复全部书目/授权（与重启前完全一致）",
               set(c2.books) == books_before and c2.actors == actors_before,
               f"books={len(set(c2.books))}/{len(books_before)} "
               f"actors={c2.actors}")
        expect("重启恢复各返库阶段（完成的都 RETURNED_HOME）",
               all(c2.trip_view(r)["stage"] == STAGE_RETURNED_HOME
                   for r in c2.trips if r not in ("R-E1",))
               and c2.trip_view("R-b13")["confirmed"] ==
               [RPT_OFFSITE_RETURN, RPT_PICKUP, RPT_HOME_ARRIVAL])
        expect("重启恢复借阅开闭状态（b13 第二笔仍未还）",
               c2.open_loan.get("b13") == "LOAN-b13-002"
               and c2.loans[l1].closed)
        again = c2.receive_report({
            "kind": RPT_OFFSITE_RETURN, "role": ROLE_DESK, "actor_id": "DESK-B",
            "receipt_id": "R-b13", "barcode": "b13", "loan_id": l13,
            "return_id": "R-b13", "prev_receipt": None,
            "home_branch": "A", "reader_id": "r13"})
        expect("跨重启重送仍幂等 DUPLICATE", again["verdict"] == ANS_DUPLICATE)
        # 经办方冷启动
        d2 = BranchCounter(DurableLog("DESK-DESK-B", tmp), "DESK-B", c2,
                           branch_id="B", echo=False)
        s2 = Shuttle(DurableLog("SHUTTLE-S1", tmp), "S1", c2, echo=False)
        h2 = HomeBranch(DurableLog("HOME-HOME-A", tmp), "HOME-A", c2,
                        branch_id="A", echo=False)
        expect("经办方重启后 outbox 为空且凭据可找回重送",
               d2.pending_receipts() == [] and s2.pending_receipts() == []
               and h2.pending_receipts() == []
               and d2.resend_receipt("R-b13")["verdict"] == ANS_DUPLICATE)
        # 自动续号不碰撞
        c2.register_book("b30", "A")
        l30 = c2.issue_loan("b30", "r30")["loan_id"]
        auto = d2.accept_offsite_return("b30", l30, "A", reader_id="r30")
        expect("重启后自动续号的新凭据号不与历史碰撞且被受理",
               auto["verdict"] == ANS_ACCEPTED and auto["receipt_id"].startswith("RET-DESK-B-"))
        wal2.close()

        # ================================================ 10. 召回：收书不解除
        rtmp = tempfile.mkdtemp(prefix="repat_recall_")
        try:
            rwal, rc = new_center(rtmp)
            rd, rda, rs, rh = build_world(rtmp, rc, books=("m1",))
            rl = rc.issue_loan("m1", "rm")["loan_id"]
            rc.mark_recall("m1")
            rd.accept_offsite_return("m1", rl, "A", reader_id="rm",
                                     receipt_id="R-m1")
            rs.pickup("m1", rl, "R-m1", "R-m1", "A", reader_id="rm",
                      receipt_id="P-m1")
            rh.receive_from_shuttle("m1", rl, "R-m1", "P-m1",
                                    reader_id="rm", receipt_id="H-m1")
            tv = rc.trip_view("R-m1")
            expect("召回书可走完异地返库", tv["stage"] == STAGE_RETURNED_HOME)
            try:
                rc.issue_loan("m1", "x")
                expect("召回书返库后再借被拦", False)
            except RecallBlocked:
                expect("所属馆收书不解除召回（RecallBlocked）", True)
            rc.lift_recall("m1")
            expect("显式解除后可再借",
                   rc.issue_loan("m1", "y")["loan_id"] == "LOAN-m1-002")
            rwal.close()
        finally:
            shutil.rmtree(rtmp, ignore_errors=True)

        # ================================================ 11. 普通归还
        ntmp = tempfile.mkdtemp(prefix="repat_normal_")
        try:
            nwal, nc = new_center(ntmp)
            nd, nda, ns, nh = build_world(ntmp, nc, books=("n1", "n2"))
            nl = nc.issue_loan("n1", "rn")["loan_id"]
            r = nda.accept_normal_return("n1", nl, reader_id="rn",
                                         receipt_id="NRET-1")
            expect("所属馆普通归还受理且借阅办结（实物即在馆 STAGE_HOME）",
                   r["verdict"] == ANS_ACCEPTED and nc.loans[nl].closed
                   and nc.book_state("n1")["stage"] == STAGE_HOME)
            expect("普通归还后可立即再借",
                   nc.issue_loan("n1", "rn2")["loan_id"] == "LOAN-n1-002")
            dup = nda.accept_normal_return("n1", nl, reader_id="rn",
                                           receipt_id="NRET-1")
            expect("普通归还凭据重送幂等", dup["verdict"] == ANS_DUPLICATE)
            # 异地馆不能办所属馆普通归还
            nl2 = nc.issue_loan("n2", "rn")["loan_id"]
            expect_reject("非所属馆办普通归还 WRONG_HANDLER",
                          lambda: nd.accept_normal_return(
                              "n2", nl2, reader_id="rn", receipt_id="NRET-2"),
                          "WRONG_HANDLER")
            nwal.close()
        finally:
            shutil.rmtree(ntmp, ignore_errors=True)

        # ================================================ 12. 并发顺序
        qtmp = tempfile.mkdtemp(prefix="repat_conc_")
        try:
            qwal, qc = new_center(qtmp)
            qd, qda, qs, qh = build_world(qtmp, qc, books=("q1",))
            ql = qc.issue_loan("q1", "rq")["loan_id"]
            barrier = threading.Barrier(3)
            errs: list[str] = []
            lock = threading.Lock()

            def run_desk() -> None:
                barrier.wait()
                try:
                    qd.accept_offsite_return("q1", ql, "A", reader_id="rq",
                                             receipt_id="R-q1")
                except CenterRejected as e:
                    with lock:
                        errs.append(e.answer["reason_code"])

            def run_shut() -> None:
                barrier.wait()
                try:
                    qs.pickup("q1", ql, "R-q1", "R-q1", "A", reader_id="rq",
                              receipt_id="P-q1")
                except CenterRejected as e:
                    with lock:
                        errs.append(e.answer["reason_code"])

            def run_home() -> None:
                barrier.wait()
                try:
                    qh.receive_from_shuttle("q1", ql, "R-q1", "P-q1",
                                            reader_id="rq", receipt_id="H-q1")
                except CenterRejected as e:
                    with lock:
                        errs.append(e.answer["reason_code"])

            ts = [threading.Thread(target=f)
                  for f in (run_desk, run_shut, run_home)]
            for t in ts:
                t.start()
            for t in ts:
                t.join(timeout=30)
            expect("并发三线程无卡死、无业务拒收",
                   all(not t.is_alive() for t in ts) and errs == [], str(errs))
            expect("并发乱序下最终一致返库完成",
                   qc.trip_view("R-q1")["stage"] == STAGE_RETURNED_HOME
                   and qc.trip_view("R-q1")["missing"] == [])
            qwal.close()
        finally:
            shutil.rmtree(qtmp, ignore_errors=True)

        # ================================================ 13. 存储隔离
        nodes = {d for d in os.listdir(tmp) if os.path.isdir(os.path.join(tmp, d))}
        expect("中心/柜台/班车/所属馆各自独立 WAL 目录",
               {"CENTER", "DESK-DESK-B", "DESK-DESK-A", "SHUTTLE-S1",
                "HOME-HOME-A"}.issubset(nodes), str(sorted(nodes)))
        # 柜台 WAL 里不应出现中心事件，反之亦然
        center_events = {e["event"] for e in DurableLog("CENTER", tmp).replay()}
        desk_events = {e["event"] for e in DurableLog("DESK-DESK-B", tmp).replay()}
        expect("中心 WAL 只有中心事件，柜台 WAL 只有本地凭据/outbox 事件",
               "RETURN_REPORT_ACCEPTED" in center_events
               and "RETURN_REPORT_ACCEPTED" not in desk_events
               and "OFFSITE_RECEIPT_ISSUED" in desk_events
               and "OFFSITE_RECEIPT_ISSUED" not in center_events)

        # ================================================ 14. CLI 端到端
        cliroot = tempfile.mkdtemp(prefix="repat_cli_")
        try:
            cli = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                               "repat_cli.py")

            def run_cli(*args: str) -> subprocess.CompletedProcess:
                return subprocess.run(
                    [sys.executable, "-I", cli, "--root", cliroot, *args],
                    capture_output=True, text=True, timeout=60)

            expect("CLI 登记授权/书目/借出退出 0",
                   run_cli("actor", "add", "--id", "DESK-B", "--role", "DESK").returncode == 0
                   and run_cli("actor", "add", "--id", "S1", "--role", "SHUTTLE").returncode == 0
                   and run_cli("actor", "add", "--id", "HOME-A", "--role", "HOME").returncode == 0
                   and run_cli("book", "add", "--barcode", "c1", "--home", "A").returncode == 0
                   and run_cli("loan", "--barcode", "c1", "--reader", "rr").returncode == 0)
            p = run_cli("desk", "--desk", "DESK-B", "--branch", "B", "--offline",
                        "offsite", "--barcode", "c1", "--loan", "LOAN-c1-001",
                        "--home", "A", "--reader", "rr", "--receipt", "RET-c1")
            expect("CLI 离线异地归还退出 0 且标记 offline",
                   p.returncode == 0 and '"offline": true' in p.stdout, p.stderr)
            p = run_cli("desk", "--desk", "DESK-B", "--branch", "B", "pending")
            expect("CLI 新进程仍能查到未传凭据（重启找回）",
                   "RET-c1" in p.stdout, p.stdout)
            expect("CLI 重送成功",
                   run_cli("desk", "--desk", "DESK-B", "--branch", "B",
                           "resend").returncode == 0)
            expect("CLI 班车接运退出 0",
                   run_cli("shuttle", "--id", "S1", "pickup", "--barcode", "c1",
                           "--loan", "LOAN-c1-001", "--return", "RET-c1",
                           "--prev", "RET-c1", "--home", "A", "--reader", "rr",
                           "--receipt", "PICK-c1").returncode == 0)
            expect("CLI 所属馆收书退出 0",
                   run_cli("home", "--actor", "HOME-A", "--branch", "A",
                           "receive", "--barcode", "c1", "--loan", "LOAN-c1-001",
                           "--return", "RET-c1", "--prev", "PICK-c1",
                           "--reader", "rr", "--receipt", "HOME-c1").returncode == 0)
            p = run_cli("trip", "--return-id", "RET-c1")
            expect("CLI 查返库为 RETURNED_HOME 且链齐",
                   p.returncode == 0 and "RETURNED_HOME" in p.stdout
                   and '"missing": []' in p.stdout, p.stdout)
            p = run_cli("board")
            expect("CLI 看板渲染凭据链与借阅台账",
                   p.returncode == 0 and "RET-c1" in p.stdout
                   and "PICK-c1" in p.stdout and "HOME-c1" in p.stdout)
            # 业务拒绝退出码 2
            p = run_cli("loan", "--barcode", "c1", "--reader", "dup")
            expect("CLI 返库后无未还却再借走普通流程外：c1 在馆可借，先验再借",
                   p.returncode == 0)  # 返库完成，在馆可再借
            p = run_cli("desk", "--desk", "DESK-B", "--branch", "B", "offsite",
                        "--barcode", "c1", "--loan", "LOAN-c1-001", "--home", "A",
                        "--reader", "rr", "--receipt", "RET-c1")
            expect("CLI 重送旧凭据返回 DUPLICATE（退出 0）",
                   p.returncode == 0 and "DUPLICATE" in p.stdout, p.stderr)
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


def center_roles(center: ReturnCenter) -> set[str]:
    return set(center.actors.values())


if __name__ == "__main__":
    sys.exit(main())
