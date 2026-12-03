"""可复跑示例：异地还书与返库服务——离线开凭条、乱序报告、返库再借与重送。

本示例全部是逻辑模拟，不接设备，也不修改任何原有模块。中心、异地柜台、
馆际班车、所属馆各自打开**自己目录**下的 WAL（存储互不读写），中心可以
按任意顺序收到报告。运行先清空 ``../data_repat``，可反复复跑。

刻意设计并可复算的关键情节
==========================
1. **收书报告先到**：所属馆 HOME-A 的收书凭据、班车 S1 的接运凭据都在
   柜台异地归还之前到达中心 → 先挂起（PARKED），柜台凭条补齐后自动按链
   推进到返库完成，绝不靠到达顺序跳过交接。
2. **借阅先办结**：中心一确认与仍未还原借阅匹配的异地归还，立即办结该
   借阅（LOAN_CLOSED），但实物仍是「异地柜台持有·待发」，要等班车、
   收书两环确认才返库；返库完成前禁止重新出借。
3. **返库再借后重送旧凭据**：同一册完成返库后开第二笔借阅（新 loan_id），
   再重送第一轮的旧凭据 → 只返回 DUPLICATE 首次结论，旧借阅重送既不能
   结清新借阅，也不改变新一轮实物状态。

另覆盖：离线柜台先落本地 WAL/outbox、重启找回未传凭据、普通归还、
召回书异地柜台可接收但所属馆收书不解除召回、选错原借阅/交接方错误/
凭据矛盾整笔拒绝且保留有效链条、多线程并发的一致先后结果。

运行
====
    cd src
    python3 -I repat_demo.py
"""
from __future__ import annotations

import os
import shutil
import sys
import threading

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from storage import DurableLog
from repatriation import (  # noqa: E402
    ANS_ACCEPTED,
    ANS_DUPLICATE,
    ANS_PARKED,
    CenterRejected,
    BranchCounter,
    HomeBranch,
    BookNotHome,
    ReceiptConflict,
    RecallBlocked,
    ReturnCenter,
    ROLE_DESK,
    ROLE_HOME,
    ROLE_SHUTTLE,
    STAGE_DESK_HELD,
    STAGE_IN_TRANSIT,
    STAGE_LOANED,
    STAGE_RETURNED_HOME,
    Shuttle,
    RPT_HOME_ARRIVAL,
    RPT_OFFSITE_RETURN,
    RPT_PICKUP,
)

HERE = os.path.dirname(os.path.abspath(__file__))
PROJECT = os.path.dirname(HERE)
DATA = os.path.join(PROJECT, "data_repat")

CENTER_NODE = "CENTER"
HOME_BRANCH = "A"          # 所属馆（沿用开袋登记口径）
OFFSITE_BRANCH = "B"       # 异地馆
DESK_HOME = "DESK-A"       # 所属馆自己的柜台
DESK_OFF = "DESK-B"        # 异地柜台经办方 id
SHUTTLE_ID = "S1"
HOME_ACTOR = "HOME-A"


def run() -> int:
    shutil.rmtree(DATA, ignore_errors=True)
    os.makedirs(DATA, exist_ok=True)
    print("=" * 82)
    print("异地还书 · 返库服务可复跑示例（全部逻辑模拟，不接设备）")
    print(f"持久化根目录：{DATA}（每次运行清空重建；四方各自独立 WAL）")
    print("=" * 82)

    checks: list[tuple[str, bool, str]] = []

    def check(name: str, cond: bool, detail: str = "") -> None:
        checks.append((name, bool(cond), detail))
        print(f"[验收] {'PASS' if cond else 'FAIL'} — {name}"
              + (f"：{detail}" if detail and not cond else ""))

    def expect_reject(label: str, fn, code: str | None = None) -> None:
        try:
            fn()
            check(label, False, "未抛出 CenterRejected")
        except CenterRejected as e:
            ok = code is None or e.answer.get("reason_code") == code
            check(label, ok, str(e.answer))

    # ------------------------------------------------------------ 建中心/授权
    print("\n---------- 阶段 0：建中心与四方授权，登记书目（所属馆沿用开袋登记） ----------")
    cwal = DurableLog(CENTER_NODE, DATA)
    center = ReturnCenter(cwal, echo=True)
    center.register_actor(DESK_OFF, ROLE_DESK, op_id="ACT-DESK-B")
    center.register_actor(DESK_HOME, ROLE_DESK, op_id="ACT-DESK-A")
    center.register_actor(SHUTTLE_ID, ROLE_SHUTTLE, op_id="ACT-S1")
    center.register_actor(HOME_ACTOR, ROLE_HOME, op_id="ACT-HOME-A")
    center.register_book("b01", HOME_BRANCH, op_id="BOOK-B01")
    center.register_book("b02", HOME_BRANCH, op_id="BOOK-B02")
    center.register_book("b03", HOME_BRANCH, op_id="BOOK-B03")
    center.register_book("b04", HOME_BRANCH, op_id="BOOK-B04")
    check("四个经办方按角色授权（柜台/班车/所属馆）",
          center.actors == {DESK_OFF: ROLE_DESK, DESK_HOME: ROLE_DESK,
                            SHUTTLE_ID: ROLE_SHUTTLE, HOME_ACTOR: ROLE_HOME})

    # 四方各自独立 WAL，任何一方都只打开自己的目录
    desk_b = BranchCounter(DurableLog(f"DESK-{DESK_OFF}", DATA), DESK_OFF,
                           center, branch_id=OFFSITE_BRANCH, echo=True)
    desk_a = BranchCounter(DurableLog(f"DESK-{DESK_HOME}", DATA), DESK_HOME,
                           center, branch_id=HOME_BRANCH, echo=True)
    shuttle = Shuttle(DurableLog(f"SHUTTLE-{SHUTTLE_ID}", DATA), SHUTTLE_ID,
                      center, echo=True)
    home = HomeBranch(DurableLog(f"HOME-{HOME_ACTOR}", DATA), HOME_ACTOR,
                      center, branch_id=HOME_BRANCH, echo=True)

    loan1 = center.issue_loan("b01", "读者-林小夏", op_id="LOAN-B01-1")
    lid1 = loan1["loan_id"]
    loan2 = center.issue_loan("b02", "读者-陈默", op_id="LOAN-B02-1")
    lid2 = loan2["loan_id"]
    loan3 = center.issue_loan("b03", "读者-周雨", op_id="LOAN-B03-1")
    lid3 = loan3["loan_id"]
    loan4 = center.issue_loan("b04", "读者-吴迪", op_id="LOAN-B04-1")
    lid4 = loan4["loan_id"]
    check("四笔借出回执各自唯一（同一条码的下一次借阅会是另一笔）",
          len({lid1, lid2, lid3, lid4}) == 4 and lid1 == "LOAN-b01-001")

    # ====================================== 阶段 1：收书报告先到（乱序 + 挂起）
    print("\n---------- 阶段 1：收书报告先到——下游先挂起，上游补齐后自动推进 ----------")
    # 1.1 所属馆收书凭据最先到（柜台、班车都还没报）
    h_ans = home.receive_from_shuttle(
        "b01", lid1, "RET-B01-1", "PICK-B01-1",
        reader_id="读者-林小夏", receipt_id="HOME-B01-1")
    check("收书报告先到 → PARKED，三环节都列暂缺，不推进实物",
          h_ans["verdict"] == ANS_PARKED
          and h_ans["missing"] == [RPT_OFFSITE_RETURN, RPT_PICKUP, RPT_HOME_ARRIVAL],
          str(h_ans))
    check("挂起期间借阅仍未办结、书仍是借阅中",
          not center.loans[lid1].closed and center.book_state("b01")["stage"] == STAGE_LOANED)

    # 1.2 班车接运凭据第二个到（柜台仍没报）
    p_ans = shuttle.pickup(
        "b01", lid1, "RET-B01-1", "RET-B01-1", HOME_BRANCH,
        reader_id="读者-林小夏", receipt_id="PICK-B01-1")
    check("接运报告次到 → 仍 PARKED（缺柜台首环），不能靠顺序跳过交接",
          p_ans["verdict"] == ANS_PARKED and RPT_OFFSITE_RETURN in p_ans["missing"],
          str(p_ans))

    # 1.3 柜台异地归还最后到：先办结借阅，再自动推进两个挂起报告
    d_ans = desk_b.accept_offsite_return(
        "b01", lid1, HOME_BRANCH, reader_id="读者-林小夏", receipt_id="RET-B01-1")
    check("柜台归还补齐 → ACCEPTED，借阅当场办结",
          d_ans["verdict"] == ANS_ACCEPTED and center.loans[lid1].closed
          and center.loans[lid1].close_reason == RPT_OFFSITE_RETURN, str(d_ans))
    tv1 = center.trip_view("RET-B01-1")
    check("挂起的接运/收书自动推进，返库一次到齐（不跳环）",
          tv1["stage"] == STAGE_RETURNED_HOME
          and tv1["confirmed"] == [RPT_OFFSITE_RETURN, RPT_PICKUP, RPT_HOME_ARRIVAL]
          and tv1["missing"] == [], str(tv1))
    check("凭据链逐环关联：柜台→班车(prev=柜台)→所属馆(prev=班车)",
          tv1["desk_receipt"] == "RET-B01-1"
          and tv1["pickup_receipt"] == "PICK-B01-1"
          and tv1["home_receipt"] == "HOME-B01-1")

    # ====================================== 阶段 2：借阅先办结，实物仍在异地
    print("\n---------- 阶段 2：借阅先办结——实物仍在异地待发，返库前不得再借 ----------")
    # b02：柜台离线，先本地开凭条；恢复后上报，先只确认首环
    desk_b.set_online(False)
    off = desk_b.accept_offsite_return(
        "b02", lid2, HOME_BRANCH, reader_id="读者-陈默", receipt_id="RET-B02-1")
    check("异地柜台离线也能接实物开归还凭条，报告留在本地 outbox",
          off["delivered"] is False and off["offline"] is True
          and desk_b.pending_receipts() == ["RET-B02-1"], str(off))
    check("柜台离线时中心完全不知情（无返库、借阅仍未还）",
          "RET-B02-1" not in center.trips and lid2 in center.open_loan.values())

    # 模拟柜台关机重开：新对象重放自己的 WAL，outbox 找回未传凭据
    desk_b_reboot = BranchCounter(
        DurableLog(f"DESK-{DESK_OFF}", DATA), DESK_OFF, center,
        branch_id=OFFSITE_BRANCH, online=False, echo=False)
    check("柜台重启后找回未传凭据（outbox 由本地 WAL 重放恢复）",
          desk_b_reboot.pending_receipts() == ["RET-B02-1"])

    desk_b_reboot.set_online(True)
    resent = desk_b_reboot.resend_pending()
    check("网络恢复重送 → 中心 ACCEPTED 并办结原借阅",
          len(resent) == 1 and resent[0]["verdict"] == ANS_ACCEPTED
          and center.loans[lid2].closed, str(resent))
    st2 = center.book_state("b02")
    check("办结借阅但实物仍在异地柜台·待发（暂缺班车、收书）",
          st2["stage"] == STAGE_DESK_HELD
          and st2["missing"] == [RPT_PICKUP, RPT_HOME_ARRIVAL], str(st2))
    try:
        center.issue_loan("b02", "读者-临时")
        check("返库前再借被拦", False)
    except BookNotHome:
        check("返库前再借被拦（所属馆未实际收书，BookNotHome）", True)

    # 班车接走 → 在途；所属馆收书 → 返库完成
    pk = shuttle.pickup("b02", lid2, "RET-B02-1", "RET-B02-1", HOME_BRANCH,
                        reader_id="读者-陈默", receipt_id="PICK-B02-1")
    check("班车接运确认 → 实物在途，暂缺收书",
          pk["stage"] == STAGE_IN_TRANSIT and pk["missing"] == [RPT_HOME_ARRIVAL],
          str(pk))
    hm = home.receive_from_shuttle("b02", lid2, "RET-B02-1", "PICK-B02-1",
                                   reader_id="读者-陈默", receipt_id="HOME-B02-1")
    check("所属馆收书确认 → 返库完成，链条齐",
          hm["verdict"] == ANS_ACCEPTED and hm["stage"] == STAGE_RETURNED_HOME
          and hm["missing"] == [], str(hm))
    reloan2 = center.issue_loan("b02", "读者-孙可", op_id="LOAN-B02-2")
    check("返库完成后同一册可重新出借（新回执 LOAN-b02-002，是另一笔借阅）",
          reloan2["loan_id"] == "LOAN-b02-002" and center.open_loan["b02"] == "LOAN-b02-002")

    # ====================================== 阶段 3：返库再借后重送旧凭据
    print("\n---------- 阶段 3：返库再借后重送旧凭据——只幂等返回，不影响新一轮 ----------")
    lid2_new = reloan2["loan_id"]
    old_dup = desk_b_reboot.resend_receipt("RET-B02-1")
    check("旧柜台凭据重送 → DUPLICATE，返回首次 ACCEPTED 结论",
          old_dup["verdict"] == ANS_DUPLICATE and old_dup["first_verdict"] == ANS_ACCEPTED,
          str(old_dup))
    old_pick = shuttle.resend_receipt("PICK-B02-1")
    old_home = home.resend_receipt("HOME-B02-1")
    check("班车/所属馆旧凭据重送同样只返回 DUPLICATE",
          old_pick["verdict"] == ANS_DUPLICATE and old_home["verdict"] == ANS_DUPLICATE)
    check("新借阅 LOAN-b02-002 始终未还、未被旧凭据结清",
          center.open_loan.get("b02") == lid2_new and not center.loans[lid2_new].closed)
    check("第一轮返库实物状态不被重送改变（仍是返库完成）",
          center.trip_view("RET-B02-1")["stage"] == STAGE_RETURNED_HOME)
    # 旧借阅 id 试图借新返库号结清新借阅
    expect_reject("用旧借阅号开新异地归还 → LOAN_CLOSED，不能结清新借阅",
                  lambda: desk_b_reboot.accept_offsite_return(
                      "b02", lid2, HOME_BRANCH, reader_id="读者-陈默",
                      receipt_id="RET-B02-OLD-AGAIN"),
                  code="LOAN_CLOSED")
    check("拒收后新借阅依旧未还", center.open_loan.get("b02") == lid2_new)

    # ====================================== 阶段 4：拒绝矩阵（选错借阅/交接方/矛盾）
    print("\n---------- 阶段 4：选错原借阅、交接方错误、凭据矛盾 → 拒绝且保留有效链 ----------")
    # 阶段 2 把原柜台切到离线演示 outbox；这里恢复在线，拒收才会实时返回
    desk_b.set_online(True)
    # 选错原借阅：b04 当前未还借阅是 lid4，凭条却写 b03 的 lid3
    expect_reject("异地归还选错原借阅 → WRONG_LOAN",
                  lambda: desk_b.accept_offsite_return(
                      "b04", lid3, HOME_BRANCH, reader_id="读者-吴迪",
                      receipt_id="RET-B04-WRONG"),
                  code="WRONG_LOAN")
    # 交接方错误：用 HOME 角色的经办方却报一个收错馆的凭据
    wrong_home = HomeBranch(DurableLog("HOME-HOME-X", DATA), HOME_ACTOR, center,
                            branch_id="X", echo=False)
    expect_reject("非所属馆验收收书 → WRONG_HANDLER",
                  lambda: wrong_home.receive_from_shuttle(
                      "b04", lid4, "RET-B04-X", "PICK-X",
                      reader_id="读者-吴迪", receipt_id="HOME-B04-WRONG"),
                  code="WRONG_HANDLER")
    # 凭据与已确认交接矛盾：先正常走首环，再用对不上的 prev 报接运
    desk_b.accept_offsite_return("b04", lid4, HOME_BRANCH,
                                 reader_id="读者-吴迪", receipt_id="RET-B04-1")
    expect_reject("接运凭据的上一环对不上已确认柜台凭条 → PREV_MISMATCH",
                  lambda: shuttle.pickup(
                      "b04", lid4, "RET-B04-1", "RET-NOT-EXIST", HOME_BRANCH,
                      reader_id="读者-吴迪", receipt_id="PICK-B04-BAD"),
                  code="PREV_MISMATCH")
    # 同号凭据重送但篡改载荷 → ReceiptConflict
    try:
        center.receive_report({
            "kind": RPT_OFFSITE_RETURN, "role": ROLE_DESK, "actor_id": DESK_OFF,
            "receipt_id": "RET-B04-1", "barcode": "b04", "loan_id": lid4,
            "return_id": "RET-B04-1", "prev_receipt": None,
            "home_branch": HOME_BRANCH, "reader_id": "读者-被篡改"})
        check("篡改载荷的同号重送被拒", False)
    except ReceiptConflict:
        check("同号凭据重送载荷矛盾 → ReceiptConflict，有效链条保留", True)
    # 有效链条仍可继续走完
    good_pick = shuttle.pickup("b04", lid4, "RET-B04-1", "RET-B04-1", HOME_BRANCH,
                               reader_id="读者-吴迪", receipt_id="PICK-B04-1")
    good_home = home.receive_from_shuttle("b04", lid4, "RET-B04-1", "PICK-B04-1",
                                          reader_id="读者-吴迪", receipt_id="HOME-B04-1")
    check("被拒报告不影响有效链条，b04 仍可正常接运→收书返库",
          good_pick["stage"] == STAGE_IN_TRANSIT
          and good_home["stage"] == STAGE_RETURNED_HOME)

    # ====================================== 阶段 5：召回书（收书不解除召回）
    print("\n---------- 阶段 5：异地柜台可接收召回书，所属馆收书也不解除召回 ----------")
    center.mark_recall("b03", op_id="RECALL-B03")
    desk_b.set_online(True)
    desk_b.accept_offsite_return("b03", lid3, HOME_BRANCH,
                                 reader_id="读者-周雨", receipt_id="RET-B03-1")
    check("召回书异地柜台照常接收并办结借阅",
          center.loans[lid3].closed and center.trip_view("RET-B03-1") is not None)
    shuttle.pickup("b03", lid3, "RET-B03-1", "RET-B03-1", HOME_BRANCH,
                   reader_id="读者-周雨", receipt_id="PICK-B03-1")
    home.receive_from_shuttle("b03", lid3, "RET-B03-1", "PICK-B03-1",
                              reader_id="读者-周雨", receipt_id="HOME-B03-1")
    tv3 = center.trip_view("RET-B03-1")
    check("召回书返库完成但召回标记仍在、can_reloan=False",
          tv3["stage"] == STAGE_RETURNED_HOME and tv3["recalled"] and not tv3["can_reloan"])
    try:
        center.issue_loan("b03", "读者-违规")
        check("召回书返库后再借被拦", False)
    except RecallBlocked:
        check("所属馆收书不解除召回，再借仍被 RecallBlocked 拦", True)
    center.lift_recall("b03", op_id="LIFT-B03")
    check("显式解除召回后才可再借",
          center.issue_loan("b03", "读者-周雨")["loan_id"] == "LOAN-b03-002")

    # ====================================== 阶段 6：普通归还（所属馆扫到实物）
    print("\n---------- 阶段 6：普通归还——所属馆扫到实物即办结，可立即再借 ----------")
    # b01 已完成一轮异地返库并再借给林小夏？当前 b01 已在馆无未还，先借出
    nl_loan = center.issue_loan("b01", "读者-林小夏", op_id="LOAN-B01-2")
    nret = desk_a.accept_normal_return("b01", nl_loan["loan_id"],
                                      reader_id="读者-林小夏", receipt_id="NRET-B01-1")
    check("所属馆普通归还 ACCEPTED、借阅办结、实物即在馆",
          nret["verdict"] == ANS_ACCEPTED and center.loans[nl_loan["loan_id"]].closed
          and center.book_state("b01")["stage"] == STAGE_RETURNED_HOME)
    nret_dup = desk_a.accept_normal_return("b01", nl_loan["loan_id"],
                                          reader_id="读者-林小夏", receipt_id="NRET-B01-1")
    check("普通归还同凭据重送幂等（DUPLICATE）", nret_dup["verdict"] == ANS_DUPLICATE)

    # ====================================== 阶段 7：多线程并发的一致先后结果
    print("\n---------- 阶段 7：多线程并发——借阅/归还/交接/召回串行化为一致顺序 ----------")
    center.register_book("b10", HOME_BRANCH, op_id="BOOK-B10")
    lid10 = center.issue_loan("b10", "读者-并发", op_id="LOAN-B10-1")["loan_id"]
    barrier = threading.Barrier(4)
    outcomes: list[tuple[str, str]] = []
    olock = threading.Lock()

    def t_desk() -> None:
        barrier.wait()
        try:
            desk_b.accept_offsite_return("b10", lid10, HOME_BRANCH,
                                         reader_id="读者-并发", receipt_id="RET-B10-1")
            outcomes.append(("desk", "OK"))
        except CenterRejected as e:
            outcomes.append(("desk", e.answer["reason_code"]))

    def t_shuttle() -> None:
        barrier.wait()
        try:
            shuttle.pickup("b10", lid10, "RET-B10-1", "RET-B10-1", HOME_BRANCH,
                           reader_id="读者-并发", receipt_id="PICK-B10-1")
            outcomes.append(("shuttle", "OK/PARK"))
        except CenterRejected as e:
            outcomes.append(("shuttle", e.answer["reason_code"]))

    def t_home() -> None:
        barrier.wait()
        try:
            home.receive_from_shuttle("b10", lid10, "RET-B10-1", "PICK-B10-1",
                                      reader_id="读者-并发", receipt_id="HOME-B10-1")
            outcomes.append(("home", "OK/PARK"))
        except CenterRejected as e:
            outcomes.append(("home", e.answer["reason_code"]))

    def t_recall() -> None:
        barrier.wait()
        center.mark_recall("b10")
        outcomes.append(("recall", "MARKED"))

    threads = [threading.Thread(target=f) for f in (t_desk, t_shuttle, t_home, t_recall)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)
    check("4 个并发线程全部结束无卡死", all(not t.is_alive() for t in threads))
    check("并发下没有业务拒收（乱序只产生 PARKED，补齐后自动推进）",
          all(kind in ("OK", "OK/PARK", "MARKED") for _n, kind in outcomes),
          str(outcomes))
    tv10 = center.trip_view("RET-B10-1")
    check("无论线程先后，最终 b10 返库完成且三环节凭据齐全",
          tv10["stage"] == STAGE_RETURNED_HOME
          and tv10["confirmed"] == [RPT_OFFSITE_RETURN, RPT_PICKUP, RPT_HOME_ARRIVAL],
          str(tv10))
    check("并发召回与交接结果一致：b10 带召回标记", center.books["b10"].recalled)

    # ====================================== 阶段 8：关机重开，中心接续已收报告/已办结业务
    print("\n---------- 阶段 8：全部进程关机重开，重放各自 WAL 接续状态 ----------")
    cwal.close()
    center2 = ReturnCenter(DurableLog(CENTER_NODE, DATA), echo=False)
    check("中心重启：4 次返库全部恢复且环节/暂缺一致",
          sorted(center2.trips) == ["RET-B01-1", "RET-B02-1", "RET-B03-1",
                                    "RET-B04-1", "RET-B10-1"]
          and all(center2.trip_view(r)["stage"] == STAGE_RETURNED_HOME
                  for r in ("RET-B01-1", "RET-B02-1", "RET-B03-1",
                            "RET-B04-1", "RET-B10-1")))
    check("中心重启：已办结借阅保持办结，当前未还借阅正确恢复",
          center2.loans[lid1].closed and center2.loans[lid2].closed
          and center2.open_loan.get("b02") == "LOAN-b02-002"
          and center2.open_loan.get("b03") == "LOAN-b03-002")
    # 跨重启重送旧凭据仍幂等
    again = center2.receive_report({
        "kind": RPT_OFFSITE_RETURN, "role": ROLE_DESK, "actor_id": DESK_OFF,
        "receipt_id": "RET-B02-1", "barcode": "b02", "loan_id": lid2,
        "return_id": "RET-B02-1", "prev_receipt": None,
        "home_branch": HOME_BRANCH, "reader_id": "读者-陈默"})
    check("跨重启重送旧凭据仍只返回 DUPLICATE，新借阅不变",
          again["verdict"] == ANS_DUPLICATE
          and center2.open_loan.get("b02") == "LOAN-b02-002", str(again))
    # 经办方重启：outbox 已空（都送达了），凭据可按号找回重送
    desk2 = BranchCounter(DurableLog(f"DESK-{DESK_OFF}", DATA), DESK_OFF, center2,
                          branch_id=OFFSITE_BRANCH, echo=False)
    shut2 = Shuttle(DurableLog(f"SHUTTLE-{SHUTTLE_ID}", DATA), SHUTTLE_ID, center2, echo=False)
    home2 = HomeBranch(DurableLog(f"HOME-{HOME_ACTOR}", DATA), HOME_ACTOR, center2,
                       branch_id=HOME_BRANCH, echo=False)
    check("经办方重启后无未传 outbox，且能按本地凭据号找回旧凭据",
          desk2.pending_receipts() == [] and shut2.pending_receipts() == []
          and home2.pending_receipts() == []
          and desk2.resend_receipt("RET-B01-1")["verdict"] == ANS_DUPLICATE)

    print("\n" + center2.board_text())

    # ====================================== 汇总
    print("\n" + "=" * 82)
    width = max(len(n) for n, _ok, _d in checks)
    passed = 0
    for name, ok, detail in checks:
        print(f"[{'PASS' if ok else 'FAIL'}] {name.ljust(width)}"
              + (f"  {detail}" if detail and not ok else ""))
        passed += ok
    print(f"\n{passed}/{len(checks)} 项验收通过")
    print("中心 WAL 报告处理计数：", center2.outbox_audit())
    print("各 WAL 目录（存储隔离，各自只读写自己的）：")
    for node in sorted(os.listdir(DATA)):
        p = os.path.join(DATA, node, "wal.jsonl")
        if os.path.exists(p):
            n = sum(1 for _ in open(p, encoding="utf-8"))
            print(f"  {node:<14} wal.jsonl  {n} 条事件")
    print("=" * 82)
    cwal2 = center2.wal
    cwal2.close()
    return 0 if passed == len(checks) else 1


if __name__ == "__main__":
    sys.exit(run())
