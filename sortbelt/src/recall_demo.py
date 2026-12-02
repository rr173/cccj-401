"""可复跑示例：封车清单到馆后的召回服务——重叠核查共同影响召回 + 归还清单变化。

本示例**保留并复用已有分拣与封车流程**（``network.Sim/Network``、
``nodes.Scanner/Switch/Endpoint``、``main.MainStation`` 与
``loading.LoadingYard``）：先用真实分拣带把 5 个运输袋送过分拣、落架到
甲馆(A)/乙馆(B)，装车、扫码、封车，产出两份真实 ``SealManifest``：

* M1 ``SEAL-T-RC1-SEAL-RC-1``：车 T-RC1 停靠 A(甲馆)→B(乙馆)，
  甲馆袋 ``BA``(4 册)、``BB``(3 册，后被召回)、``BC``(3 册)，
  乙馆袋 ``BD``（用于演示越馆登记被拒）；
* M2 ``SEAL-T-RC2-SEAL-RC-2``：车 T-RC2 只停 A，袋 ``BX``（用于演示
  召回早于开袋登记）。

随后召回服务（``recall.RecallDesk``，独立 WAL 在 ``../data_recall/RECALL``）
上演完整故事（数据刻意设计，断言全部可复算）：

1. 甲馆把 BA/BB/BC 三袋倒在同一工作台，贴本馆条码 b01..b10（10 册
   =4+3+3，≤16），登记 REG-001；登记时归属完全未知。
2. 召回前先借出 b01→林小夏、b05→陈默、b08→周雨（无管控）。
3. 对 M1/BB 签发召回：初始 10 册全部「仍有可能来自 BB」→ 在馆 7 册
   扣留、在借 3 册待联系（带借阅人）；此刻 b03 的新借出被拦。
4. 核查 V1（{b01..b04} 恰 4 册来自 BA）直接填满 BA 配额 → b01..b04
   确定来自非召回袋 BA，自动解除管控（b01 的借阅事实保留）。
5. 重叠核查 V2（{b05,b06,b07,b08} 中 BB=2）与 V3（{b07,b08,b09,b10}
   中 BB=2）共享 {b07,b08}，联合导出「三对各恰一册在 BB」的结构；
   矛盾记录 VX（{b05,b09,b10} 中 BB=0）被整笔拒绝、管控不变；
   V4（{b05,b06,b07} 中 BB=1）与重叠资料联合 → b08 确定来自 BB、
   b07 确定来自 BC 被排除放行，b05/b06、b09/b10 仍成对可能。
6. 归还：林小夏还 b01（已排除→正常回馆可借）；陈默还 b05（仍可能
   召回→待联系转扣留）；周雨还 b08（确定召回→待联系转扣留）。
   再借 b05/b08 仍被拦；放行的 b07、b01 可重新借出。
7. M2/BX 的召回先于登记：看板显示 UNREGISTERED；随后登记 REG-002
   （BX 2 册 x01,x02）→ 两册立即确定来自被召回袋。
8. 6 线程并发「4 笔借出 + 召回 + 核查」抢同一服务台：全局锁 + WAL 序号
   给出唯一处理顺序，``audit_wal_events`` 重放前缀逐条核对决策一致。
9. 召回服务重启重放 WAL，全部资料/未还借阅/推断结论恢复；最后用命令行
   入口 ``recall_cli.py board/audit`` 读同一 WAL，证明本地可调用入口。

运行
====
    cd src
    python3 -I recall_demo.py
每次运行先清空 ``../data_recall``（上游分拣/装车 WAL 与召回 WAL 都在其下），
因此可反复复跑；与原 scenario 的 ``../data``、装车示例的 ``../data_loading``
完全隔离。
"""
from __future__ import annotations

import os
import shutil
import subprocess
import sys
import threading

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from loading import LoadingYard
from main import MainStation
from network import Network, Sim
from nodes import Bag, Endpoint, Scanner, Switch
from recall import (
    AlreadyLoaned,
    BranchMismatch,
    LoanBlocked,
    RecallDesk,
    RecallError,
    VerificationContradiction,
    audit_wal,
)
from storage import DurableLog

HERE = os.path.dirname(os.path.abspath(__file__))
PROJECT = os.path.dirname(HERE)
DATA = os.path.join(PROJECT, "data_recall")
UP = os.path.join(DATA, "upstream")
SORT_ROOT = os.path.join(UP, "sort")
RACE_ROOT = os.path.join(DATA, "race")

SHELF = {"A": "SHELF_A", "B": "SHELF_B"}
DIR = {"A": "DIR_A", "B": "DIR_B"}
EP_ID = {"A": "EA", "B": "EB"}

# 上游第一批：M1 的 4 个袋（BA/BB/BC→甲馆 A，BD→乙馆 B）
M1_BAGS = [("BA", "A", 1), ("BB", "A", 2), ("BC", "A", 3), ("BD", "B", 4)]
# 上游第二批：M2 的袋 BX→甲馆 A
M2_BAGS = [("BX", "A", 1)]
ALL_UP_BAGS = [b for b, _br, _d in M1_BAGS + M2_BAGS]


# ------------------------------------------------------- 复用原分拣世界
def build_sort_world() -> tuple:
    """建一套最小但真实的原分拣带（M→S1→EA/EB），返回 (sim, main, feed)。"""
    sim = Sim()
    net = Network(sim)
    wals = {nid: DurableLog(nid, SORT_ROOT)
            for nid in ("MAIN", "M", "S1", "EA", "EB")}
    M = Scanner("M", sim, net, wals["M"], None)
    S1 = Switch("S1", sim, net, wals["S1"], None)
    EA = Endpoint("EA", SHELF["A"], sim, net, wals["EA"], None)
    EB = Endpoint("EB", SHELF["B"], sim, net, wals["EB"], None)
    main = MainStation(sim, net, wals["MAIN"],
                       switches={"S1": S1}, scanners={"M": M},
                       endpoints={"EA": EA, "EB": EB})
    for n in (M, S1, EA, EB):
        n.main = main
    eps = {"EA": EA, "EB": EB}

    routes = {b: DIR[br] for b, br, _d in M1_BAGS + M2_BAGS}
    main.push_routes("S1", 1, routes, fence_old=False)
    for b, br, _d in M1_BAGS + M2_BAGS:
        main.dispatch(b, SHELF[br], "S1", DIR[br], epoch=1)

    def feed(bag_id: str, branch: str, delay: int) -> None:
        """把一个物理袋喂入原分拣带：M 扫码 -> S1 转辙 -> 分馆架端点落架。"""
        shelf = SHELF[branch]
        ep = eps[EP_ID[branch]]

        def at_endpoint(_direction):
            sim.schedule(1, lambda: ep.on_bag(
                Bag(bag_id, 1, shelf), lambda _shelf: None))

        def at_switch():
            sim.schedule(1, lambda: S1.on_bag(
                Bag(bag_id, 1, shelf), at_endpoint))

        sim.schedule(delay, lambda: M.on_bag(
            Bag(bag_id, 1, shelf), at_switch))

    return sim, main, wals, feed


def landed_provider(main: MainStation):
    def landed(bag_id: str) -> bool:
        res = (main.bags.get(bag_id) or {}).get("result") or {}
        return res.get("outcome") == "SORTED"
    return landed


def load_everything(yard: LoadingYard, op_prefix: str) -> int:
    """按当前有效装车单把全部待装袋扫码上车（顺序即单上里→外顺序）。"""
    n = 0
    for tid, lanes in yard.current_plan.sequences.items():
        for lid, seq in lanes.items():
            for b in seq:
                yard.load_bag(f"{op_prefix}-{n + 1:03d}", tid, lid, b)
                n += 1
    return n


# ------------------------------------------------------- 验收框架
def run() -> int:
    shutil.rmtree(DATA, ignore_errors=True)
    os.makedirs(DATA, exist_ok=True)
    print("=" * 80)
    print("图书分馆 · 到馆后召回服务可复跑示例（全部逻辑模拟，不接设备）")
    print(f"持久化根目录：{DATA}（每次运行清空重建）")
    print("=" * 80)

    checks: list[tuple[str, bool, str]] = []

    def check(name: str, cond: bool, detail: str = "") -> None:
        checks.append((name, bool(cond), detail))
        print(f"[验收] {'PASS' if cond else 'FAIL'} — {name}"
              + (f"：{detail}" if detail and not cond else ""))

    # ====================================== 阶段 0：原分拣 + 封车产出清单
    print("\n---------- 阶段 0：复用原分拣带与封车流程，产出两份封车清单 ----------")
    sim, main, sort_wals, feed = build_sort_world()
    landed = landed_provider(main)
    for b, br, delay in M1_BAGS:
        feed(b, br, delay)
    sim.run(until=9)
    for b, br, _d in M1_BAGS:
        check(f"上游袋 {b} 经原分拣带在主台有唯一 SORTED 结果（{br}馆架）",
              landed(b), str(main.bags.get(b, {}).get("result")))

    load_wal = DurableLog("LOADING", UP)
    yard = LoadingYard(load_wal, landed=landed)
    yard.register_truck("T-RC1", ["A", "B"], [("L1", 6)], weight_limit=1000)
    yard.register_order("O-RCA", 1, "A", ["BA", "BB", "BC"],
                        {"BA": 10, "BB": 10, "BC": 10})
    yard.register_order("O-RCB", 2, "B", ["BD"], {"BD": 10})
    plan1 = yard.plan()
    check("M1 排车 rev1 纳入 O-RCA/O-RCB（4 袋同车 L1）",
          plan1.accepted == ["O-RCA", "O-RCB"], str(plan1.accepted))
    n_loaded = load_everything(yard, "RC-LOAD-1")
    check("按 rev1 扫码装齐 4 袋", n_loaded == 4, f"loaded={n_loaded}")
    m1 = yard.seal_truck("SEAL-RC-1", "T-RC1")
    print(yard.manifest_text(m1))
    a_bags = [b for d in m1.stops_detail if d.branch == "A" for b in d.bags]
    b_bags = [b for d in m1.stops_detail if d.branch == "B" for b in d.bags]
    check("M1 清单号为 SEAL-T-RC1-SEAL-RC-1",
          m1.manifest_id == "SEAL-T-RC1-SEAL-RC-1", m1.manifest_id)
    check("M1 列出甲馆收货袋 BA/BB/BC、乙馆 BD",
          set(a_bags) == {"BA", "BB", "BC"} and b_bags == ["BD"],
          f"A={a_bags} B={b_bags}")

    # 第二批：BX 晚落架，另车另单封 M2
    feed("BX", "A", 1)
    sim.run(until=20)
    check("上游袋 BX 随后经原分拣带成功落架甲馆架", landed("BX"),
          str(main.bags.get("BX", {}).get("result")))
    yard.register_truck("T-RC2", ["A"], [("L1", 2)], weight_limit=200)
    yard.register_order("O-RCX", 3, "A", ["BX"], {"BX": 5})
    plan2 = yard.plan()
    check("T-RC1 已封存退出；rev2 把 O-RCX/BX 排到 T-RC2",
          plan2.accepted == ["O-RCX"]
          and plan2.sequences.get("T-RC2", {}).get("L1") == ["BX"],
          str(plan2.accepted))
    n2 = load_everything(yard, "RC-LOAD-2")
    check("按 rev2 装齐 BX", n2 == 1)
    m2 = yard.seal_truck("SEAL-RC-2", "T-RC2")
    check("M2 清单只列甲馆袋 BX",
          m2.manifest_id == "SEAL-T-RC2-SEAL-RC-2"
          and [b for d in m2.stops_detail for b in d.bags] == ["BX"],
          m2.manifest_id)

    # ====================================== 阶段 1：召回服务 + 开袋登记
    print("\n---------- 阶段 1：建召回服务（独立 WAL），导入 M1 并开袋登记 ----------")
    wal = DurableLog("RECALL", DATA)
    desk = RecallDesk(wal, echo=True)
    desk.import_seal_manifest(m1, op_id="IMP-M1")
    check("召回服务导入真实封车清单 M1",
          "SEAL-T-RC1-SEAL-RC-1" in desk.manifests)

    barcodes = [f"b{i:02d}" for i in range(1, 11)]
    reg = desk.open_registration(
        "REG-001", "A",
        [("SEAL-T-RC1-SEAL-RC-1", "BA"),
         ("SEAL-T-RC1-SEAL-RC-1", "BB"),
         ("SEAL-T-RC1-SEAL-RC-1", "BC")],
        [4, 3, 3], barcodes, op_id="OPEN-REG-001")
    check("开袋登记 REG-001：3 袋册数 4+3+3=10=条码数（≤16）",
          reg.reg_id == "REG-001" and sum(reg.counts) == len(barcodes) == 10)
    an0 = desk.analyses["REG-001"]
    check("登记后无核查：每册都可能属于任意一袋（归属未知）",
          all(p == frozenset({0, 1, 2}) for p in an0.possible))

    # 规则边界（越馆 / 重复袋 / 数量）
    def expect_reject(label: str, fn, exc=RecallError):
        try:
            fn()
            check(label, False, "未抛异常")
        except exc as e:
            check(label, True, str(e)[:100])

    M1ID = m1.manifest_id
    expect_reject("甲馆试图登记 M1 中由乙馆收货的 BD → 越馆拒绝",
                  lambda: desk.open_registration(
                      "REG-BAD-BRANCH", "A", [(M1ID, "BD")], [1], ["zz1"]),
                  BranchMismatch)
    expect_reject("同一袋 BB 第二次登记 → 每袋只能登记一次",
                  lambda: desk.open_registration(
                      "REG-DUP-BAG", "A", [(M1ID, "BB")], [3],
                      ["d1", "d2", "d3"]))
    expect_reject("册数之和与条码数不符 → 拒绝",
                  lambda: desk.open_registration(
                      "REG-BAD-SUM", "A", [(M1ID, "BA")], [4],
                      ["e1", "e2"]))
    expect_reject("一次登记 17 册超过上限 16 → 拒绝",
                  lambda: desk.open_registration(
                      "REG-TOO-MANY", "A", [(M1ID, "BA")], [17],
                      [f"f{i}" for i in range(17)]))
    check("被拒登记不落 REGISTRATION_OPENED 事件（仍只有 REG-001）",
          sum(1 for e in wal.replay() if e["event"] == "REGISTRATION_OPENED") == 1)

    # ====================================== 阶段 2：召回前先借出三册
    print("\n---------- 阶段 2：无召回管控时，按条码借出 3 册给读者 ----------")
    l1 = desk.loan_book("b01", "读者-林小夏", op_id="LOAN-B01-LIN")
    l2 = desk.loan_book("b05", "读者-陈默", op_id="LOAN-B05-CHEN")
    l3 = desk.loan_book("b08", "读者-周雨", op_id="LOAN-B08-ZHOU")
    check("三笔借出成功并带全局处理序号 wal_seq",
          all(not r["replayed"] and isinstance(r["wal_seq"], int)
              for r in (l1, l2, l3)),
          f"seqs={l1['wal_seq']},{l2['wal_seq']},{l3['wal_seq']}")
    expect_reject("同一册 b01 已有未还借阅，重复借出被拒",
                  lambda: desk.loan_book("b01", "读者-外人"))
    expect_reject("未知条码借出被拒", lambda: desk.loan_book("b99", "读者-X"))

    # ====================================== 阶段 3：召回 BB（初始全可能）
    print("\n---------- 阶段 3：对 M1/BB 签发召回（归属未明，可能性口径管控） ----------")
    desk.recall_bag(M1ID, "BB", reason="出版社 2026 年第 3 批召回（模拟）",
                    op_id="RECALL-BB-1")
    view0 = desk.recall_view(M1ID, "BB")
    print(desk.recall_list_text(view0))
    check("召回清单：BB 已登记，确定来自=[]，可能=全部 10 册",
          view0.registered and view0.definite == []
          and view0.possible == barcodes, str(view0.possible))
    check("在馆 7 册列为扣留",
          sorted(a.barcode for a in desk.detain_list())
          == ["b02", "b03", "b04", "b06", "b07", "b09", "b10"])
    check("外借 3 册列为待联系并显示当前借阅人",
          sorted((a.barcode, a.borrower) for a in desk.contact_list())
          == [("b01", "读者-林小夏"), ("b05", "读者-陈默"),
              ("b08", "读者-周雨")])
    expect_reject("此刻 b03 仍可能来自 BB → 新借出被拦（LoanBlocked）",
                  lambda: desk.loan_book("b03", "读者-赵启"), LoanBlocked)
    check("被拦借出留下 LOAN_DENIED 决策审计（含原因码与管控袋）",
          any(e["event"] == "LOAN_DENIED" and e["barcode"] == "b03"
              and e["reason_code"] == "RECALL_CONTROL"
              and any(c["bag_id"] == "BB" for c in e.get("controlling", []))
              for e in wal.replay()))
    # 召回自然幂等
    r_again = desk.recall_bag(M1ID, "BB", reason="重复签发")
    check("同一袋重复召回自然幂等（召回记录仍只有一条 RECALL_ISSUED）",
          r_again.reason.startswith("出版社")
          and sum(1 for e in wal.replay() if e["event"] == "RECALL_ISSUED") == 1)

    # ====================================== 阶段 4：V1 单条核查放行 BA 四册
    print("\n---------- 阶段 4：核查 V1——{b01..b04} 恰 4 册来自 BA（填满 BA 配额） ----------")
    _v1, ch1 = desk.add_verification(
        "V-01", "REG-001", (M1ID, "BA"),
        ["b01", "b02", "b03", "b04"], 4, op_id="VER-V01")
    print(f"[演示] V1 管控变化：自动解除 {ch1['released']}，"
          f"新增受控 {ch1['newly_controlled']}")
    check("V1 接受且自动放行 b01..b04（确定 BA，不在任一已召回袋可能集合）",
          ch1["released"] == ["b01", "b02", "b03", "b04"])
    check("V1 后 BB 召回清单可能集收缩为 b05..b10，确定仍为空",
          desk.recall_view(M1ID, "BB").possible
          == ["b05", "b06", "b07", "b08", "b09", "b10"])
    check("V1 后扣留剩 4 册（b06/b07/b09/b10）",
          sorted(a.barcode for a in desk.detain_list())
          == ["b06", "b07", "b09", "b10"])
    check("V1 后待联系只剩 b05 陈默、b08 周雨；b01 借阅事实保留但不再待联系",
          sorted((a.barcode, a.borrower) for a in desk.contact_list())
          == [("b05", "读者-陈默"), ("b08", "读者-周雨")]
          and desk.open_loans["b01"].reader_id == "读者-林小夏")

    # ====================================== 阶段 5：重叠核查联合 + 矛盾拒绝
    print("\n---------- 阶段 5：重叠核查 V2/V3 联合推导，矛盾 VX 整笔拒绝，V4 收口 ----------")
    desk.add_verification(
        "V-02", "REG-001", (M1ID, "BB"),
        ["b05", "b06", "b07", "b08"], 2)
    desk.add_verification(
        "V-03", "REG-001", (M1ID, "BB"),
        ["b07", "b08", "b09", "b10"], 2)
    print("[演示] V2 组={b05,b06,b07,b08} BB=2；V3 组={b07,b08,b09,b10} BB=2；"
          "重叠 {b07,b08}。两条联合 + BB 配额 3 可推出："
          "(b05,b06)、(b07,b08)、(b09,b10) 每对恰有 1 册在 BB。")
    check("V2+V3 后六册仍两两可能（尚无单册确定）",
          desk.recall_view(M1ID, "BB").possible
          == ["b05", "b06", "b07", "b08", "b09", "b10"]
          and desk.recall_view(M1ID, "BB").definite == [])

    ctrl_before_vx = {a.barcode for a in desk.affected_books()
                       if a.status != "FREE"}
    try:
        desk.add_verification(
            "V-X", "REG-001", (M1ID, "BB"),
            ["b05", "b09", "b10"], 0)
        check("矛盾核查 V-X 被整笔拒绝", False, "竟然接受了")
    except VerificationContradiction as exc:
        check("矛盾核查 V-X 被整笔拒绝（与重叠资料+配额不可同时成立）",
              "V-X" in str(exc) or "矛盾" in str(exc), str(exc)[:120])
    check("V-X 不落事件、不进记录集",
          "V-X" not in desk.verifications
          and not any(e.get("record_id") == "V-X" for e in wal.replay()))
    ctrl_after_vx = {a.barcode for a in desk.affected_books()
                     if a.status != "FREE"}
    check("矛盾拒绝后原有管控继续有效（受控集合仍是 b05..b10）",
          ctrl_before_vx == ctrl_after_vx ==
          {"b05", "b06", "b07", "b08", "b09", "b10"})

    _v4, ch4 = desk.add_verification(
        "V-04", "REG-001", (M1ID, "BB"),
        ["b05", "b06", "b07"], 1)
    print(f"[演示] V4 变化：{ch4}")
    view_final = desk.recall_view(M1ID, "BB")
    print(desk.recall_list_text(view_final))
    check("重叠资料联合 V4 后 b08 确定来自召回袋 BB",
          view_final.definite == ["b08"], str(view_final.definite))
    check("b05/b06/b09/b10 仍有可能来自 BB（成对各一）",
          view_final.possible == ["b05", "b06", "b09", "b10"],
          str(view_final.possible))
    check("b07 被证据排除出所有已召回袋 → 自动解除（可能袋仅 BC）",
          desk.control_state("b07")["controlled"] is False
          and desk.control_state("b07")["possible_bag_indices"] == [2])
    check("b01..b04 保持解除（确定 BA）",
          all(not desk.control_state(b)["controlled"]
              for b in ("b01", "b02", "b03", "b04")))
    print("\n" + desk.board_text())

    # ====================================== 阶段 6：归还后清单变化
    print("\n---------- 阶段 6：归还照常办理，清单随归还变化 ----------")
    ret1 = desk.return_book("b01", op_id="RET-B01-LIN")
    check("林小夏归还已排除召回的 b01：正常回馆、不受控",
          ret1["still_controlled"] is False)
    ret5 = desk.return_book("b05", op_id="RET-B05-CHEN")
    check("陈默归还仍可能召回的 b05：归还照常但仍受控",
          ret5["still_controlled"] is True)
    check("b05 归还后由「待联系」转入「扣留」",
          any(a.barcode == "b05" and a.status == "DETAIN"
              for a in desk.affected_books())
          and not any(a.barcode == "b05" for a in desk.contact_list()))
    desk.return_book("b08", op_id="RET-B08-ZHOU")
    check("周雨归还确定召回的 b08：转入扣留且带 forced_recall 标记",
          any(a.barcode == "b08" and a.status == "DETAIN"
              and a.forced_recall for a in desk.affected_books()))
    check("待联系清单清零（三笔在借召回书均已归还/排除）",
          desk.contact_list() == [])
    check("归还后扣留清单 = b05,b06,b08,b09,b10（b08 确定，其余可能）",
          sorted(a.barcode for a in desk.detain_list())
          == ["b05", "b06", "b08", "b09", "b10"])
    expect_reject("归还后再借仍可能召回的 b05 被拦",
                  lambda: desk.loan_book("b05", "读者-新"), LoanBlocked)
    expect_reject("归还后再借确定召回的 b08 被拦",
                  lambda: desk.loan_book("b08", "读者-新"), LoanBlocked)
    loan_b07 = desk.loan_book("b07", "读者-吴迪", op_id="LOAN-B07-WU")
    loan_b01 = desk.loan_book("b01", "读者-孙可", op_id="LOAN-B01-SUN")
    check("新核查放行的 b07 可借出给吴迪",
          loan_b07["reader_id"] == "读者-吴迪" and not loan_b07["replayed"])
    check("已归还且放行的 b01 可重新借出给孙可（原借阅事实链保留）",
          loan_b01["reader_id"] == "读者-孙可")
    print("[演示] 归还+重新借出后的看板：")
    print(desk.board_text())

    # ====================================== 阶段 7：召回早于开袋登记（M2/BX）
    print("\n---------- 阶段 7：M2/BX 召回早于开袋登记，登记后视图翻转 ----------")
    desk.import_seal_manifest(m2, op_id="IMP-M2")
    desk.recall_bag(m2.manifest_id, "BX", reason="另一批次召回（模拟）",
                    op_id="RECALL-BX-1")
    early = desk.recall_view(m2.manifest_id, "BX")
    print(desk.recall_list_text(early))
    check("M2/BX 召回时袋尚未登记 → 视图 UNREGISTERED",
          early.status == "UNREGISTERED" and early.registered is False)
    desk.open_registration(
        "REG-002", "A", [(m2.manifest_id, "BX")], [2], ["x01", "x02"],
        op_id="OPEN-REG-002")
    late = desk.recall_view(m2.manifest_id, "BX")
    print(desk.recall_list_text(late))
    check("REG-002 后同一召回转为 REGISTERED：x01/x02 确定来自 BX",
          late.status == "REGISTERED" and late.definite == ["x01", "x02"]
          and late.possible == [])

    # 主 WAL 顺序审计（包含全部成功/拒绝/归还决策）
    report_main = audit_wal(wal)
    check("主流程 WAL 逐条决策与处理顺序审计一致",
          report_main["ok"], str(report_main["errors"][:3]))

    # ====================================== 阶段 8：真并发借出 × 召回 × 核查
    print("\n---------- 阶段 8：6 线程并发（4 笔借出 + 召回 RB + 核查 VR） ----------")
    race_wal = DurableLog("RACE", RACE_ROOT)
    race = RecallDesk(race_wal, echo=False)
    race.register_manifest("M-RACE", [("A", ["RA", "RB"])])
    race.open_registration("REG-RACE", "A",
                           [("M-RACE", "RA"), ("M-RACE", "RB")],
                           [2, 2], ["r01", "r02", "r03", "r04"])
    barrier = threading.Barrier(6)
    outcomes: list[tuple[str, str, str]] = []
    olock = threading.Lock()

    def race_loan(bc: str, reader: str) -> None:
        barrier.wait()
        try:
            r = race.loan_book(bc, reader)
            with olock:
                outcomes.append((bc, "LOAN_OK", f"seq={r['wal_seq']}"))
        except LoanBlocked:
            with olock:
                outcomes.append((bc, "LOAN_BLOCKED", "recall-control"))
        except AlreadyLoaned:
            with olock:
                outcomes.append((bc, "LOAN_DUP", "already-open"))

    def race_recall() -> None:
        barrier.wait()
        race.recall_bag("M-RACE", "RB", reason="并发召回")
        with olock:
            outcomes.append(("RB", "RECALL", "issued"))

    def race_verify() -> None:
        barrier.wait()
        try:
            race.add_verification("V-RACE", "REG-RACE", ("M-RACE", "RA"),
                                   ["r01", "r02"], 2)
            with olock:
                outcomes.append(("V-RACE", "VERIFY_OK", "RA={r01,r02}"))
        except VerificationContradiction:
            with olock:
                outcomes.append(("V-RACE", "VERIFY_CONTRA", "unexpected"))

    threads = [threading.Thread(target=race_loan, args=(f"r0{i}", f"读者-T{i}"))
               for i in range(1, 5)]
    threads += [threading.Thread(target=race_recall),
                threading.Thread(target=race_verify)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)
    check("并发 6 线程全部结束无卡死", all(not t.is_alive() for t in threads))
    print("[演示] 并发命令在服务台锁 + WAL 序号下的实际处理结果（顺序由 WAL 决定）：")
    for bc, kind, extra in sorted(outcomes, key=lambda x: x[0]):
        print(f"    {bc:7s} {kind:16s} {extra}")
    report_race = audit_wal(race_wal)
    check("并发 WAL 前缀审计：每条借出/拒绝都符合其处理顺序下的管控状态",
          report_race["ok"], str(report_race["errors"][:3]))
    for c in report_race["checks"]:
        print(f"    审计 seq={c['seq']:<3} {c['kind']:<12} {c.get('barcode')} "
              f"{c.get('reason', c.get('reader', ''))} ok={c['ok']}")
    issued = [e for e in race_wal.replay() if e["event"] == "LOAN_ISSUED"]
    check("并发下每册至多一笔借出（无重复未还借阅）",
          len({e["barcode"] for e in issued}) == len(issued))
    race_wal.close()

    # ====================================== 阶段 9：重启恢复 + CLI 入口
    print("\n---------- 阶段 9：召回服务进程重启，重放 WAL 恢复全部状态 ----------")
    wal.close()
    wal2 = DurableLog("RECALL", DATA)
    desk2 = RecallDesk(wal2, echo=False)
    check("重启恢复 2 份封车清单（M1/M2）",
          set(desk2.manifests) == {M1ID, m2.manifest_id})
    check("重启恢复 2 次登记、4 条接受核查（V-X 不存在）、2 条召回",
          set(desk2.registrations) == {"REG-001", "REG-002"}
          and set(desk2.verifications) == {"V-01", "V-02", "V-03", "V-04"}
          and set(desk2.recalls) == {(M1ID, "BB"), (m2.manifest_id, "BX")})
    check("重启恢复未还借阅：b07→吴迪、b01→孙可（其余均已归还）",
          dict((b, l.reader_id) for b, l in desk2.open_loans.items())
          == {"b07": "读者-吴迪", "b01": "读者-孙可"},
          str(desk2.open_loans))
    vv_re = desk2.recall_view(M1ID, "BB")
    check("重启后推断结论完整恢复（b08 确定；b05/06/09/10 可能；b07 放行）",
          vv_re.definite == ["b08"]
          and vv_re.possible == ["b05", "b06", "b09", "b10"]
          and desk2.control_state("b07")["controlled"] is False)
    replay_op = desk2.loan_book("b01", "读者-孙可", op_id="LOAN-B01-SUN")
    check("跨重启重送同一借出 op_id 幂等（不新增借阅）",
          replay_op["replayed"] and desk2.open_loans["b01"].reader_id == "读者-孙可")
    rep_restart = audit_wal(wal2)
    check("重启重放后顺序审计仍全部一致", rep_restart["ok"],
          str(rep_restart["errors"][:3]))
    wal2.close()
    load_wal.close()

    print("\n---------- 阶段 10：本地命令行入口 recall_cli.py 读同一 WAL ----------")
    cli = os.path.join(HERE, "recall_cli.py")
    p_board = subprocess.run(
        [sys.executable, "-I", cli, "--root", DATA, "board"],
        capture_output=True, text=True, timeout=60)
    check("CLI `board` 退出 0 且输出最终看板（含 b08 确定、x01/x02）",
          p_board.returncode == 0 and "b08" in p_board.stdout
          and "x01" in p_board.stdout and "到馆召回管控看板" in p_board.stdout,
          p_board.stderr[-200:])
    p_audit = subprocess.run(
        [sys.executable, "-I", cli, "--root", DATA, "audit"],
        capture_output=True, text=True, timeout=60)
    check("CLI `audit` 报告 ok=true（本地可调用入口可用）",
          p_audit.returncode == 0 and '"ok": true' in p_audit.stdout,
          p_audit.stdout[-200:] + p_audit.stderr[-200:])
    if p_board.returncode == 0:
        print(p_board.stdout)

    # ====================================== 汇总
    print("\n" + "=" * 80)
    width = max(len(n) for n, _ok, _d in checks)
    passed = 0
    for name, ok, detail in checks:
        print(f"[{'PASS' if ok else 'FAIL'}] {name.ljust(width)}"
              + (f"  {detail}" if detail and not ok else ""))
        passed += ok
    print(f"\n{passed}/{len(checks)} 项验收通过")
    print("\n召回 WAL 事件计数（data_recall/RECALL/wal.jsonl）：")
    counts: dict[str, int] = {}
    for e in DurableLog("RECALL", DATA).replay():
        counts[e["event"]] = counts.get(e["event"], 0) + 1
    print(f"  {dict(sorted(counts.items()))}")
    print("上游产物：data_recall/upstream/LOADING/wal.jsonl（封车清单 M1/M2）、"
          "data_recall/upstream/sort/<节点>/wal.jsonl（原分拣流程）")
    print("并发审计：data_recall/race/RACE/wal.jsonl")
    print("=" * 80)
    return 0 if passed == len(checks) else 1


if __name__ == "__main__":
    sys.exit(run())
