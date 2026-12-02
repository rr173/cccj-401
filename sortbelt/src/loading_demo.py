"""可复跑示例：排车 → 中途扫码装车 → 卸货顺序堵单 → 实物卸袋 → 重排 → 装齐封车。

本示例**保留并复用原分拣流程**（``network.Sim/Network``、``nodes.Scanner/
Switch/Endpoint``、``main.MainStation`` 的事件溯源与成功落架提交）：演示用的
5 个运输袋先经扫码点 M → 转辙口 S1 → 三个分拣端点落到对应分馆架，主台为
每袋提交唯一 ``SORTED`` 结果；装车台（``loading.LoadingYard``）只在订单
全部袋都有成功落架结果后才把订单纳入排车。

故事线（数据是刻意设计的，用来逼出「有空位却因卸货顺序无法接单」）
================================================================
车辆 T-01 依次停靠 A(甲馆) → B(乙馆) → C(丙馆)，限重 100，
货道 L1 容量 3、L2 容量 2；另有 T-02 只停 A→B（C 馆订单只能用 T-01）。

订单（优先级数值越小越高）：
  O-101 P1 → A 馆，袋 a1(10kg)、a2(10kg) 必须同车
  O-102 P2 → B 馆，袋 b1(20kg)
  O-103 P3 → C 馆，袋 c1(30kg)
  O-104 P4 → C 馆，袋 c2(5kg)        ← 其袋最后才落架

rev1 排车（O-104 尚未落架，不具备条件）的确定性装车单：
  T-01/L1 里→外装袋顺序 c1(C) → b1(B) → a1(A)   （先装远站、后装近站）
  T-01/L2 里→外装袋顺序 a2(A)
班组按单装好 c1、b1、a1、a2（L1 装满；L2 只装了 a2，剩 1 个位）。

O-104 的 c2 落架后 rev2 重排：T-01 还有 1 个空位、实重 70/100 有余量，
但 L2 最外侧是先停靠 A 馆的 a2（停靠序号 0），C 馆（第 3 停，序号 2）的
c2 若装进 L2 空余位就会被 a2 挡在里面，到站取不出 a2 之外……准确说是
c2 压在 a2 外侧会挡住 A 馆卸货；L1 已满 → O-104 因 LIFO 卸货顺序冲突
等待下一次排车。

值班员扫码卸下 L2 最外侧的 a2（实物回场）→ 自动 rev3 重排：
  L2 变为 里→外 c2(C) → a2(A)，远站 c2 先装在里、A 馆 a2 后装在外。
封车尝试因 O-101 还差 a2 被拒；按 rev3 装齐 c2、a2 后封车成功，
封车清单按停车次序列出 A: a1@L1,a2@L2 / B: b1@L1 / C: c1@L1,c2@L2。

期间验证：操作编号重送幂等（进程内 + 装车台重启后）、错误扫码被拒、
装车台 WAL 冷启动恢复进度/有效装车单/封车清单、封存车辆退出后续排车。

运行
====
    cd src
    python3 -I loading_demo.py
每次运行先清空 ../data_loading（分拣节点 WAL 与装车台 WAL 都在其下），
因此可反复复跑；与原 scenario 使用的 ../data 完全隔离。
"""
from __future__ import annotations

import os
import shutil
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from loading import (
    LoadingError, LoadingYard, SealRejected,
)
from main import MainStation
from network import Network, Sim
from nodes import Bag, Endpoint, Scanner, Switch
from storage import DurableLog

HERE = os.path.dirname(os.path.abspath(__file__))
PROJECT = os.path.dirname(HERE)
ROOT = os.path.join(PROJECT, "data_loading")
SORT_ROOT = os.path.join(ROOT, "sort")

BRANCH_SHELF = {"A": "SHELF_A", "B": "SHELF_B", "C": "SHELF_C"}
BRANCH_DIR = {"A": "DIR_A", "B": "DIR_B", "C": "DIR_C"}
BRANCH_EP = {"A": "EA", "B": "EB", "C": "EC"}

ORDERS = [
    # order_id, priority, branch, bags, weights
    ("O-101", 1, "A", ["a1", "a2"], {"a1": 10, "a2": 10}),
    ("O-102", 2, "B", ["b1"], {"b1": 20}),
    ("O-103", 3, "C", ["c1"], {"c1": 30}),
    ("O-104", 4, "C", ["c2"], {"c2": 5}),
]
BATCH1 = [("a1", "A", 1), ("a2", "A", 2), ("b1", "B", 3), ("c1", "C", 4)]


# ------------------------------------------------------- 原分拣流程世界
def build_sort_world() -> tuple:
    sim = Sim()
    net = Network(sim)
    wals = {nid: DurableLog(nid, SORT_ROOT)
            for nid in ("MAIN", "M", "S1", "EA", "EB", "EC")}
    M = Scanner("M", sim, net, wals["M"], None)
    S1 = Switch("S1", sim, net, wals["S1"], None)
    EA = Endpoint("EA", BRANCH_SHELF["A"], sim, net, wals["EA"], None)
    EB = Endpoint("EB", BRANCH_SHELF["B"], sim, net, wals["EB"], None)
    EC = Endpoint("EC", BRANCH_SHELF["C"], sim, net, wals["EC"], None)
    main = MainStation(sim, net, wals["MAIN"],
                       switches={"S1": S1},
                       scanners={"M": M},
                       endpoints={"EA": EA, "EB": EB, "EC": EC})
    for n in (M, S1, EA, EB, EC):
        n.main = main
    eps = {"EA": EA, "EB": EB, "EC": EC}

    # 世代1路由：演示袋全部有路由（c2 虽然后面才喂，但路由表先装好无妨）
    routes = {}
    for oid, _p, br, bags, _w in ORDERS:
        for b in bags:
            routes[b] = BRANCH_DIR[br]
    main.push_routes("S1", 1, routes, fence_old=False)
    for oid, _p, br, bags, _w in ORDERS:
        for b in bags:
            main.dispatch(b, BRANCH_SHELF[br], "S1", BRANCH_DIR[br], epoch=1)

    def feed(bag_id: str, branch: str, delay: int) -> None:
        """把一个物理袋喂入原分拣带：M 扫码 -> S1 转辙 -> 分馆架端点落架。"""
        shelf = BRANCH_SHELF[branch]
        ep = eps[BRANCH_EP[branch]]

        def at_endpoint(direction):
            target = {"DIR_A": EA, "DIR_B": EB, "DIR_C": EC}[direction]
            sim.schedule(1, lambda: target.on_bag(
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


# ------------------------------------------------------- 验收框架
def run() -> int:
    shutil.rmtree(ROOT, ignore_errors=True)
    os.makedirs(ROOT, exist_ok=True)
    print("=" * 78)
    print("图书分拣带 · 排车与封车可复跑模拟示例（全部逻辑模拟，不接设备）")
    print(f"持久化根目录：{ROOT}（每次运行清空重建）")
    print("=" * 78)

    checks: list[tuple[str, bool, str]] = []

    def check(name: str, cond: bool, detail: str = "") -> None:
        checks.append((name, bool(cond), detail))
        print(f"[验收] {'PASS' if cond else 'FAIL'} — {name}"
              + (f"：{detail}" if detail and not cond else ""))

    sim, main, sort_wals, feed = build_sort_world()
    landed = landed_provider(main)

    # ---- 第一批袋（O-101/102/103）走原分拣流程落架 --------------------
    print("\n---------- 阶段 0：保留原分拣流程，第一批袋落架到分馆架 ----------")
    for b, br, delay in BATCH1:
        feed(b, br, delay)
    sim.run(until=9)
    for b, br, _d in BATCH1:
        check(f"{b} 经原分拣带在主台有唯一 SORTED 结果（{br}馆架）",
              landed(b), str(main.bags.get(b, {}).get("result")))
    check("c2 此刻尚未落架（O-104 不具备排车条件）", not landed("c2"))

    # ---- 建装车台并登记车辆/订单 -------------------------------------
    load_wal = DurableLog("LOADING", ROOT)
    yard = LoadingYard(load_wal, landed=landed)
    yard.register_truck("T-01", ["A", "B", "C"],
                         [("L1", 3), ("L2", 2)], weight_limit=100)
    yard.register_truck("T-02", ["A", "B"], [("L3", 4)], weight_limit=200)
    for oid, prio, br, bags, weights in ORDERS:
        yard.register_order(oid, prio, br, bags, weights)

    # ---- rev1 首次排车 -------------------------------------------------
    print("\n---------- 阶段 1：第一次排车（O-104 未落架，不参与） ----------")
    plan1 = yard.plan()
    print(yard.sheet_text(plan1))
    check("rev1 按优先级纳入 O-101>O-102>O-103",
          plan1.accepted == ["O-101", "O-102", "O-103"], str(plan1.accepted))
    check("O-104 因 c2 未全部落架而不在本轮处理序列",
          "O-104" not in plan1.greedy_order
          and any(o.order_id == "O-104" for o, _m in yard.not_ready_orders()))
    check("rev1 确定性排布 T-01/L1 里→外=[c1,b1,a1]（远站先装）",
          plan1.sequences["T-01"]["L1"] == ["c1", "b1", "a1"],
          str(plan1.sequences["T-01"].get("L1")))
    check("rev1 排布 T-01/L2=[a2]",
          plan1.sequences["T-01"]["L2"] == ["a2"],
          str(plan1.sequences["T-01"].get("L2")))
    check("T-02 本轮无单（C 馆单只能用 T-01）",
          not plan1.sequences.get("T-02"))

    # ---- 按装车单扫码装车（装到一半）----------------------------------
    print("\n---------- 阶段 2：值班员按 rev1 扫码装车（4 袋） ----------")

    def scan_load(op: str, bag: str, exp_tid: str, exp_lid: str) -> dict:
        loc = yard.current_plan.locate(bag)
        assert loc is not None, f"{bag} 不在当前装车单"
        tid, lid, _idx = loc
        check(f"扫码 {bag} 的装车单指定位置={exp_tid}/{exp_lid}",
              (tid, lid) == (exp_tid, exp_lid), f"实际 {tid}/{lid}")
        receipt = yard.load_bag(op, tid, lid, bag)
        check(f"装车 {bag} 成功并放到 {tid}/{lid} 最外侧（op={op}）",
              not receipt["replayed"] and yard.stacks[tid][lid][-1] == bag)
        return receipt

    scan_load("LOAD-001", "c1", "T-01", "L1")
    scan_load("LOAD-002", "b1", "T-01", "L1")
    scan_load("LOAD-003", "a1", "T-01", "L1")
    scan_load("LOAD-004", "a2", "T-01", "L2")

    # 同一操作编号重送：幂等，不重复改变实物
    retry = yard.load_bag("LOAD-001", "T-01", "L1", "c1")
    check("装车操作 LOAD-001 同编号重送幂等（replayed=True，栈不变）",
          retry["replayed"] and yard.stacks["T-01"]["L1"] == ["c1", "b1", "a1"])
    n_load_events = sum(1 for e in load_wal.replay()
                        if e["event"] == "BAG_LOADED" and e.get("op_id") == "LOAD-001")
    check("WAL 中 LOAD-001 只产生一条 BAG_LOADED", n_load_events == 1,
          f"count={n_load_events}")

    # 错误扫码必须被拒且不留痕
    for label, fn in [
        ("扫错货道（c1 应在 L1 却扫 L2）",
         lambda: yard.load_bag("NEG-LANE", "T-01", "L2", "c1")),
        ("卸非最外侧袋（L1 最外侧是 a1）",
         lambda: yard.unload_bag("NEG-OUTER", "T-01", "L1", "c1")),
        ("扫不在装车单上的袋 ZZZ",
         lambda: yard.load_bag("NEG-UNKNOWN", "T-01", "L1", "ZZZ")),
    ]:
        try:
            fn()
            check(label + " 被拒绝", False, "未抛异常")
        except LoadingError as exc:
            check(label + " 被拒绝", True, str(exc)[:80])
    check("错误扫码后实物进度不变（L1=[c1,b1,a1], L2=[a2]）",
          yard.stacks["T-01"]["L1"] == ["c1", "b1", "a1"]
          and yard.stacks["T-01"]["L2"] == ["a2"])

    # ---- 装车台重启：WAL 冷启动恢复进度与有效装车单 -------------------
    print("\n---------- 阶段 3：装车台进程重启，重放自己的 WAL ----------")
    load_wal.close()
    load_wal = DurableLog("LOADING", ROOT)
    yard = LoadingYard(load_wal, landed=landed)
    check("重启后恢复当前有效装车单 rev1",
          yard.current_plan is not None and yard.current_plan.revision == 1)
    check("重启后恢复实际装卸进度（L1 三袋、L2 一袋）",
          yard.stacks["T-01"]["L1"] == ["c1", "b1", "a1"]
          and yard.stacks["T-01"]["L2"] == ["a2"],
          str(yard.stacks["T-01"]))
    check("重启后恢复操作去重表（LOAD-001..004）",
          all(op in yard.op_index for op in
              ("LOAD-001", "LOAD-002", "LOAD-003", "LOAD-004")))
    cross = yard.load_bag("LOAD-002", "T-01", "L1", "b1")
    check("重启后用旧操作编号重送装车仍幂等（不重复装 b1）",
          cross["replayed"] and yard.stacks["T-01"]["L1"] == ["c1", "b1", "a1"])

    # ---- c2 落架：装到一半重新排车，堵单出现 -------------------------
    print("\n---------- 阶段 4：c2 落架，装到一半重新排车（有空位却堵单） ----------")
    feed("c2", "C", 1)
    sim.run(until=20)
    check("c2 经原分拣带成功落架 C 馆架", landed("c2"),
          str(main.bags.get("c2", {}).get("result")))

    plan2 = yard.plan()
    print(yard.sheet_text(plan2))
    t01 = yard.trucks["T-01"]
    free_slots = sum(l.capacity - len(yard.stacks["T-01"][l.lane_id])
                     for l in t01.lanes)
    weight_now = sum(
        yard.orders[yard.bag_to_order[b]].weights[b]
        for st in yard.stacks["T-01"].values() for b in st)
    print(f"[演示] T-01 此刻：剩余货位 {free_slots} 个，实重 {weight_now}/"
          f"{t01.weight_limit}kg —— 表面有空位、有限重余量。")
    blocked = [w for w in plan2.waiting if w.order_id == "O-104"]
    check("T-01 确有空位（1 个）且重量有余量（70/100）",
          free_slots == 1 and weight_now == 70
          and t01.weight_limit == 100,
          f"free={free_slots}, weight={weight_now}")
    check("O-104 被贪心排车列入等待，原因=LIFO 卸货顺序冲突",
          len(blocked) == 1 and blocked[0].reason_code == "LIFO_ORDER",
          blocked[0].detail if blocked else "O-104 被纳入了？")
    check("堵单机理：L2 唯一空位在最外侧 A 馆袋 a2 之外，C 馆 c2 放入会挡住 A 馆",
          yard.stacks["T-01"]["L2"] == ["a2"]
          and t01.stop_rank("A") == 0 and t01.stop_rank("C") == 2)

    # ---- 实物卸下最外侧 a2 → 自动重新排车 ----------------------------
    print("\n---------- 阶段 5：扫码卸下 L2 最外侧的 a2，卸后自动重排 ----------")
    outer = yard.stacks["T-01"]["L2"][-1]
    check("L2 最外侧袋确为 a2（扫码卸袋只允许最外侧）", outer == "a2", outer)
    ur = yard.unload_bag("UNLOAD-001", "T-01", "L2", "a2")
    check("卸袋成功并自动签发 rev3 新装车单（旧未装指令失效）",
          not ur["replayed"] and ur["plan_revision"] == 3
          and yard.current_plan.revision == 3
          and yard.stacks["T-01"]["L2"] == [])
    ur_retry = yard.unload_bag("UNLOAD-001", "T-01", "L2", "a2")
    check("卸袋操作 UNLOAD-001 同编号重送幂等（a2 不会被卸两次/状态不变）",
          ur_retry["replayed"] and yard.stacks["T-01"]["L2"] == [])
    n_unload = sum(1 for e in load_wal.replay()
                   if e["event"] == "BAG_UNLOADED" and e.get("op_id") == "UNLOAD-001")
    check("WAL 中 UNLOAD-001 只产生一条 BAG_UNLOADED", n_unload == 1,
          f"count={n_unload}")
    print(yard.sheet_text(yard.current_plan))
    print(yard.delivery_sheet_text())
    planned_stops = yard.planned_stop_order(yard.current_plan)["T-01"]
    check("rev3 装车单自带按停靠顺序卸货视图（A=[a1,a2] B=[b1] C=[c1,c2]）",
          [list(d.bags) for d in planned_stops]
          == [["a1", "a2"], ["b1"], ["c1", "c2"]]
          and [list(d.orders) for d in planned_stops]
          == [["O-101"], ["O-102"], ["O-103", "O-104"]],
          str([(d.branch, d.bags) for d in planned_stops]))
    check("rev3 把 c2 排在 L2 里侧、a2 排在 L2 最外侧（[c2,a2]）",
          yard.current_plan.sequences["T-01"]["L2"] == ["c2", "a2"],
          str(yard.current_plan.sequences["T-01"].get("L2")))
    check("已装入的 L1 锚点原样保留（车/货道/位置/重量不变）",
          yard.stacks["T-01"]["L1"] == ["c1", "b1", "a1"]
          and yard.current_plan.sequences["T-01"]["L1"] == ["c1", "b1", "a1"])
    check("O-101 仍有 a1 在车上，故其余下袋（含卸下的 a2）只能回 T-01",
          yard.current_plan.locate("a2")[:2] == ("T-01", "L2")
          and yard.current_plan.locate("a1")[:2] == ("T-01", "L1"))

    # ---- 封车校验：未装齐必须拒绝 -------------------------------------
    print("\n---------- 阶段 6：封车实物校验（先演示拒绝） ----------")
    try:
        yard.seal_truck("SEAL-TRY-001", "T-01")
        check("O-101 未装齐时封车被拒绝", False, "封车竟成功")
    except SealRejected as exc:
        check("O-101 未装齐时封车被拒绝（指明缺 a2）",
              "O-101" in str(exc) and "a2" in str(exc), str(exc)[:160])
    check("被拒封车不落事件、不占操作编号、车辆未封存",
          "SEAL-TRY-001" not in yard.op_index
          and "T-01" not in yard.sealed_trucks
          and not any(e["event"] == "TRUCK_SEALED"
                      for e in load_wal.replay()))

    # ---- 按 rev3 装齐剩余袋并封车 -------------------------------------
    print("\n---------- 阶段 7：按 rev3 装齐 c2、a2，成功封车 ----------")
    for op, bag in (("LOAD-005", "c2"), ("LOAD-006", "a2")):
        loc = yard.current_plan.locate(bag)
        receipt = yard.load_bag(op, loc[0], loc[1], bag)
        check(f"按 rev3 装车 {bag} -> {loc[0]}/{loc[1]} 最外侧（op={op}）",
              not receipt["replayed"])
    final_retry = yard.load_bag("LOAD-006", "T-01", "L2", "a2")  # 同编号重送
    check("LOAD-006 重送幂等（L2 仍为 [c2,a2]，a2 只装一次）",
          final_retry["replayed"]
          and yard.stacks["T-01"]["L2"] == ["c2", "a2"])

    manifest = yard.seal_truck("SEAL-001", "T-01")
    print(yard.manifest_text(manifest))
    check("封车清单车号/操作号正确",
          manifest.truck_id == "T-01" and manifest.op_id == "SEAL-001")
    check("实装 5 袋、4 单、总重 75kg",
          len(manifest.bags) == 5 and len(manifest.order_ids) == 4
          and manifest.weight == 75,
          f"bags={manifest.bags} orders={manifest.order_ids} weight={manifest.weight}")
    stop_bags = [list(d.bags) for d in manifest.stops_detail]
    stop_orders = [list(d.orders) for d in manifest.stops_detail]
    check("封车清单按停车次序列出实装袋：A=[a1,a2] B=[b1] C=[c1,c2]",
          stop_bags == [["a1", "a2"], ["b1"], ["c1", "c2"]], str(stop_bags))
    check("封车清单按停车次序列出订单：A=O-101 B=O-102 C=O-103,O-104",
          stop_orders == [["O-101"], ["O-102"], ["O-103", "O-104"]],
          str(stop_orders))
    check("封存货道排列与实物一致：L1=[c1,b1,a1] L2=[c2,a2]",
          manifest.lane_final == {"L1": ["c1", "b1", "a1"],
                                   "L2": ["c2", "a2"]})
    sealed_retry = yard.seal_truck("SEAL-001", "T-01")
    check("封车操作 SEAL-001 同编号重送返回同一清单（不重复封车）",
          sealed_retry.manifest_id == manifest.manifest_id
          and sum(1 for e in load_wal.replay()
                  if e["event"] == "TRUCK_SEALED") == 1)
    try:
        yard.unload_bag("AFTER-SEAL", "T-01", "L2", "a2")
        check("封车后再卸袋被拒绝（车已退出）", False)
    except LoadingError:
        check("封车后再卸袋被拒绝（车已退出）", True)

    # ---- 最终重启：封车清单/进度/有效单全部保留 ------------------------
    print("\n---------- 阶段 8：装车台再次重启，核对持久化恢复 ----------")
    load_wal.close()
    load_wal = DurableLog("LOADING", ROOT)
    yard2 = LoadingYard(load_wal, landed=landed)
    check("重启后 revision=3、有效装车单为 rev3",
          yard2.revision == 3 and yard2.current_plan.revision == 3)
    check("重启后实物进度保留（两车货道栈）",
          yard2.stacks["T-01"]["L1"] == ["c1", "b1", "a1"]
          and yard2.stacks["T-01"]["L2"] == ["c2", "a2"]
          and yard2.stacks["T-02"]["L3"] == [])
    check("重启后已签发封车清单保留且只有一份",
          len(yard2.seals) == 1
          and yard2.seals[0].manifest_id == manifest.manifest_id
          and [list(d.bags) for d in yard2.seals[0].stops_detail]
          == [["a1", "a2"], ["b1"], ["c1", "c2"]])
    check("重启后全部操作编号去重键保留",
          all(op in yard2.op_index for op in
              ("LOAD-001", "LOAD-002", "LOAD-003", "LOAD-004",
               "LOAD-005", "LOAD-006", "UNLOAD-001", "SEAL-001")))
    cross_seal = yard2.seal_truck("SEAL-001", "T-01")
    check("跨重启重送封车编号仍幂等（TRUCK_SEALED 仅 1 条）",
          cross_seal.manifest_id == manifest.manifest_id
          and sum(1 for e in load_wal.replay()
                  if e["event"] == "TRUCK_SEALED") == 1)
    # 封存车与订单退出后续排车：再排一次应无未交付可排订单
    plan_after = yard2.plan()
    check("封车交付后再排车：4 单均已交付，无纳入订单，T-01 不再出现",
          plan_after.accepted == [] and plan_after.greedy_order == []
          and "T-01" not in plan_after.sequences)

    # 原分拣流程的主台 WAL 也保留了 5 袋唯一成功落架结果
    main_results = [e for e in sort_wals["MAIN"].replay()
                    if e["event"] == "RESULT" and e["outcome"] == "SORTED"]
    check("原分拣主台 WAL 保留 5 袋 SORTED 落架提交（分拣流程未被破坏）",
          {e["bag_id"] for e in main_results} ==
          {"a1", "a2", "b1", "c1", "c2"},
          str(sorted(e["bag_id"] for e in main_results)))

    # ---- 汇总 ----------------------------------------------------------
    print("\n" + "=" * 78)
    width = max(len(n) for n, _ok, _d in checks)
    passed = 0
    for name, ok, detail in checks:
        print(f"[{'PASS' if ok else 'FAIL'}] {name.ljust(width)}"
              + (f"  {detail}" if detail and not ok else ""))
        passed += ok
    print(f"\n{passed}/{len(checks)} 项验收通过")
    print("\n持久化事件计数：")
    for node, w in (("LOADING", load_wal),):
        counts: dict[str, int] = {}
        for e in w.replay():
            counts[e["event"]] = counts.get(e["event"], 0) + 1
        print(f"  data_loading/{node}/wal.jsonl: {dict(sorted(counts.items()))}")
    for nid, w in sort_wals.items():
        print(f"  data_loading/sort/{nid}/wal.jsonl: {w.line_count()} 条")
    print("=" * 78)
    return 0 if passed == len(checks) else 1


if __name__ == "__main__":
    sys.exit(run())
