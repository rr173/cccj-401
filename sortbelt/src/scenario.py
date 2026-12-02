"""端到端场景与验收（逻辑滚轴刻度，无实际硬件）。

拓扑
====
  喂包口 -> M(扫码点) -> S1(转辙口) --DIR_A--> EA(端点/架A1，旧支带)
                                   +-DIR_B--> EB(端点/架B1，新支带)
  喂包口 -> Mc(扫码点)-> Sc(转辙口) --DIR_C--> EC(端点/架C1，无关支带)

时间线（tick 即逻辑刻度）
=========================
  t1  B1、B3 进入 A 支带；t2 B4；t3 B2；t4 B5（长供袋段，t10 才到 M）
  t4  B1/B3 实际通过 S1；t5 B4 实际通过 S1（旧指令 DIR_A）
  t5  EA 完成 B1/B3 分拣
  t6  ★ 支带故障：断网分区 {M,S1,EA}，M 本地全扣，B2 被扣在 M；
      EA 对 B4 的分拣已落盘；B4 通过 S1 的报告、EA 回执在网络中被丢弃
  t7  EA 崩溃（进程死亡，WAL 文件保留）
  t7  B6 从无关的 C 支带进入（主台侧全程可达，t11 正常落架 C1）
  t9  网络恢复：S1/M 重放 WAL；恢复瞬间证据未到，回执仍只表达不确定性
  t10 迟到的 B4 通过报告到达主台 -> B4 凭证据进入 confirmed；B2 扣住
      证据到达；B5 到 M 被本地全扣
  t11 主台凭持久扣住证据为 B2 安装世代2新路（fence_old）；EB 授权抬升；
      EA 仍崩溃，EpochFence 进持久 outbox 等待重发
  t13 B2 持世代2令牌通过 S1 -> EB；B5 无新令牌放行
  t14 B2 在 EB 关联架 B1；B5 持旧世代1令牌被 S1 栅栏拒绝，拨人工支线；
      EA 重启重放，B1/B3/B4 分拣报告迟到补发，主台各只提交一次
  t15 最终回执；X9 持越权旧令牌直送 EB -> 持久拒绝；t17 再送验证永久性
  t19 写一次不变量攻击被拒绝（一个袋不可能出现第二个有效分拣结果）
"""
from __future__ import annotations

import os
import sys

# -I 隔离模式不自动加入脚本目录，这里显式加入（目录内均为本项目自有模块）
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from main import CONFIRMED, HELD, MANUAL, POSSIBLE, MainStation
from network import Network, Sim, SortReport
from nodes import Bag, Endpoint, Scanner, Switch
from storage import DurableLog, InvariantViolation

DATA = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                    "data")
OLD_BRANCH = {"S1", "M", "EA"}


def build_world():
    sim = Sim()
    net = Network(sim)
    wals = {nid: DurableLog(nid, DATA)
            for nid in ("MAIN", "M", "S1", "EA", "EB", "Mc", "Sc", "EC")}

    M = Scanner("M", sim, net, wals["M"], None)
    Mc = Scanner("Mc", sim, net, wals["Mc"], None)
    S1 = Switch("S1", sim, net, wals["S1"], None)
    Sc = Switch("Sc", sim, net, wals["Sc"], None)
    EA = Endpoint("EA", "A1", sim, net, wals["EA"], None)
    EB = Endpoint("EB", "B1", sim, net, wals["EB"], None)
    EC = Endpoint("EC", "C1", sim, net, wals["EC"], None)
    main = MainStation(sim, net, wals["MAIN"],
                       switches={"S1": S1, "Sc": Sc},
                       scanners={"M": M, "Mc": Mc},
                       endpoints={"EA": EA, "EB": EB, "EC": EC})
    for n in (M, Mc, S1, Sc, EA, EB, EC):
        n.main = main

    # 物理带面（不经过控制网络）
    def go(target, bag, delay, arrive):
        sim.schedule(delay, lambda: arrive())

    def to_scanner(scanner, bag, delay):
        go(scanner, bag, delay,
           lambda: scanner.on_bag(bag, lambda: to_switch(
               S1 if scanner is M else Sc, bag, 1)))

    def to_switch(sw, bag, delay):
        def onward(direction):
            if direction is None:
                sim.log(f"[物理] {bag.bag_id} 拨入人工支线，不进入任何支带")
                return
            ep = {"S1": {"DIR_A": EA, "DIR_B": EB},
                  "Sc": {"DIR_C": EC}}[sw.node_id][direction]
            go(ep, bag, 1, lambda: ep.on_bag(bag, lambda shelf: sim.log(
                f"[物理] {bag.bag_id} 落袋完成 -> {shelf}")))
        go(sw, bag, delay, lambda: sw.on_bag(bag, onward))

    return sim, net, wals, main, M, Mc, S1, Sc, EA, EB, EC, to_scanner


def run() -> int:
    (sim, net, wals, main, M, Mc, S1, Sc, EA0, EB, EC, to_scanner) = build_world()

    # --- 世代1初始路由与派发 ----------------------------------------
    main.push_routes("S1", 1,
                     {b: "DIR_A" for b in ("B1", "B2", "B3", "B4", "B5")},
                     fence_old=False)
    main.push_routes("Sc", 1, {"B6": "DIR_C"}, fence_old=False)
    for b in ("B1", "B2", "B3", "B4", "B5"):
        main.dispatch(b, "A1", "S1", "DIR_A", epoch=1)
    main.dispatch("B6", "C1", "Sc", "DIR_C", epoch=1)

    bags = {b: Bag(b, 1, "A1") for b in ("B1", "B2", "B3", "B4", "B5")}

    # --- 物理喂包 ---------------------------------------------------
    sim.schedule(1, lambda: to_scanner(M, bags["B1"], 2))
    sim.schedule(1, lambda: to_scanner(M, bags["B3"], 2))
    sim.schedule(2, lambda: to_scanner(M, bags["B4"], 2))
    sim.schedule(3, lambda: to_scanner(M, bags["B2"], 3))   # t6 到 M，被扣
    sim.schedule(4, lambda: to_scanner(M, bags["B5"], 6))   # t10 才到 M
    sim.schedule(7, lambda: to_scanner(Mc, Bag("B6", 1, "C1"), 2))

    # --- t6 故障：断网 + 本地全扣 + interim 回执 --------------------
    def fault():
        for nid in OLD_BRANCH:
            net.partitioned.add(nid)
        M.local_belt_fault()
        main.declare_belt_fault("belt-A", "S1",
                                possible_switches=["S1"],
                                reach_window=(5, 12))
    sim.schedule(6, fault)

    # --- t7 EA 崩溃（最后回执已在 t6 被网络丢弃）-------------------
    sim.schedule(7, lambda: (
        net.crashed.add("EA"),
        sim.log("[EA] ☠ 进程崩溃（WAL 保留在 data/EA/wal.jsonl）")))

    # --- t9 恢复：分区解除，存活节点重放 WAL（迟到报告，t10 到达）---
    def recover():
        net.partitioned.clear()
        sim.log("===== 网络恢复，S1/M 重放本地 WAL（报告 t10 到达主台）=====")
        S1.replay_outbox()
        M.replay_outbox()
        # 恢复瞬间证据尚未到达：回执仍只能表达不确定性，不得假定安全
        main.final_receipt("S1", ["S1"], (5, 12))
    sim.schedule(9, recover)

    # --- t11 证据已齐：B2 有持久扣住证据且确认未过 S1，唯一允许换新路
    def reroute():
        main.reroute_held(
            "B2", new_shelf="B1", switch_id="S1", new_direction="DIR_B",
            routes={"B2": "DIR_B"}, fence_old=True, new_epoch=2)
        main.fence_endpoint("EB", 2, ("B1",))
        # EA 仍崩溃：指令进持久 outbox，恢复后由重发循环送达
        main.fence_endpoint("EA", 2, ("A1",))
    sim.schedule(11, reroute)

    # --- t12 给 B2 换世代2令牌并放行（t13 到 S1，路由已先装好）--------
    sim.schedule(12, lambda: (
        bags["B2"].__dict__.update(epoch=2, shelf="B1"), M.release("B2")))

    # --- t13 B5 无新令牌放行（保留旧世代1令牌，t14 被 S1 栅栏）-------
    sim.schedule(13, lambda: M.release("B5"))

    # --- t14 EA 重启：同目录新进程重放 WAL，报告 t15 补发 -------------
    def restart_ea():
        sim.log("===== EA 重启：重放 data/EA/wal.jsonl =====")
        net.crashed.discard("EA")
        ea = Endpoint("EA", "A1", sim, net, wals["EA"], main)
        main.endpoints["EA"] = ea
        ea.replay_outbox()
    sim.schedule(14, restart_ea)

    # --- t15 最终回执 + EB 越权持久拒绝测试（t17 同一袋再送一次）-----
    x9 = Bag("X9", 1, "A1")
    sim.schedule(15, lambda: main.final_receipt("S1", ["S1"], (5, 12)))
    sim.schedule(15, lambda: EB.on_bag(x9, lambda _s: None))
    sim.schedule(17, lambda: EB.on_bag(x9, lambda _s: None))

    # --- 写一次不变量攻击：试图给 B1 提交第二个不同结果 --------------
    def attack():
        try:
            main._commit_result(
                SortReport("TEST", "B1", "B9", 9, 999, "SORTED"), sim.now)
            raise AssertionError("写一次不变量未生效！")
        except InvariantViolation:
            sim.log("[验收] 写一次不变量攻击被正确拒绝（B1 不可能出现第二结果）")
    sim.schedule(19, attack)

    sim.run(until=21)
    return check(sim, net, wals, main)


def check(sim, net, wals, main) -> int:
    results: list[tuple[str, bool, str]] = []

    def expect(name, cond, detail):
        results.append((name, bool(cond), detail))

    wal_main = list(wals["MAIN"].replay())
    wal_ea = list(wals["EA"].replay())
    wal_eb = list(wals["EB"].replay())
    wal_s1 = list(wals["S1"].replay())

    def results_for(bag):
        return [e for e in wal_main if e["event"] == "RESULT"
                and e["bag_id"] == bag]

    # 1. 每个袋恰好一个终态，且架正确
    expect("B1 唯一结果=A1（迟到回执只提交一次）",
           len(results_for("B1")) == 1 and results_for("B1")[0]["shelf"] == "A1",
           str(results_for("B1")))
    expect("B3 唯一结果=A1",
           len(results_for("B3")) == 1 and results_for("B3")[0]["shelf"] == "A1",
           str(results_for("B3")))
    expect("B4 唯一结果=A1，绝不被重派到两个架",
           len(results_for("B4")) == 1 and results_for("B4")[0]["shelf"] == "A1"
           and not any(e["event"] == "REROUTE" and e["bag_id"] == "B4"
                       for e in wal_main),
           str(results_for("B4")))
    expect("B2 换轨后唯一结果=B1",
           len(results_for("B2")) == 1 and results_for("B2")[0]["shelf"] == "B1",
           str(results_for("B2")))
    expect("B6 在无关支带正常落架 C1（新袋不受影响）",
           len(results_for("B6")) == 1 and results_for("B6")[0]["shelf"] == "C1",
           str(results_for("B6")))

    # 2. 迟到报告 + 重启重放幂等
    expect("B1 分拣在 EA 本地仅落盘一次（重启不重复分拣）",
           sum(1 for e in wal_ea if e["event"] == "SORT" and e["bag_id"] == "B1") == 1,
           "EA WAL SORT/B1 计数")
    expect("主台对同一 (节点,seq) 事件幂等去重",
           any("重复事件" in t for t in sim.trace),
           "trace 含幂等丢弃记录")
    expect("网络确有消息丢失（最后回执丢失场景成立）", net.dropped > 0,
           f"dropped={net.dropped}, delivered={net.delivered}")

    # 3. 三类换轨回执
    interim = main.receipts[0]
    expect("回执含「已过」类（B1/B3）",
           {e["bag"] for e in interim["confirmed"]} >= {"B1", "B3"},
           str([e["bag"] for e in interim["confirmed"]]))
    expect("回执含「仍可能持旧指令通过 S1」类（B4）",
           any(e["bag"] == "B4" and e["may_pass_switches"] == ["S1"]
               for e in interim["possible_old"]),
           str(interim["possible_old"]))
    expect("回执含「不能核实需人接管」类（B5）",
           any(e["bag"] == "B5" for e in interim["manual"]),
           str(interim["manual"]))
    expect("不可达转辙口未被假定安全（B4 在恢复前绝不在 confirmed）",
           all(e["bag"] != "B4" for e in interim["confirmed"]),
           "B4 仅在 possible_old")
    expect("最终回执中 B4 凭迟到证据转入 confirmed",
           any(e["bag"] == "B4" for e in main.receipts[-1]["confirmed"]),
           str([e["bag"] for e in main.receipts[-1]["confirmed"]]))

    # 4. 栅栏与持久拒绝
    expect("S1 对 B5 旧世代令牌执行栅栏拒绝",
           any(e["event"] == "DIVERT_REJECT" and e["bag_id"] == "B5"
               for e in wal_s1),
           "S1 WAL")
    expect("B5 永不被重派，终态人工接管",
           main.bags["B5"]["fenced"] and not any(
               e["event"] == "REROUTE" and e["bag_id"] == "B5" for e in wal_main),
           str(main.bags["B5"]["state"]))
    x9 = [e for e in wal_eb if e.get("bag_id") == "X9"]
    expect("EB 对越权袋 X9 持久拒绝且重复到达只拒一次（永久）",
           sum(1 for e in x9 if e["event"] == "REJECT_FENCED") == 1
           and sum(1 for e in x9 if e["event"] == "DUP_IGNORE") == 1
           and not any(e["event"] == "SORT" for e in x9),
           str([(e["event"], e.get("detail")) for e in x9]))
    expect("B2 持世代2通过 S1（fence_old 下新路可用）",
           any(e["event"] == "DIVERT" and e["bag_id"] == "B2"
               and e["epoch"] == 2 for e in wal_s1),
           "S1 WAL")

    # 5. 无共享存储：每个节点独立目录，仅访问自身 WAL
    expected = {"EA", "EB", "EC", "M", "MAIN", "S1", "Sc", "Mc"}
    dirs = {d for d in os.listdir(DATA)
            if os.path.isdir(os.path.join(DATA, d))}
    expect("各端点/节点存储目录彼此独立（无共享存储）", dirs == expected,
           str(sorted(dirs)))
    ea_files = {os.path.join("EA", f)
                for f in os.listdir(os.path.join(DATA, "EA"))}
    eb_files = {os.path.join("EB", f)
                for f in os.listdir(os.path.join(DATA, "EB"))}
    expect("EA 与 EB 无共同文件（文件名可同，路径与目录完全隔离）",
           not ea_files & eb_files and all(
               os.path.dirname(p) in ("EA",) for p in ea_files),
           f"EA={sorted(ea_files)}, EB={sorted(eb_files)}")

    # 6. 写一次攻击已在 t18 验证（未抛 AssertionError 即通过）
    expect("写一次结果提交防护生效",
           any("写一次不变量攻击被正确拒绝" in t for t in sim.trace),
           "见 t18 日志")

    print("\n================ 验收结果 ================")
    width = max(len(n) for n, _, _ in results)
    passed = 0
    for name, ok, detail in results:
        print(f"[{'PASS' if ok else 'FAIL'}] {name.ljust(width)}  {detail}")
        passed += ok
    print(f"\n{passed}/{len(results)} 通过")

    print("\n================ 持久化存储（每节点独立 WAL）================")
    for nid in dirs:
        p = os.path.join(DATA, nid, "wal.jsonl")
        lines = sum(1 for _ in open(p, encoding="utf-8"))
        print(f"data/{nid}/wal.jsonl  {lines} 条事件")

    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(run())
