"""排车/封车子系统验收：规则边界、幂等重送、WAL 冷启动恢复。

与 scenario.py / test_main_recovery.py 一样是可直接运行的脚本：

    cd src
    python3 -I test_loading.py

全部 WAL 写在临时目录，不污染 ../data 与 ../data_loading。
"""
from __future__ import annotations

import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from loading import (
    LoadingError, LoadingYard, SealRejected, solve_assignment,
)
from storage import DurableLog

CHECKS: list[tuple[str, bool, str]] = []


def expect(name: str, cond: bool, detail: str = "") -> None:
    CHECKS.append((name, bool(cond), detail))
    print(f"[{'PASS' if cond else 'FAIL'}] {name}"
          + (f"  :: {detail}" if detail and not cond else ""))


def new_yard(tmp: str, landed=None, node: str = "LOADING"):
    wal = DurableLog(node, tmp)
    yard = LoadingYard(wal, landed=landed or (lambda _b: True))
    return wal, yard


def main() -> int:
    tmp = tempfile.mkdtemp(prefix="loading_test_")
    try:
        # ------------------------------------------------ 1. 登记校验
        wal, y = new_yard(tmp)
        y.register_truck("T1", ["A"], [("L1", 2)], 50)
        y.register_order("O1", 1, "A", ["x"], {"x": 1})
        for label, fn in [
            ("袋号属于两张未交付订单被拒",
             lambda: y.register_order("O2", 2, "A", ["x"], {"x": 1})),
            ("重复订单号被拒",
             lambda: y.register_order("O1", 1, "A", ["y"], {"y": 1})),
            ("重量为 0 被拒",
             lambda: y.register_order("O3", 1, "A", ["z"], {"z": 0})),
            ("重量为负数被拒",
             lambda: y.register_order("O4", 1, "A", ["z"], {"z": -3})),
            ("重量非整数被拒",
             lambda: y.register_order("O5", 1, "A", ["z"], {"z": 1.5})),
            ("空袋组被拒",
             lambda: y.register_order("O6", 1, "A", [], {})),
        ]:
            try:
                fn()
                expect(label, False, "未抛异常")
            except LoadingError:
                expect(label, True)
        try:
            y.register_truck("TBAD", ["A", "A"], [("L", 1)], 10)
            expect("停靠分馆不重复校验", False)
        except LoadingError:
            expect("停靠分馆不重复校验", True)
        try:
            y.register_truck("TBAD2", ["A"], [("L", 0)], 10)
            expect("货道正容量校验", False)
        except LoadingError:
            expect("货道正容量校验", True)
        try:
            y.register_truck("TBAD3", ["A"], [("L", 1)], 0)
            expect("车辆正限重校验", False)
        except LoadingError:
            expect("车辆正限重校验", True)

        # ---------------------------------------- 2. 落架齐套才入排车
        d2 = tempfile.mkdtemp(prefix="loading_gate_")
        try:
            landed: set[str] = set()
            wal2, g = new_yard(d2, landed=lambda b: b in landed)
            g.register_truck("T", ["A"], [("L", 4)], 100)
            g.register_order("OG", 1, "A", ["p", "q"], {"p": 1, "q": 1})
            p0 = g.plan()
            expect("两袋均未落架时订单不参与排车",
                   p0.greedy_order == [] and p0.accepted == [])
            expect("未齐套订单出现在 not_ready_orders",
                   any(o.order_id == "OG" and set(m) == {"p", "q"}
                       for o, m in g.not_ready_orders()))
            landed.add("p")
            p1 = g.plan()
            expect("只落架一袋仍不可纳入（整单齐套闸门）",
                   p1.accepted == [] and "OG" not in p1.greedy_order)
            landed.add("q")
            p2 = g.plan()
            expect("全部落架后订单立即纳入", p2.accepted == ["OG"],
                   str(p2.accepted))
            wal2.close()
        finally:
            shutil.rmtree(d2, ignore_errors=True)

        # ------------------------------ 3. 优先级/单号贪心与容量取舍
        d3 = tempfile.mkdtemp(prefix="loading_greedy_")
        try:
            wal3, gr = new_yard(d3)
            gr.register_truck("T", ["A"], [("L", 1)], 100)
            gr.register_order("O-9", 2, "A", ["p9"], {"p9": 1})
            gr.register_order("O-1", 1, "A", ["p1"], {"p1": 1})
            pg = gr.plan()
            expect("优先级高者先占唯一货位（P1 的 O-1 纳入）",
                   pg.accepted == ["O-1"], str(pg.accepted))
            expect("装不下的低优先级订单列入等待 CAPACITY",
                   len(pg.waiting) == 1 and pg.waiting[0].order_id == "O-9"
                   and pg.waiting[0].reason_code == "CAPACITY",
                   str([(w.order_id, w.reason_code) for w in pg.waiting]))

            d3b = tempfile.mkdtemp(prefix="loading_samepri_")
            try:
                _, gs = new_yard(d3b)
                gs.register_truck("T", ["A"], [("L", 1)], 100)
                gs.register_order("O-02", 1, "A", ["b2"], {"b2": 1})
                gs.register_order("O-01", 1, "A", ["b1"], {"b1": 1})
                ps = gs.plan()
                expect("同级按单号自然升序（O-01 先于 O-02）",
                       ps.greedy_order == ["O-01", "O-02"]
                       and ps.accepted == ["O-01"], str(ps.greedy_order))
            finally:
                shutil.rmtree(d3b, ignore_errors=True)
            wal3.close()
        finally:
            shutil.rmtree(d3, ignore_errors=True)

        # ------------------------------ 4. LIFO 顺序：远站先装在里
        d4 = tempfile.mkdtemp(prefix="loading_lifo_")
        try:
            wal4, yl = new_yard(d4)
            yl.register_truck("T", ["A", "B"], [("L", 2)], 100)
            yl.register_order("OA", 1, "A", ["a"], {"a": 1})
            yl.register_order("OB", 2, "B", ["b"], {"b": 1})
            pl = yl.plan()
            expect("单道两馆时里→外顺序=[b(B 第2停), a(A 第1停)]",
                   pl.sequences["T"]["L"] == ["b", "a"],
                   str(pl.sequences["T"]))
            try:
                yl.load_bag("LBAD", "T", "L", "a")
                expect("违反装袋顺序先装近站袋被拒", False)
            except LoadingError:
                expect("违反装袋顺序先装近站袋被拒", True)
            yl.load_bag("L1", "T", "L", "b")
            yl.load_bag("L2", "T", "L", "a")
            m = yl.seal_truck("S1", "T")
            expect("封车清单按停靠序 A=[a] B=[b]",
                   [list(d.bags) for d in m.stops_detail] == [["a"], ["b"]])
            wal4.close()
        finally:
            shutil.rmtree(d4, ignore_errors=True)

        # -------- 5. 幂等 + 重启恢复（装车/卸袋/封车三类操作编号）------
        d5 = tempfile.mkdtemp(prefix="loading_recovery_")
        try:
            wal5, yr = new_yard(d5)
            yr.register_truck("T", ["A"], [("L", 2)], 50)
            yr.register_order("O1", 1, "A", ["a1", "a2"],
                              {"a1": 10, "a2": 10})
            p = yr.plan()
            expect("单车单道两袋计划顺序 [a1,a2]",
                   p.sequences["T"]["L"] == ["a1", "a2"])
            r1 = yr.load_bag("OP-LOAD-1", "T", "L", "a1")
            r1b = yr.load_bag("OP-LOAD-1", "T", "L", "a1")
            expect("装车同编号重送幂等（replayed）",
                   not r1["replayed"] and r1b["replayed"]
                   and yr.stacks["T"]["L"] == ["a1"])
            expect("WAL 中该 op 仅一条 BAG_LOADED",
                   sum(1 for e in wal5.replay()
                       if e["event"] == "BAG_LOADED"
                       and e.get("op_id") == "OP-LOAD-1") == 1)

            # 重启冷启动
            wal5.close()
            wal5 = DurableLog("LOADING", d5)
            yr = LoadingYard(wal5, landed=lambda _b: True)
            expect("重启恢复栈进度 [a1]", yr.stacks["T"]["L"] == ["a1"])
            expect("重启恢复有效装车单 rev1",
                   yr.current_plan is not None and yr.current_plan.revision == 1)
            expect("重启恢复 op 去重表", "OP-LOAD-1" in yr.op_index)
            rb = yr.load_bag("OP-LOAD-1", "T", "L", "a1")
            expect("跨重启重送装车编号仍幂等", rb["replayed"])
            yr.load_bag("OP-LOAD-2", "T", "L", "a2")

            # 卸袋幂等：先卸最外侧 a2
            u1 = yr.unload_bag("OP-UNLOAD-1", "T", "L", "a2")
            u1b = yr.unload_bag("OP-UNLOAD-1", "T", "L", "a2")
            expect("卸袋成功并自动 rev2",
                   not u1["replayed"] and u1["plan_revision"] == 2
                   and yr.stacks["T"]["L"] == ["a1"])
            expect("卸袋同编号重送幂等", u1b["replayed"]
                   and yr.stacks["T"]["L"] == ["a1"])
            # 再把 a2 按新单装回（模拟值班员调整后完成）
            loc = yr.current_plan.locate("a2")
            expect("卸后重排把 a2 重新排在本道", loc is not None and loc[0] == "T")
            yr.load_bag("OP-LOAD-3", loc[0], loc[1], "a2")

            m1 = yr.seal_truck("OP-SEAL-1", "T")
            m1b = yr.seal_truck("OP-SEAL-1", "T")
            expect("封车成功且同编号重送返回同一清单",
                   m1.manifest_id == m1b.manifest_id and not m1b is None)
            expect("TRUCK_SEALED 仅一条",
                   sum(1 for e in wal5.replay()
                       if e["event"] == "TRUCK_SEALED") == 1)

            # 再次重启：封车清单与状态保留，重送封车仍幂等
            wal5.close()
            wal5 = DurableLog("LOADING", d5)
            yr = LoadingYard(wal5, landed=lambda _b: True)
            expect("二次重启保留一份封车清单且袋序为到站取出序（最外侧先）",
                   len(yr.seals) == 1
                   and [list(d.bags) for d in yr.seals[0].stops_detail]
                   == [["a2", "a1"]],
                   str([list(d.bags) for d in yr.seals[0].stops_detail]))
            ms = yr.seal_truck("OP-SEAL-1", "T")
            expect("二次重启后封车编号重送仍幂等",
                   ms.manifest_id == m1.manifest_id)
            p_after = yr.plan()
            expect("已交付订单退出后续排车（无纳入、无 T 车）",
                   p_after.accepted == [] and "T" not in p_after.sequences)
            wal5.close()
        finally:
            shutil.rmtree(d5, ignore_errors=True)

        # ---------------- 6. 部分装载锚点钉车 + 第二辆车在场也不能换 ----
        d6 = tempfile.mkdtemp(prefix="loading_pin_")
        try:
            wal6, yp = new_yard(d6)
            yp.register_truck("T1", ["A", "B"], [("L1", 3)], 100)
            yp.register_truck("T2", ["A", "B"], [("L2", 3)], 100)
            yp.register_order("OA", 1, "A", ["a1", "a2"],
                               {"a1": 1, "a2": 1})
            yp.register_order("OB", 2, "B", ["b1"], {"b1": 1})
            yp.plan()  # 确定性首选 T1
            # 按 T1/L1=[b1,a1,a2] 装前两袋：b1、a1
            yp.load_bag("P1", "T1", "L1", "b1")
            yp.load_bag("P2", "T1", "L1", "a1")
            yp.plan()  # 装到一半重新排车
            loc_a2 = yp.current_plan.locate("a2")
            expect("OA 尚有 a1 在 T1，余下 a2 被钉在 T1（即使 T2 空闲）",
                   loc_a2 == ("T1", "L1", 2), str(loc_a2))
            expect("OB 的 b1 锚点仍在 T1/L1 原位",
                   yp.stacks["T1"]["L1"] == ["b1", "a1"])
            # 只能卸最外侧 a1；卸后 OA 仍有……a1 被卸，OA 车上无袋？
            # OA 袋为 a1,a2；当前车上是 b1(OB)、a1(OA)。卸 a1 后 OA 无已装袋。
            yp.unload_bag("PU1", "T1", "L1", "a1")
            expect("卸下最外侧 a1 后栈为 [b1]",
                   yp.stacks["T1"]["L1"] == ["b1"])
            # 此时 OA 已无任何已装袋；直接求解器验证：整单仍在同一辆车
            # （且锚点 b1 所在的 T1 不影响订单原子性）
            res = solve_assignment([yp.orders["OA"]], yp)
            expect("订单无锚点后求解仍保证整单在同一辆车（可跨货道）",
                   isinstance(res, dict) and _order_on_one_truck(res, "OA", yp),
                   str(res))
            wal6.close()
        finally:
            shutil.rmtree(d6, ignore_errors=True)

        # ---------------- 7. 封车：未开始装的订单可留下一车 -----------
        d7 = tempfile.mkdtemp(prefix="loading_seal_")
        try:
            wal7, ys = new_yard(d7)
            ys.register_truck("T1", ["A"], [("L", 3)], 100)
            ys.register_truck("T2", ["A"], [("L", 2)], 100)
            ys.register_order("O101", 1, "A", ["a1", "a2"],
                              {"a1": 1, "a2": 1})
            ys.register_order("O102", 2, "A", ["b1"], {"b1": 1})
            ys.plan()  # 都上 T1，L 序 [a1,a2,b1]
            ys.load_bag("S1", "T1", "L", "a1")
            ys.load_bag("S2", "T1", "L", "a2")
            # O101 装齐；O102 完全未开始（其指令虽在单上）
            m = ys.seal_truck("SEAL-T1", "T1")
            # 单道栈里 a2 在外、a1 在里，清单按到站取出序（外→里）列为 a2,a1
            expect("车上 O101 装齐即可封车；未开始装的 O102 不阻拦",
                   m.order_ids == ("O101",) and m.bags == ("a2", "a1"),
                   f"{m.order_ids} {m.bags}")
            p = ys.plan()
            expect("封车后 O102 重新排到未封存的 T2（留下一车）",
                   p.accepted == ["O102"]
                   and p.sequences.get("T2", {}).get("L") == ["b1"],
                   str(p.sequences))
            ys.load_bag("S3", "T2", "L", "b1")
            m2 = ys.seal_truck("SEAL-T2", "T2")
            expect("第二车封车清单含 b1", m2.bags == ("b1",))
            wal7.close()
        finally:
            shutil.rmtree(d7, ignore_errors=True)

        # ---------------- 8. 限重硬约束 -------------------------------
        d8 = tempfile.mkdtemp(prefix="loading_weight_")
        try:
            wal8, yw = new_yard(d8)
            yw.register_truck("T", ["A"], [("L", 2)], 5)
            yw.register_order("OW", 1, "A", ["w"], {"w": 10})
            pw = yw.plan()
            expect("袋重超过车辆总限重时订单等待 WEIGHT",
                   len(pw.waiting) == 1 and pw.waiting[0].reason_code == "WEIGHT",
                   str([(w.order_id, w.reason_code) for w in pw.waiting]))
            wal8.close()
        finally:
            shutil.rmtree(d8, ignore_errors=True)

        # ---------------- 9. 整单同车但可跨货道 -----------------------
        d9 = tempfile.mkdtemp(prefix="loading_lanes_")
        try:
            wal9, yc = new_yard(d9)
            yc.register_truck("T1", ["A"], [("La", 1), ("Lb", 1)], 100)
            yc.register_truck("T2", ["A"], [("Lc", 2)], 100)
            yc.register_order("OX", 1, "A", ["x1", "x2"],
                              {"x1": 1, "x2": 1})
            pc = yc.plan()
            locs = {b: pc.locate(b) for b in ("x1", "x2")}
            expect("同一订单两袋安排在同一辆车（可分属不同货道）",
                   locs["x1"][0] == locs["x2"][0] == "T1"
                   and locs["x1"][1] != locs["x2"][1],
                   str(locs))
            wal9.close()
        finally:
            shutil.rmtree(d9, ignore_errors=True)

    finally:
        shutil.rmtree(tmp, ignore_errors=True)

    print("\n================ 排车/封车子系统验收结果 ================")
    width = max(len(n) for n, _ok, _d in CHECKS)
    passed = 0
    for name, ok, detail in CHECKS:
        print(f"[{'PASS' if ok else 'FAIL'}] {name.ljust(width)}"
              + (f"  {detail}" if detail and not ok else ""))
        passed += ok
    print(f"\n{passed}/{len(CHECKS)} 通过")
    return 0 if passed == len(CHECKS) else 1


def _order_on_one_truck(res, oid: str, yard: LoadingYard) -> bool:
    bags = set(yard.orders[oid].bags)
    trucks = set()
    for tid, lanes in res.items():
        for seq in lanes.values():
            if bags & set(seq):
                trucks.add(tid)
    return len(trucks) == 1


if __name__ == "__main__":
    sys.exit(main())
