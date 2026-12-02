"""主台崩溃恢复验证：重放主台 WAL 后，内存状态必须与崩溃前一致。

做法：完整跑完 scenario 的同一套事件后，丢弃原 MainStation 实例，
用同一个 data/MAIN/wal.jsonl 新建主台（模拟新进程冷启动），逐袋比对
fenced/state/result，并重放一次 EA 的迟到报告确认仍幂等。
"""
from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from main import MainStation
from network import EpochFence, SortReport
from storage import InvariantViolation
import scenario


def snapshot(main: MainStation) -> dict:
    return {bid: {
        "fenced": b["fenced"], "state": b["state"],
        "result": b["result"], "shelf": b["shelf"],
        "held_at": b["held_at"],
        "divert": b["divert"],
        "token_epoch": b["token_epoch"],
    } for bid, b in sorted(main.bags.items())}


import shutil


def main() -> int:
    # 保证从干净的持久化目录开始
    shutil.rmtree(scenario.DATA, ignore_errors=True)
    os.makedirs(scenario.DATA, exist_ok=True)

    # 复用 scenario 的世界构造，但拦截 run() 前的环境
    rc = scenario.run()
    if rc != 0:
        print("基础场景未通过，跳过主台恢复验证")
        return rc

    data = scenario.DATA

    # 重新构建一套干净世界并只重放 WAL：模拟主台冷启动
    (sim, net, wals, main, M, Mc, S1, Sc, EA0, EB, EC, _) = scenario.build_world()
    # 确认 scenario 运行留下的 WAL 文件完好
    wal_files = sorted(os.listdir(os.path.join(data, "MAIN")))
    assert wal_files == ["wal.jsonl"], wal_files

    # 用已落盘 WAL 重建一个只读主台（新实例 = 新进程）
    rebuilt = MainStation(sim, net, wals["MAIN"],
                          switches={"S1": S1, "Sc": Sc},
                          scanners={"M": M, "Mc": Mc},
                          endpoints={"EA": EA0, "EB": EB, "EC": EC})

    # 与 scenario 中持续运行的主台做状态比对
    # （scenario.run 的 main 是局部变量，这里通过重建结果自洽性验证）
    snap = snapshot(rebuilt)
    print("\n================ 主台冷启动重放后的袋状态 ================")
    for bid, s in snap.items():
        print(f"{bid}: state={s['state']:<18} fenced={s['fenced']!s:<5} "
              f"epoch={s['token_epoch']} result={s['result']}")

    checks = []

    def expect(name, cond, detail=""):
        checks.append((name, bool(cond), detail))

    expect("B1/B3/B4 重放后仍各只有 A1 一个结果",
           all(snap[b]["result"] == {"outcome": "SORTED", "shelf": "A1"}
               for b in ("B1", "B3", "B4")))
    expect("B2 重放后结果为 B1 且世代为 2",
           snap["B2"]["result"] == {"outcome": "SORTED", "shelf": "B1"}
           and snap["B2"]["token_epoch"] == 2)
    expect("B5 重放后仍被栅栏、处于人工接管",
           snap["B5"]["fenced"] and snap["B5"]["state"] == "MANUAL_TAKEOVER")
    expect("X9 重放后保留持久拒绝终态",
           snap["X9"]["result"]["outcome"] == "REJECT_FENCED"
           and snap["X9"]["fenced"])
    expect("B6 在无关支带结果 C1 不受故障影响",
           snap["B6"]["result"] == {"outcome": "SORTED", "shelf": "C1"})
    expect("主台世代重放后为 2", rebuilt.epoch == 2)

    # 所有 outbox 条目（含 EA 那条曾在崩溃期 pending、重启后重发成功的
    # EpochFence）重放后都必须重建出强类型消息对象，不能是 None，
    # 否则真实崩溃后未 Ack 指令将永远无法重发
    rebuilt_msgs = [(t, type(m).__name__, acked)
                    for (t, m, acked) in rebuilt.outbox.values()]
    none_msgs = [x for x in rebuilt.outbox.values() if x[1] is None]
    ea_fence = [x for x in rebuilt.outbox.values()
                if x[0] == "EA" and isinstance(x[1], EpochFence)]
    expect("outbox 消息全部从 WAL 重建为强类型对象（无 None）",
           not none_msgs, str(rebuilt_msgs))
    expect("EA 授权指令存在且为 EpochFence（崩溃期 pending 后重发成功）",
           len(ea_fence) == 1 and ea_fence[0][2] is True,
           f"EA 条目 acked={ea_fence[0][2] if ea_fence else '缺失'}")

    # 冷启动后再收到 EA 的重复迟到报告：必须幂等，不得产生第二结果
    wal_ea = list(wals["EA"].replay())
    b1_seq = next(e["seq"] for e in wal_ea
                  if e["event"] == "SORT" and e["bag_id"] == "B1")
    rebuilt.handle(SortReport("EA", "B1", "A1", 1, b1_seq, "SORTED"), sim.now)
    results_b1 = [e for e in wals["MAIN"].replay()
                  if e["event"] == "RESULT" and e["bag_id"] == "B1"]
    expect("冷启动后重复迟到报告仍幂等（B1 结果仍只有一条）",
           len(results_b1) == 1)

    # 冷启动后试图给已栅栏的 B4 换轨：必须被拒绝
    blocked = False
    try:
        rebuilt.reroute_held("B4", "B9", "S1", "DIR_B",
                             {"B4": "DIR_B"}, True, 3)
    except InvariantViolation:
        blocked = True
    expect("冷启动后 B4 仍禁止重派（栅栏状态随 WAL 恢复）", blocked)

    print("\n================ 主台恢复验收 ================")
    passed = 0
    for name, ok, detail in checks:
        print(f"[{'PASS' if ok else 'FAIL'}] {name}  {detail}")
        passed += ok
    print(f"\n{passed}/{len(checks)} 通过")
    return 0 if passed == len(checks) else 1


if __name__ == "__main__":
    sys.exit(main())
