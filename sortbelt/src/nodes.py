"""现场节点：扫码点、转辙口、分拣端点。

每个节点只持有*自己*的 DurableLog（独立目录），节点之间没有任何共享
存储。所有对外报告先写本地 WAL 再发送；重启后重放 WAL 重建状态，
并把报告类事件按原事件序号重发——主台按 (节点, 序号) 幂等去重，
因此 at-least-once 重发不会产生第二个有效结果。
"""
from __future__ import annotations

from dataclasses import dataclass

from network import (
    Ack, DivertReport, EpochFence, HoldReport, ReleaseHold,
    RouteInstall, ScanReport, SetHold, SortReport,
)
from storage import InvariantViolation

# 报告类 WAL 事件 -> 重发时的消息构造方式
_REPORT_EVENTS = {"SCAN", "HOLD", "DIVERT", "DIVERT_REJECT", "SORT",
                  "REJECT_FENCED", "REJECT_SCOPE"}


@dataclass
class Bag:
    """物理运输袋：携带其被派发时的世代令牌与目的架。"""
    bag_id: str
    epoch: int
    shelf: str


class Node:
    kind = "NODE"

    def __init__(self, node_id: str, sim, net, wal, main) -> None:
        self.node_id = node_id
        self.sim = sim
        self.net = net
        self.wal = wal
        self.main = main

    def report(self, msg) -> None:
        self.net.send(self, self.main, msg)

    def handle(self, msg, tick: int) -> None:
        raise TypeError(f"{self.node_id} 无法处理 {type(msg).__name__}")

    # ---- 重启 / 重连后的报告重放（幂等：主台按 event_seq 去重）----
    def replay_outbox(self) -> None:
        for e in self.wal.replay():
            if e.get("event") not in _REPORT_EVENTS:
                continue
            self.report(self._build_report(e))
        self.sim.log(f"[{self.node_id}] 重放本地 WAL 报告完成")

    def _build_report(self, e: dict):
        name = e["event"]
        if name == "SCAN":
            return ScanReport(e["bag_id"], e["point"], e["epoch"], e["seq"])
        if name == "HOLD":
            return HoldReport(e["bag_id"], e["point"], e["seq"])
        if name in ("DIVERT", "DIVERT_REJECT"):
            return DivertReport(e["source"], e["bag_id"], e.get("direction"),
                                e["epoch"], e["seq"],
                                accepted=(name == "DIVERT"))
        if name in ("SORT", "REJECT_FENCED", "REJECT_SCOPE"):
            return SortReport(e["source"], e["bag_id"], e.get("shelf"),
                              e["epoch"], e["seq"],
                              "SORTED" if name == "SORT" else name,
                              e.get("detail", ""))
        raise KeyError(name)


# -------------------------------------------------------------- 扫码点
class Scanner(Node):
    kind = "SCANNER"

    def __init__(self, node_id, sim, net, wal, main) -> None:
        super().__init__(node_id, sim, net, wal, main)
        self.held: set[str] = set()
        self.hold_all = False           # 本支带故障后的本地全扣模式
        self._rebuild()

    def _rebuild(self) -> None:
        for e in self.wal.replay():
            if e["event"] == "HOLD_ALL":
                self.hold_all = True
            elif e["event"] == "SET_HOLD" and e["held"]:
                self.held.add(e["bag_id"])
            elif e["event"] == "RELEASE_HOLD":
                self.held.discard(e["bag_id"])

    def local_belt_fault(self) -> None:
        """支带物理故障的本地信号：不依赖与主台的网络即可生效。"""
        if self.hold_all:
            return
        self.wal.append({"event": "HOLD_ALL", "point": self.node_id})
        self.hold_all = True
        self.sim.log(f"[{self.node_id}] 感知支带故障，进入本地全扣模式（持久）")

    def handle(self, msg, tick: int) -> None:
        if isinstance(msg, SetHold):
            self.wal.append({"event": "SET_HOLD", "bag_id": msg.bag_id,
                             "held": msg.held, "req_id": msg.req_id})
            if msg.held:
                self.held.add(msg.bag_id)
            else:
                self.held.discard(msg.bag_id)
            self.report(Ack(self.node_id, "SetHold", msg.req_id, True))
        elif isinstance(msg, ReleaseHold):
            self.wal.append({"event": "RELEASE_HOLD", "bag_id": msg.bag_id,
                             "req_id": msg.req_id})
            self.held.discard(msg.bag_id)
            self.report(Ack(self.node_id, "ReleaseHold", msg.req_id, True))
        else:
            super().handle(msg, tick)

    def on_bag(self, bag: Bag, onward) -> None:
        """袋物理到达扫码点：先落盘扫码证据，再决定扣住或放行。"""
        scan = self.wal.append({"event": "SCAN", "point": self.node_id,
                                "bag_id": bag.bag_id, "epoch": bag.epoch})
        self.report(ScanReport(bag.bag_id, self.node_id, bag.epoch, scan["seq"]))
        if self.hold_all or bag.bag_id in self.held:
            held = self.wal.append({"event": "HOLD", "point": self.node_id,
                                    "bag_id": bag.bag_id, "epoch": bag.epoch})
            self.report(HoldReport(bag.bag_id, self.node_id, held["seq"]))
            self.sim.log(f"[{self.node_id}] 扣住 {bag.bag_id}（世代{bag.epoch}）")
            # 物理袋停在该点；onward 由后续 ReleaseHold 触发
            self._waiting = getattr(self, "_waiting", {})
            self._waiting[bag.bag_id] = (bag, onward)
            return
        onward()

    def release(self, bag_id: str) -> None:
        waiting = getattr(self, "_waiting", {})
        if bag_id in waiting:
            _, onward = waiting.pop(bag_id)
            self.sim.log(f"[{self.node_id}] 放行 {bag_id}")
            onward()


# -------------------------------------------------------------- 转辙口
class Switch(Node):
    kind = "SWITCH"

    def __init__(self, node_id, sim, net, wal, main) -> None:
        super().__init__(node_id, sim, net, wal, main)
        self.epoch = 0
        self.fence_old = False
        self.routes: dict[str, str] = {}
        self._rebuild()

    def _rebuild(self) -> None:
        for e in self.wal.replay():
            if e["event"] == "ROUTE_INSTALL":
                self.epoch = e["epoch"]
                self.routes = dict(e["routes"])
                self.fence_old = e["fence_old"]

    def handle(self, msg, tick: int) -> None:
        if isinstance(msg, RouteInstall):
            if msg.epoch < self.epoch:
                # 过期世代的路由表：持久记录并拒绝，防止旧主台指令复活
                self.wal.append({"event": "STALE_INSTALL", "epoch": msg.epoch,
                                 "current": self.epoch, "req_id": msg.req_id})
                self.report(Ack(self.node_id, "RouteInstall", msg.req_id, False,
                                f"stale epoch {msg.epoch} < {self.epoch}"))
                return
            self.wal.append({"event": "ROUTE_INSTALL", "epoch": msg.epoch,
                             "routes": msg.routes, "fence_old": msg.fence_old,
                             "req_id": msg.req_id})
            self.epoch = msg.epoch
            self.routes = dict(msg.routes)
            self.fence_old = msg.fence_old
            self.sim.log(f"[{self.node_id}] 安装世代{msg.epoch}路由，"
                         f"fence_old={msg.fence_old}")
            self.report(Ack(self.node_id, "RouteInstall", msg.req_id, True))
        else:
            super().handle(msg, tick)

    def on_bag(self, bag: Bag, onward) -> None:
        """袋实际到达转辙口。任何通过/拒绝都先持久化再外报。"""
        if self.fence_old and bag.epoch < self.epoch:
            rec = self.wal.append(
                {"event": "DIVERT_REJECT", "source": self.node_id,
                 "bag_id": bag.bag_id,
                 "epoch": bag.epoch, "current_epoch": self.epoch,
                 "reason": "stale epoch token"})
            self.report(DivertReport(self.node_id, bag.bag_id, None,
                                     bag.epoch, rec["seq"], accepted=False))
            self.sim.log(f"[{self.node_id}] 栅栏拒绝 {bag.bag_id}"
                         f"（令牌世代{bag.epoch} < 当前{self.epoch}）")
            onward(None)                    # 物理拨入人工支线，不进旧支带
            return
        direction = self.routes.get(bag.bag_id)
        if direction is None:
            rec = self.wal.append(
                {"event": "DIVERT_REJECT", "source": self.node_id,
                 "bag_id": bag.bag_id,
                 "epoch": bag.epoch, "reason": "no route in table"})
            self.report(DivertReport(self.node_id, bag.bag_id, None,
                                     bag.epoch, rec["seq"], accepted=False))
            onward(None)
            return
        rec = self.wal.append(
            {"event": "DIVERT", "source": self.node_id,
             "bag_id": bag.bag_id, "direction": direction,
             "epoch": bag.epoch})
        self.report(DivertReport(self.node_id, bag.bag_id, direction,
                                 bag.epoch, rec["seq"], accepted=True))
        self.sim.log(f"[{self.node_id}] {bag.bag_id} 实际通过 -> {direction}"
                     f"（世代{bag.epoch}）")
        onward(direction)


# -------------------------------------------------------------- 端点
class Endpoint(Node):
    kind = "ENDPOINT"

    def __init__(self, node_id, shelf: str, sim, net, wal, main) -> None:
        super().__init__(node_id, sim, net, wal, main)
        self.shelf = shelf
        self.min_epoch = 0
        self.allowed_shelves: tuple[str, ...] = (shelf,)
        self.sorted: set[str] = set()
        self.rejected: dict[str, str] = {}     # bag_id -> 拒绝原因（只记一次）
        self._rebuild()

    def _rebuild(self) -> None:
        for e in self.wal.replay():
            if e["event"] == "FENCE":
                self.min_epoch = e["min_epoch"]
                self.allowed_shelves = tuple(e["allowed_shelves"])
            elif e["event"] == "SORT":
                self.sorted.add(e["bag_id"])
            elif e["event"] in ("REJECT_FENCED", "REJECT_SCOPE"):
                self.rejected[e["bag_id"]] = e["event"]

    def handle(self, msg, tick: int) -> None:
        if isinstance(msg, EpochFence):
            self.wal.append({"event": "FENCE", "min_epoch": msg.min_epoch,
                             "allowed_shelves": list(msg.allowed_shelves),
                             "req_id": msg.req_id})
            self.min_epoch = msg.min_epoch
            self.allowed_shelves = msg.allowed_shelves
            self.sim.log(f"[{self.node_id}] 授权抬升：min_epoch="
                         f"{msg.min_epoch}，架={msg.allowed_shelves}")
            self.report(Ack(self.node_id, "EpochFence", msg.req_id, True))
        else:
            super().handle(msg, tick)

    def on_bag(self, bag: Bag, onward) -> None:
        """袋到达端点：越授权范围则*持久且永久*拒绝（重启后依然生效）。"""
        if bag.bag_id in self.sorted:
            # 物理重复到达：绝不产生第二个分拣结果
            self.wal.append({"event": "DUP_IGNORE", "bag_id": bag.bag_id,
                             "reason": "already sorted"})
            self.sim.log(f"[{self.node_id}] {bag.bag_id} 重复到达，忽略")
            return
        if bag.bag_id in self.rejected:
            self.wal.append({"event": "DUP_IGNORE", "bag_id": bag.bag_id,
                             "reason": "permanently rejected"})
            self.sim.log(f"[{self.node_id}] {bag.bag_id} 再次到达，"
                         f"维持原持久拒绝")
            return
        if bag.epoch < self.min_epoch:
            rec = self.wal.append(
                {"event": "REJECT_FENCED", "source": self.node_id,
                 "bag_id": bag.bag_id,
                 "epoch": bag.epoch, "shelf": None,
                 "detail": f"epoch {bag.epoch} < min {self.min_epoch}"})
            self.report(SortReport(self.node_id, bag.bag_id, None, bag.epoch,
                                   rec["seq"], "REJECT_FENCED", rec["detail"]))
            self.rejected[bag.bag_id] = "REJECT_FENCED"
            self.sim.log(f"[{self.node_id}] 永久拒绝 {bag.bag_id}"
                         f"（世代{bag.epoch} 越授权范围）")
            onward(None)
            return
        if bag.shelf not in self.allowed_shelves:
            rec = self.wal.append(
                {"event": "REJECT_SCOPE", "source": self.node_id,
                 "bag_id": bag.bag_id,
                 "epoch": bag.epoch, "shelf": bag.shelf,
                 "detail": f"shelf {bag.shelf} not in {self.allowed_shelves}"})
            self.report(SortReport(self.node_id, bag.bag_id, None, bag.epoch,
                                   rec["seq"], "REJECT_SCOPE", rec["detail"]))
            self.rejected[bag.bag_id] = "REJECT_SCOPE"
            self.sim.log(f"[{self.node_id}] 永久拒绝 {bag.bag_id}"
                         f"（目的架 {bag.shelf} 越授权范围）")
            onward(None)
            return
        rec = self.wal.append({"event": "SORT", "source": self.node_id,
                               "bag_id": bag.bag_id,
                               "shelf": bag.shelf, "epoch": bag.epoch})
        self.sorted.add(bag.bag_id)
        self.report(SortReport(self.node_id, bag.bag_id, bag.shelf, bag.epoch,
                               rec["seq"], "SORTED"))
        self.sim.log(f"[{self.node_id}] {bag.bag_id} 关联分拣结果 -> "
                     f"{bag.shelf}（世代{bag.epoch}）")
        onward(bag.shelf)
