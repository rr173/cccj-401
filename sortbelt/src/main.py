"""主台（控制中心）。

主台同样只用自己的 WAL 做事件溯源，和任何端点/转辙口都不共享存储。
关键不变量：

1. 袋的有效分拣结果只能写一次（write-once commit），任何第二次
   不同结果的提交都会抛 InvariantViolation；
2. 一旦袋可能已在旧世代通过转辙口（有通过证据，或无法核实），
   就被栅栏（fenced），主台永不向其重派新架；
3. 只有「有持久扣住证据、且确认未过转辙口」的袋才允许换新路；
4. 换轨回执固定分三类：confirmed（已过）/ possible_old（仍可能持
   旧指令通过哪些转辙口）/ manual（不能核实，需人接管）；
5. 控制指令写持久 outbox，未收到 Ack 就周期重发（at-least-once，
   节点侧按世代/事件序号幂等）。
"""
from __future__ import annotations

from dataclasses import asdict

from network import (
    Ack, DivertReport, EpochFence, HoldReport, ReleaseHold,
    RouteInstall, ScanReport, SetHold, SortReport,
)
from storage import InvariantViolation

CONFIRMED = "CONFIRMED_PASSED"
POSSIBLE = "POSSIBLE_OLD"
MANUAL = "MANUAL_TAKEOVER"
HELD = "HELD_REROUTEABLE"


class MainStation:
    node_id = "MAIN"

    def __init__(self, sim, net, wal, switches: dict, scanners: dict,
                 endpoints: dict) -> None:
        self.sim = sim
        self.net = net
        self.wal = wal
        self.switches = switches
        self.scanners = scanners
        self.endpoints = endpoints

        self.epoch = 1
        self.bags: dict[str, dict] = {}
        self._seen_events: set[tuple[str, int]] = set()
        self._req_seq = 0
        self.outbox: dict[int, tuple[str, object, bool]] = {}
        self.receipts: list[dict] = []
        self._rebuild()
        sim.schedule(2, self._resend_loop)

    # ---------------------------------------------------------- 重放
    def _rebuild(self) -> None:
        for e in self.wal.replay():
            name = e["event"]
            if name == "DISPATCH":
                self.epoch = max(self.epoch, e["epoch"])
                self.bags.setdefault(e["bag_id"], self._new_bag(e))
                b = self.bags[e["bag_id"]]
                b.update(token_epoch=e["epoch"], shelf=e["shelf"],
                         route_switch=e["switch"], route_direction=e["direction"])
            elif name == "UNKNOWN_BAG":
                # 现场对未派发袋的报告：重放时补建栅栏档案
                self.bags.setdefault(e["bag_id"], {
                    "token_epoch": 0, "shelf": None, "route_switch": None,
                    "route_direction": None, "last_seen": None,
                    "held_at": None, "divert": None, "result": None,
                    "fenced": True, "state": MANUAL})
            elif name == "EVIDENCE_SCAN":
                self._seen_events.add((e["source"], e["event_seq"]))
                point = e.get("point", e["source"])
                self._ensure_bag(e["bag_id"])["last_seen"] = {
                    "point": point, "tick": e["tick"]}
            elif name == "EVIDENCE_HOLD":
                self._seen_events.add((e["source"], e["event_seq"]))
                point = e.get("point", e["source"])
                b = self._ensure_bag(e["bag_id"])
                b["held_at"] = point
                b["state"] = HELD
            elif name == "DIVERT_CONFIRMED":
                self._seen_events.add((e["source"], e["event_seq"]))
                b = self._ensure_bag(e["bag_id"])
                b["divert"] = {"direction": e["direction"], "epoch": e["epoch"]}
                b["fenced"] = True
                b["state"] = CONFIRMED
            elif name == "DIVERT_REJECTED":
                self._seen_events.add((e["source"], e["event_seq"]))
                b = self._ensure_bag(e["bag_id"])
                b["fenced"] = True
                b["state"] = MANUAL
            elif name == "RESULT":
                self._seen_events.add((e["source"], e["event_seq"]))
                b = self._ensure_bag(e["bag_id"])
                b["result"] = {"outcome": e["outcome"], "shelf": e.get("shelf")}
                b["fenced"] = True
            elif name == "OUTBOX":
                self._req_seq = max(self._req_seq, e["req_id"])
                # 从持久化 payload 重建消息对象：重启后未 Ack 的指令仍要重发
                msg = self._rebuild_outbox_msg(e["kind"], e["payload"])
                self.outbox[e["req_id"]] = (e["target"], msg, e["acked"])
            elif name == "ACK":
                if e["req_id"] in self.outbox:
                    target, msg, _ = self.outbox[e["req_id"]]
                    self.outbox[e["req_id"]] = (target, msg, True)
            elif name == "SWITCH_RECEIPT":
                self.receipts.append(e)
            elif name == "FAULT":
                self.epoch = max(self.epoch, e["new_epoch"])
            elif name == "REROUTE":
                b = self._ensure_bag(e["bag_id"])
                b["token_epoch"] = e["new_epoch"]
                b["shelf"] = e["new_shelf"]
                b["route_switch"] = e["switch"]
                b["route_direction"] = e["direction"]
                b["state"] = "REROUTED_HELD"
            elif name == "MANUAL_MARK":
                b = self._ensure_bag(e["bag_id"])
                b["fenced"] = True
                b["state"] = MANUAL

    @staticmethod
    def _rebuild_outbox_msg(kind: str, payload: dict):
        """按 OUTBOX 里持久化的 payload 重建强类型控制消息。"""
        if kind == "RouteInstall":
            return RouteInstall(payload["epoch"], dict(payload["routes"]),
                                payload["fence_old"], payload["req_id"])
        if kind == "EpochFence":
            return EpochFence(payload["min_epoch"],
                              tuple(payload["allowed_shelves"]),
                              payload["req_id"])
        if kind == "SetHold":
            return SetHold(payload["bag_id"], payload["held"],
                           payload["req_id"])
        if kind == "ReleaseHold":
            return ReleaseHold(payload["bag_id"], payload["req_id"])
        raise KeyError(f"未知 outbox 消息类型 {kind}")

    def _ensure_bag(self, bag_id: str) -> dict:
        """重放容错：对未经 DISPATCH 就出现的袋补建档案。"""
        if bag_id not in self.bags:
            self.bags[bag_id] = {
                "token_epoch": 0, "shelf": None, "route_switch": None,
                "route_direction": None, "last_seen": None,
                "held_at": None, "divert": None, "result": None,
                "fenced": True, "state": MANUAL}
        return self.bags[bag_id]

    @staticmethod
    def _new_bag(e: dict) -> dict:
        return {"token_epoch": e["epoch"], "shelf": e["shelf"],
                "route_switch": e["switch"],
                "route_direction": e["direction"],
                "last_seen": None, "held_at": None,
                "divert": None, "result": None,
                "fenced": False, "state": "DISPATCHED"}

    # ---------------------------------------------------------- 派发
    def dispatch(self, bag_id: str, shelf: str, switch_id: str,
                 direction: str, epoch: int | None = None) -> int:
        epoch = self.epoch if epoch is None else epoch
        self.wal.append({"event": "DISPATCH", "bag_id": bag_id,
                         "epoch": epoch, "shelf": shelf,
                         "switch": switch_id, "direction": direction})
        self.bags[bag_id] = {
            "token_epoch": epoch, "shelf": shelf,
            "route_switch": switch_id, "route_direction": direction,
            "last_seen": None, "held_at": None, "divert": None,
            "result": None, "fenced": False, "state": "DISPATCHED"}
        self.sim.log(f"[主台] 派发 {bag_id} -> 架{shelf}，经 {switch_id}"
                     f"/{direction}，世代{epoch}")
        return epoch

    def push_routes(self, switch_id: str, epoch: int,
                    routes: dict[str, str], fence_old: bool) -> int:
        req_id = self._next_req()
        msg = RouteInstall(epoch, dict(routes), fence_old, req_id)
        self._persist_outbox(req_id, switch_id, msg, "RouteInstall")
        self.net.send(self, self.switches[switch_id], msg)
        return req_id

    def fence_endpoint(self, endpoint_id: str, min_epoch: int,
                       allowed_shelves: tuple[str, ...]) -> int:
        req_id = self._next_req()
        msg = EpochFence(min_epoch, allowed_shelves, req_id)
        self._persist_outbox(req_id, endpoint_id, msg, "EpochFence")
        self.net.send(self, self.endpoints[endpoint_id], msg)
        return req_id

    def set_hold(self, scanner_id: str, bag_id: str, held: bool) -> int:
        req_id = self._next_req()
        msg = SetHold(bag_id, held, req_id)
        self._persist_outbox(req_id, scanner_id, msg, "SetHold")
        self.net.send(self, self.scanners[scanner_id], msg)
        return req_id

    def release_hold(self, scanner_id: str, bag_id: str) -> int:
        req_id = self._next_req()
        msg = ReleaseHold(bag_id, req_id)
        self._persist_outbox(req_id, scanner_id, msg, "ReleaseHold")
        self.net.send(self, self.scanners[scanner_id], msg)
        return req_id

    def _next_req(self) -> int:
        self._req_seq += 1
        return self._req_seq

    def _persist_outbox(self, req_id: int, target: str, msg, kind: str) -> None:
        self.wal.append({"event": "OUTBOX", "req_id": req_id, "target": target,
                         "kind": kind, "acked": False,
                         "payload": asdict(msg)})
        self.outbox[req_id] = (target, msg, False)

    # ------------------------------------------------- 未 Ack 周期重发
    def _resend_loop(self) -> None:
        for req_id, (target, msg, acked) in list(self.outbox.items()):
            if acked or msg is None:
                continue
            node = (self.switches.get(target) or self.endpoints.get(target)
                    or self.scanners.get(target))
            if node is None:
                continue
            self.net.send(self, node, msg)
        self.sim.schedule(2, self._resend_loop)

    # ------------------------------------------------- 故障与换轨回执
    def declare_belt_fault(self, belt_id: str, switch_id: str,
                           possible_switches: list[str],
                           reach_window: tuple[int, int]) -> dict:
        """支带故障：抬世代、出三类回执、尝试下发新路（不可达则重发）。"""
        new_epoch = self.epoch + 1
        self.wal.append({"event": "FAULT", "belt": belt_id,
                         "old_epoch": self.epoch, "new_epoch": new_epoch})
        self.epoch = new_epoch
        self.sim.log(f"[主台] ===== 支带 {belt_id} 故障，切换到世代 {new_epoch}"
                     f" =====")

        receipt = self._build_receipt(switch_id, possible_switches,
                                      reach_window, phase="INTERIM")
        self.sim.log(f"[主台] 换轨回执（断网中· interim）："
                     f"已过={[b['bag'] for b in receipt['confirmed']]}，"
                     f"仍可能持旧指令={[(b['bag'], b['may_pass_switches']) for b in receipt['possible_old']]}，"
                     f"需人接管={[b['bag'] for b in receipt['manual']]}")
        return receipt

    def final_receipt(self, switch_id: str, possible_switches: list[str],
                      reach_window: tuple[int, int]) -> dict:
        receipt = self._build_receipt(switch_id, possible_switches,
                                      reach_window, phase="FINAL")
        self.sim.log(f"[主台] 换轨回执（恢复后· final）："
                     f"已过={[b['bag'] for b in receipt['confirmed']]}，"
                     f"仍可能持旧指令={[(b['bag'], b['may_pass_switches']) for b in receipt['possible_old']]}，"
                     f"需人接管={[b['bag'] for b in receipt['manual']]}")
        return receipt

    def _build_receipt(self, switch_id: str, possible_switches: list[str],
                       reach_window: tuple[int, int], phase: str) -> dict:
        lo, hi = reach_window
        confirmed, possible_old, manual, held = [], [], [], []
        for bag_id, b in self.bags.items():
            if b["route_switch"] != switch_id and not b["fenced"]:
                continue
            entry = {"bag": bag_id, "epoch": b["token_epoch"],
                     "shelf": b["shelf"], "last_seen": b["last_seen"]}
            if b["divert"] is not None or (
                    b["result"] is not None and b["result"]["outcome"] == "SORTED"):
                confirmed.append({**entry, "direction":
                                  b["divert"] and b["divert"]["direction"]})
            elif b["held_at"] is not None:
                held.append({**entry, "held_at": b["held_at"]})
            elif b["state"] == MANUAL or b["fenced"]:
                manual.append({**entry, "reason": "已栅栏/已拒绝，无法核实"})
            elif b["last_seen"] is None and lo <= self.sim.now <= hi:
                # 理论可达窗口内却拿不到任何持久位置证据 -> 不能核实
                manual.append({**entry,
                               "reason": "无扫码/通过证据且处于可达窗口"})
            else:
                # 最后证据停在转辙口上游、且转辙口不可达：
                # 不得假定已安全换轨，列为仍可能持旧指令
                possible_old.append({**entry,
                                     "may_pass_switches": list(possible_switches)})
        receipt = {"phase": phase, "tick": self.sim.now, "switch": switch_id,
                   "epoch": self.epoch, "confirmed": confirmed,
                   "possible_old": possible_old, "manual": manual,
                   "held_rerouteable": held}
        self.wal.append({"event": "SWITCH_RECEIPT", **receipt})
        self.receipts.append(receipt)
        return receipt

    # ---------------------------------------------------------- 换新路
    def reroute_held(self, bag_id: str, new_shelf: str, switch_id: str,
                     new_direction: str, routes: dict[str, str],
                     fence_old: bool, new_epoch: int) -> None:
        """只允许对「持久扣住、未过转辙口、未栅栏」的袋派新路。"""
        b = self.bags[bag_id]
        if b["fenced"] or b["divert"] is not None:
            raise InvariantViolation(
                f"{bag_id} 可能已在旧路线通过转辙口，禁止重派新架")
        if b["held_at"] is None:
            raise InvariantViolation(
                f"{bag_id} 无持久扣住证据，禁止换轨（必须先确保物理停住）")
        b["token_epoch"] = new_epoch
        b["shelf"] = new_shelf
        b["route_direction"] = new_direction
        b["state"] = "REROUTED_HELD"
        self.wal.append({"event": "REROUTE", "bag_id": bag_id,
                         "old_epoch": new_epoch - 1, "new_epoch": new_epoch,
                         "new_shelf": new_shelf,
                         "switch": switch_id, "direction": new_direction})
        self.sim.log(f"[主台] 为扣住的 {bag_id} 派新路 -> {new_shelf}"
                     f"（世代{new_epoch}，{switch_id}/{new_direction}）")
        self.push_routes(switch_id, new_epoch, routes, fence_old)

    def mark_manual(self, bag_id: str, reason: str) -> None:
        b = self.bags[bag_id]
        if b["result"] is not None:
            return
        b["fenced"] = True
        b["state"] = MANUAL
        self.wal.append({"event": "MANUAL_MARK", "bag_id": bag_id,
                         "reason": reason})
        self.sim.log(f"[主台] {bag_id} 标记人工接管：{reason}")

    # ---------------------------------------------------------- 收报告
    def handle(self, msg, tick: int) -> None:
        if isinstance(msg, Ack):
            if msg.req_id in self.outbox:
                target, old, _ = self.outbox[msg.req_id]
                self.outbox[msg.req_id] = (target, old, msg.ok)
                self.wal.append({"event": "ACK", "req_id": msg.req_id,
                                 "source": msg.node, "ok": msg.ok,
                                 "detail": msg.detail})
                if not msg.ok:
                    self.sim.log(f"[主台] {msg.node} 拒绝请求 {msg.req_id}："
                                 f"{msg.detail}")
            return

        key = (self._source_of(msg), getattr(msg, "event_seq", -1))
        if key in self._seen_events:
            self.sim.log(f"[主台] 重复事件 {key} 幂等丢弃")
            return
        if isinstance(msg, ScanReport):
            self._seen_events.add(key)
            self.wal.append({"event": "EVIDENCE_SCAN", "source": msg.point,
                             "event_seq": msg.event_seq, "bag_id": msg.bag_id,
                             "epoch": msg.epoch, "tick": tick})
            self.bags[msg.bag_id]["last_seen"] = {"point": msg.point,
                                                  "tick": tick}
        elif isinstance(msg, HoldReport):
            self._seen_events.add(key)
            self.wal.append({"event": "EVIDENCE_HOLD", "source": msg.point,
                             "event_seq": msg.event_seq, "bag_id": msg.bag_id,
                             "tick": tick})
            b = self.bags[msg.bag_id]
            b["held_at"] = msg.point
            b["state"] = HELD
        elif isinstance(msg, DivertReport):
            self._seen_events.add(key)
            b = self.bags[msg.bag_id]
            if msg.accepted:
                self.wal.append({"event": "DIVERT_CONFIRMED",
                                 "source": self._source_of(msg),
                                 "event_seq": msg.event_seq,
                                 "bag_id": msg.bag_id,
                                 "direction": msg.direction, "epoch": msg.epoch,
                                 "tick": tick})
                b["divert"] = {"direction": msg.direction, "epoch": msg.epoch}
                b["fenced"] = True          # 已实际通过，永久禁止重派
                b["state"] = CONFIRMED
            else:
                self.wal.append({"event": "DIVERT_REJECTED",
                                 "source": self._source_of(msg),
                                 "event_seq": msg.event_seq,
                                 "bag_id": msg.bag_id, "epoch": msg.epoch,
                                 "tick": tick})
                b["fenced"] = True
                b["state"] = MANUAL
        elif isinstance(msg, SortReport):
            self._seen_events.add(key)
            self._commit_result(msg, tick)
        else:
            raise TypeError(f"主台无法处理 {type(msg).__name__}")

    def _commit_result(self, msg: SortReport, tick: int) -> None:
        if msg.bag_id not in self.bags:
            # 越权袋可能未经主台派发即抵达现场；其持久拒绝仍是合法终态，
            # 补建档并全程栅栏，绝不允许后续再为其派架
            self.wal.append({"event": "UNKNOWN_BAG", "source": msg.source,
                             "bag_id": msg.bag_id, "tick": tick})
            self.bags[msg.bag_id] = {
                "token_epoch": msg.epoch, "shelf": msg.shelf,
                "route_switch": None, "route_direction": None,
                "last_seen": None, "held_at": None, "divert": None,
                "result": None, "fenced": True, "state": MANUAL}
            self.sim.log(f"[主台] 收到未派发袋 {msg.bag_id} 的现场报告，"
                         f"补建档并栅栏")
        b = self.bags[msg.bag_id]
        if b["result"] is not None:
            prior = b["result"]
            if prior["outcome"] == msg.outcome and prior.get("shelf") == msg.shelf:
                self.sim.log(f"[主台] {msg.bag_id} 结果重复提交，幂等忽略")
                return
            raise InvariantViolation(
                f"{msg.bag_id} 试图产生第二个有效分拣结果："
                f"{prior} vs {msg.outcome}/{msg.shelf}")
        self.wal.append({"event": "RESULT", "source": self._source_of(msg),
                         "event_seq": msg.event_seq, "bag_id": msg.bag_id,
                         "outcome": msg.outcome, "shelf": msg.shelf,
                         "epoch": msg.epoch, "tick": tick})
        b["result"] = {"outcome": msg.outcome, "shelf": msg.shelf}
        b["fenced"] = True
        if msg.outcome == "SORTED":
            self.sim.log(f"[主台] ★ {msg.bag_id} 唯一分拣结果提交 -> "
                         f"{msg.shelf}")
        else:
            b["state"] = MANUAL
            self.sim.log(f"[主台] ★ {msg.bag_id} 终态：{msg.outcome}"
                         f"（{msg.detail}），转人工")

    @staticmethod
    def _source_of(msg) -> str:
        # DivertReport / SortReport 自带 source；Scan/Hold 用 point；Ack 用 node
        for attr in ("source", "point", "node"):
            v = getattr(msg, attr, None)
            if v:
                return v
        return "UNKNOWN"
