"""逻辑滚轴刻度（离散事件）模拟内核与消息网络。

时间只有整数 tick，不接任何实际硬件：袋在带面上的移动、扫码、转辙
都被建模成在未来 tick 触发的事件。控制消息走 Network，物理袋不走
网络；网络分区期间跨分区的控制消息一律丢弃（含「最后回执丢失」）。
"""
from __future__ import annotations

import heapq
from dataclasses import dataclass, field
from typing import Any, Callable

from storage import InvariantViolation  # noqa: F401  (供各节点模块复用)


# ---------------------------------------------------------------- 消息
@dataclass(frozen=True)
class RouteInstall:
    """主台 -> 转辙口：安装新世代路由表。"""
    epoch: int
    routes: dict[str, str]          # bag_id -> 目的方向
    fence_old: bool                 # True = 旧世代令牌一律拒绝
    req_id: int


@dataclass(frozen=True)
class EpochFence:
    """主台 -> 端点：永久拒绝低于授权世代的袋（授权范围抬升）。"""
    min_epoch: int
    allowed_shelves: tuple[str, ...]
    req_id: int


@dataclass(frozen=True)
class SetHold:
    """主台 -> 扫码点：扣住指定袋（换轨前防止其进入故障支带）。"""
    bag_id: str
    held: bool
    req_id: int


@dataclass(frozen=True)
class ReleaseHold:
    """主台 -> 扫码点：放行被扣住的袋。"""
    bag_id: str
    req_id: int


@dataclass(frozen=True)
class DivertReport:
    """转辙口 -> 主台：袋实际通过转辙口的报告（迟到也以此消息表达）。"""
    source: str
    bag_id: str
    direction: str
    epoch: int
    event_seq: int                  # 转辙口本地 WAL 序号，幂等键
    accepted: bool                  # False = 因世代/授权被拒绝


@dataclass(frozen=True)
class SortReport:
    """端点 -> 主台：袋已被关联到某个架（或被持久拒绝）。"""
    source: str
    bag_id: str
    shelf: str | None
    epoch: int
    event_seq: int
    outcome: str                    # SORTED / REJECT_FENCED / REJECT_SCOPE
    detail: str = ""


@dataclass(frozen=True)
class HoldReport:
    """扫码点 -> 主台：袋被扣在该点。"""
    bag_id: str
    point: str
    event_seq: int


@dataclass(frozen=True)
class ScanReport:
    """扫码点 -> 主台：袋经过该点并已放行（位置证据）。"""
    bag_id: str
    point: str
    epoch: int
    event_seq: int


@dataclass(frozen=True)
class Ack:
    """节点 -> 主台：控制指令处理回执。"""
    node: str
    kind: str
    req_id: int
    ok: bool
    detail: str = ""


MESSAGE_TYPES = (
    RouteInstall, EpochFence, SetHold, ReleaseHold,
    DivertReport, SortReport, HoldReport, ScanReport, Ack,
)


# ------------------------------------------------------------- 模拟内核
class Sim:
    def __init__(self) -> None:
        self.now: int = 0
        self._q: list[tuple[int, int, Callable[[], None]]] = []
        self._tie = 0
        self.trace: list[str] = []

    def schedule(self, delay: int, fn: Callable[[], None]) -> None:
        assert delay >= 0
        self._tie += 1
        heapq.heappush(self._q, (self.now + delay, self._tie, fn))

    def run(self, until: int, on_tick: Callable[[int], None] | None = None) -> None:
        while self._q and self.now <= until:
            tick, _, fn = heapq.heappop(self._q)
            self.now = tick
            if tick > until:
                return
            if on_tick is not None:
                on_tick(tick)
            fn()

    def log(self, text: str) -> None:
        line = f"t={self.now:>2}  {text}"
        self.trace.append(line)
        print(line)


# ---------------------------------------------------------------- 网络
class Network:
    """带分区故障的消息层。分区内通信始终可用，跨分区消息直接丢弃。"""

    def __init__(self, sim: Sim):
        self.sim = sim
        self.partitioned: set[str] = set()       # 处于断网侧的节点 id
        self.crashed: set[str] = set()           # 崩溃中的节点（不收消息）
        self.dropped = 0
        self.delivered = 0

    def _reachable(self, sender: Any, recipient: Any) -> bool:
        if recipient.node_id in self.crashed:
            return False
        p_sender = sender.node_id in self.partitioned
        p_recv = recipient.node_id in self.partitioned
        return p_sender == p_recv

    def send(self, sender: Any, recipient: Any, msg: Any, delay: int = 1) -> None:
        if not self._reachable(sender, recipient):
            self.dropped += 1
            self.sim.log(
                f"[网络] {sender.node_id} -> {recipient.node_id} "
                f"{type(msg).__name__} 丢弃（断网/对端崩溃）"
            )
            return

        def deliver() -> None:
            # 投递时再次检查：期间又发生分区/崩溃也算丢失
            if not self._reachable(sender, recipient):
                self.dropped += 1
                self.sim.log(
                    f"[网络] {sender.node_id} -> {recipient.node_id} "
                    f"{type(msg).__name__} 投递时丢失"
                )
                return
            self.delivered += 1
            recipient.handle(msg, self.sim.now)

        self.sim.schedule(delay, deliver)
