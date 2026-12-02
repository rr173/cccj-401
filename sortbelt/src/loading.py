"""排车与封车：分馆运输袋的装车计划、扫码装卸、封车清单与持久恢复。

本模块是在原自动分拣模拟器（``main.py`` / ``nodes.py`` 那套事件溯源分拣
流程）之上新增的「装车场」子系统，仍然全部是逻辑模拟，不接任何硬件。

它消费分拣主台的成功落架事实（``landed`` 回调，通常接
``MainStation.bags[bid]["result"] == SORTED``）：只有订单的**全部**待装袋
都在主台拿到成功落架结果后，该订单才允许进入排车。

领域规则（与需求逐条对应）
--------------------------
1. 订单 ``Order``：单号、优先级（整数，**数值越小优先级越高**，1 最高）、
   目的分馆、一组必须同车交付的袋号；袋号不能同时属于两张未交付订单
   （登记时强校验，封车交付后的订单不再占用袋号）。
2. 袋有正整数重量（登记订单时逐袋给出）。
3. 车辆 ``TruckSpec``：车号、依次停靠且不重复的分馆、总限重、各货道容量。
4. 货道是**单端装卸的栈**：状态 ``stack`` 为 list，下标 0 是最里侧（深端），
   末尾是最外侧（车门端）。装车扫码把袋放到「指定货道的最外侧」= append，
   新袋成为新的最外侧；卸袋只能取「任一货道最外侧的袋」= pop。
   因此同一货道里先装的在里、后装的在外，卸货时后装的先取出。
   为保证车到某分馆时该馆袋可直接取出、不必搬走后续分馆的袋，每条货道
   的装袋顺序（里→外）其停靠序号必须单调不增：**最晚停靠馆的袋最先装
   （在里），最先停靠馆的袋最后装（在外）**。
5. 排车贪心：可排订单按 ``(优先级升序, 单号自然升序)`` 处理；只要能在
   保住前面已纳入订单的前提下为本单整单（所有袋同一辆车）安排，就必须
   纳入。重新排车时，前面订单**尚未装车**的安排可以全部改变；已经实物
   装入的袋固定在原车、原货道、原位置（锚点），且某订单只要还有已装袋
   在某车上，其余下袋只能装这辆车；只有该单所有已装袋都卸下后才可换车。
6. 装车扫码必须与当前有效装车单相符（车/货道/袋/该货道下一装袋位），
   并实际 append 到最外侧。
7. 封车前可扫码卸任一货道最外侧袋；卸袋后自动重新排车，未装的旧指令
   随之失效（新计划 revision 递增，旧计划不再是有效装车单）。
8. 封车以车上实物为准：车上只要有某订单的袋而该单未装齐，一律拒绝；
   完全未开始装的订单可留待下一车。成功封车产出按停车次序列出实装袋号
   与订单的清单，封存的车与袋退出后续排车。
9. 装车 / 卸袋 / 封车都带 ``op_id``（操作编号）：同一编号重送只返回
   首次结果，绝不重复改变实物状态。所有登记、计划、装卸、封车、操作
   去重键都写本装车台自己的 WAL；重启重放后恢复实际装卸进度、最新有效
   装车单和已签发封车清单。
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Callable, Optional

from storage import DurableLog, InvariantViolation  # noqa: F401  (复用异常体系)


class LoadingError(RuntimeError):
    """排车/装车/卸袋/封车业务规则被破坏（扫码不符、容量、顺序、未装齐等）。"""


class SealRejected(LoadingError):
    """封车被实物校验拒绝（订单未装齐或卸货顺序被破坏）；不产生封车事件。"""


# ------------------------------------------------------------- 数据模型
def natural_key(text: str):
    """单号/车号/货道号的自然排序键：``O-101`` < ``O-2`` 这类也按数字段比。"""
    parts = re.findall(r"\d+|\D+", str(text))
    return tuple((0, int(p)) if p.isdigit() else (1, p) for p in parts)


@dataclass(frozen=True)
class Order:
    order_id: str
    priority: int                 # 数值越小优先级越高
    branch: str                    # 目的分馆 id
    bags: tuple[str, ...]         # 必须同车交付的袋号（有序、唯一）
    weights: dict[str, int]       # 袋号 -> 正整数重量

    def __post_init__(self) -> None:
        if not self.order_id:
            raise LoadingError("订单号不能为空")
        if not isinstance(self.priority, int) or self.priority < 1:
            raise LoadingError(f"订单 {self.order_id} 优先级必须是正整数")
        if not self.branch:
            raise LoadingError(f"订单 {self.order_id} 缺少目的分馆")
        if not self.bags:
            raise LoadingError(f"订单 {self.order_id} 至少要有一个袋")
        if len(set(self.bags)) != len(self.bags):
            raise LoadingError(f"订单 {self.order_id} 袋号重复")
        for b in self.bags:
            w = self.weights.get(b)
            if not isinstance(w, int) or isinstance(w, bool) or w <= 0:
                raise LoadingError(f"袋 {b} 的重量必须是正整数，得到 {w!r}")


@dataclass(frozen=True)
class LaneSpec:
    lane_id: str
    capacity: int                 # 该货道可容纳的袋数（一位一袋）

    def __post_init__(self) -> None:
        if not self.lane_id:
            raise LoadingError("货道号不能为空")
        if not isinstance(self.capacity, int) or self.capacity <= 0:
            raise LoadingError(f"货道 {self.lane_id} 容量必须是正整数")


@dataclass(frozen=True)
class TruckSpec:
    truck_id: str
    stops: tuple[str, ...]        # 依次停靠、不重复的分馆
    lanes: tuple[LaneSpec, ...]
    weight_limit: int

    def __post_init__(self) -> None:
        if not self.truck_id:
            raise LoadingError("车号不能为空")
        if not self.stops:
            raise LoadingError(f"车辆 {self.truck_id} 至少要有一个停靠分馆")
        if len(set(self.stops)) != len(self.stops):
            raise LoadingError(f"车辆 {self.truck_id} 停靠分馆重复：{self.stops}")
        if not self.lanes:
            raise LoadingError(f"车辆 {self.truck_id} 至少要有一条货道")
        if len({l.lane_id for l in self.lanes}) != len(self.lanes):
            raise LoadingError(f"车辆 {self.truck_id} 货道号重复")
        if not isinstance(self.weight_limit, int) or self.weight_limit <= 0:
            raise LoadingError(f"车辆 {self.truck_id} 总限重必须是正整数")

    def stop_rank(self, branch: str) -> Optional[int]:
        """分馆在停靠序列中的序号（0 基；先停靠=0），不停靠返回 None。"""
        try:
            return self.stops.index(branch)
        except ValueError:
            return None

    def lane(self, lane_id: str) -> Optional[LaneSpec]:
        for l in self.lanes:
            if l.lane_id == lane_id:
                return l
        return None


@dataclass
class WaitingOrder:
    order_id: str
    reason_code: str
    detail: str


@dataclass
class Plan:
    """一次排车签发的有效装车单。

    sequences[truck_id][lane_id] = 该货道**从里到外**的装袋顺序（即扫码
    装车的先后顺序；列表前缀是已在货道里的锚点袋，后缀是本次待装袋）。
    """
    revision: int
    greedy_order: list[str]
    accepted: list[str]
    sequences: dict[str, dict[str, list[str]]]
    waiting: list[WaitingOrder] = field(default_factory=list)

    def locate(self, bag_id: str) -> Optional[tuple[str, str, int]]:
        """返回某袋在本单中的 (车号, 货道号, 装袋序号 0 基)；不在单上返回 None。"""
        for tid, lanes in self.sequences.items():
            for lid, seq in lanes.items():
                if bag_id in seq:
                    return tid, lid, seq.index(bag_id)
        return None

    def next_instruction(self, truck_id: str, lane_id: str,
                          loaded: list[str]) -> Optional[str]:
        """给定货道当前实物栈（里→外），本单下一个应装的袋。"""
        seq = self.sequences.get(truck_id, {}).get(lane_id)
        if seq is None:
            return None
        return seq[len(loaded)] if len(loaded) < len(seq) else None


@dataclass
class StopDelivery:
    stop_index: int               # 1 基停靠次序
    branch: str
    orders: list[str]
    bags: list[str]               # 到站可直接取出的顺序（按货道号、货道内外）
    bag_lanes: list[str]


# ------------------------------------------------------------- 求解器
class _Failure:
    def __init__(self, code: str, detail: str) -> None:
        self.code = code
        self.detail = detail

    def __repr__(self) -> str:  # pragma: no cover - 调试辅助
        return f"_Failure({self.code}, {self.detail})"


def _pack_truck(t: TruckSpec, todo: list[str], yard: "LoadingYard",
                anchors: dict[str, list[str]]) -> "list[list[str]] | _Failure":
    """把一辆车上所有「尚未实物装入」的袋分配到各货道，并给出每道里→外顺序。

    锚点 ``anchors[lane]`` 是已在货道里的栈（里→外）。可行条件：
      * 总重量（锚点+待装）≤ 车总限重；
      * 每道袋数 ≤ 容量；
      * 单端 LIFO：锚点栈自身停靠序号单调不增，且新 appended 的袋停靠序号
        都不大于锚点最外侧袋的序号（这样按停靠序卸货才不会被后续馆袋挡住）。
    """
    lane_ids = [l.lane_id for l in t.lanes]
    caps = {l.lane_id: l.capacity for l in t.lanes}
    bag_order = yard.bag_to_order

    def weight(b: str) -> int:
        return yard.orders[bag_order[b]].weights[b]

    def rank(b: str) -> int:
        return t.stop_rank(yard.orders[bag_order[b]].branch)  # type: ignore[return-value]

    anchored_w = sum(weight(b) for st in anchors.values() for b in st)
    todo_w = sum(weight(b) for b in todo)
    if anchored_w + todo_w > t.weight_limit:
        return _Failure("WEIGHT",
                        f"{t.truck_id} 总重 {anchored_w + todo_w} 超过限重 "
                        f"{t.weight_limit}（已装 {anchored_w} + 待装 {todo_w}）")

    free_slots = sum(caps[l] - len(anchors[l]) for l in lane_ids)
    if len(todo) > free_slots:
        return _Failure("CAPACITY",
                        f"{t.truck_id} 货道剩余位 {free_slots} 不足，待装 {len(todo)} 袋")

    # 每条货道锚点最外侧袋的停靠序号 = 该道允许新袋达到的最高停靠序号
    ceiling: dict[str, int] = {}
    for lid in lane_ids:
        st = anchors[lid]
        if st:
            ranks = [rank(b) for b in st]
            if any(ranks[i] < ranks[i + 1] for i in range(len(ranks) - 1)):
                raise LoadingError(
                    f"实物锚点卸货顺序已破坏：{t.truck_id}/{lid} 栈(里→外)"
                    f"停靠序号={ranks}，无法继续排车")
            ceiling[lid] = ranks[-1]
        else:
            ceiling[lid] = 10**9

    bag_rank = {b: rank(b) for b in todo}
    bags_sorted = sorted(
        todo,
        key=lambda b: (-bag_rank[b], natural_key(bag_order[b]), natural_key(b)))
    assign: dict[str, list[str]] = {l: [] for l in lane_ids}
    counts = {l: len(anchors[l]) for l in lane_ids}
    lane_order = sorted(lane_ids, key=natural_key)

    def dfs(i: int) -> bool:
        if i == len(bags_sorted):
            return True
        b = bags_sorted[i]
        r = bag_rank[b]
        for lid in lane_order:
            if counts[lid] >= caps[lid]:
                continue
            if r > ceiling[lid]:
                continue
            assign[lid].append(b)
            counts[lid] += 1
            if dfs(i + 1):
                return True
            assign[lid].pop()
            counts[lid] -= 1
        return False

    if dfs(0):
        sequences: list[list[str]] = []
        for lid in lane_ids:
            appended = sorted(
                assign[lid],
                key=lambda b: (-bag_rank[b],
                               natural_key(bag_order[b]), natural_key(b)))
            sequences.append(list(anchors[lid]) + appended)
        return sequences

    # 带顺序约束无解：用独立状态放宽 LIFO 再试，以区分「容量不足」与
    # 「卸货顺序冲突」；诊断信息直接基于不可变的锚点栈计算。
    rcounts = {l: len(anchors[l]) for l in lane_ids}

    def relaxed_dfs(i: int) -> bool:
        if i == len(bags_sorted):
            return True
        b = bags_sorted[i]
        for lid in lane_order:
            if rcounts[lid] >= caps[lid]:
                continue
            rcounts[lid] += 1
            if relaxed_dfs(i + 1):
                return True
            rcounts[lid] -= 1
        return False

    if relaxed_dfs(0):
        blocked: list[str] = []
        for b in bags_sorted:
            r = bag_rank[b]
            branch = yard.orders[bag_order[b]].branch
            for lid in lane_order:
                if len(anchors[lid]) >= caps[lid]:
                    continue                       # 锚点已占满该道
                if r <= ceiling[lid]:
                    continue                       # 顺序允许
                top_bag = anchors[lid][-1]
                top_oid = bag_order[top_bag]
                top_branch = yard.orders[top_oid].branch
                blocked.append(
                    f"{b}（{branch}馆·第{r + 1}停）不能放进 {lid} 的空余位："
                    f"该道最外侧已是第{ceiling[lid] + 1}停 {top_branch}馆的已装袋 "
                    f"{top_bag}，把第{r + 1}停的袋装到它外侧会在到站时挡住先停靠馆")
                break
        return _Failure("LIFO_ORDER",
                        f"{t.truck_id} 有空位/限重但单端卸货顺序冲突："
                        + "；".join(blocked[:3]))
    return _Failure("CAPACITY", f"{t.truck_id} 货道容量无法分配待装袋")


def solve_assignment(orders: list[Order], yard: "LoadingYard"):
    """为给定订单集合求一个满足全部硬约束的整单安排。

    成功返回 ``{truck_id: {lane_id: [里→外装袋顺序]}}``（含锚点前缀）；
    失败返回 ``_Failure``。订单→车的分配做回溯（已装袋订单被锚点钉死在
    原车上），车→货道的装箱由 ``_pack_truck`` 求解。
    """
    active = {tid: t for tid, t in yard.trucks.items()
              if tid not in yard.sealed_trucks}
    bag_order = yard.bag_to_order

    anchors: dict[str, dict[str, list[str]]] = {}
    loaded_truck: dict[str, str] = {}
    order_anchor_truck: dict[str, str] = {}
    for tid, t in active.items():
        anchors[tid] = {}
        for ls in t.lanes:
            st = list(yard.stacks.get(tid, {}).get(ls.lane_id, []))
            anchors[tid][ls.lane_id] = st
            for b in st:
                loaded_truck[b] = tid
                oid = bag_order.get(b)
                if oid is not None:
                    if oid in order_anchor_truck and \
                            order_anchor_truck[oid] != tid:
                        raise LoadingError(
                            f"订单 {oid} 的已装袋分布在两辆车上，违反同车约束")
                    order_anchor_truck[oid] = tid

    info: dict[str, tuple[Order, list[str], list[str]]] = {}
    for o in orders:
        pinned = order_anchor_truck.get(o.order_id)
        todo = [b for b in o.bags if b not in loaded_truck]
        if pinned is not None:
            t = active.get(pinned)
            if t is None:
                return _Failure("TRUCK_SEALED",
                                f"订单 {o.order_id} 的已装袋在已封车 {pinned} 上")
            if o.branch not in t.stops:
                return _Failure("STOP_MISMATCH",
                                f"订单 {o.order_id} 目的馆 {o.branch} 不在已装车辆 "
                                f"{pinned} 的停靠序列 {t.stops} 中")
            candidates = [pinned]
        else:
            candidates = [tid for tid in sorted(active, key=natural_key)
                          if active[tid].stop_rank(o.branch) is not None]
            if not candidates:
                return _Failure("NO_STOP",
                                f"没有未封存车辆停靠分馆 {o.branch}")
        info[o.order_id] = (o, candidates, todo)

    assignment: dict[str, str] = {}
    last_failure: Optional[_Failure] = None

    def leaf() -> "dict[str, dict[str, list[str]]] | _Failure":
        nonlocal last_failure
        sequences: dict[str, dict[str, list[str]]] = {}
        for tid in sorted(active, key=natural_key):
            todo = [b for oid, ttid in assignment.items()
                    if ttid == tid for b in info[oid][2]]
            if not todo and not any(anchors[tid].values()):
                continue
            res = _pack_truck(active[tid], todo, yard, anchors[tid])
            if isinstance(res, _Failure):
                last_failure = res
                return res
            sequences[tid] = {
                ls.lane_id: seq for ls, seq in
                zip(active[tid].lanes, res)}
        return sequences

    def dfs_orders(i: int):
        nonlocal last_failure
        if i == len(orders):
            return leaf()
        o = orders[i]
        _, candidates, _ = info[o.order_id]
        for tid in candidates:
            assignment[o.order_id] = tid
            res = dfs_orders(i + 1)
            if res is not None and not isinstance(res, _Failure):
                return res
            if isinstance(res, _Failure):
                last_failure = res
        assignment.pop(o.order_id, None)
        return last_failure if last_failure is not None else _Failure(
            "NO_FEASIBLE", "不存在满足约束的整单安排")

    return dfs_orders(0)


# ------------------------------------------------------------- 装车台
class LoadingYard:
    """装车场调度台：登记、排车、扫码装卸、封车，全部状态进自己的 WAL。"""

    def __init__(self, wal: DurableLog,
                 landed: Optional[Callable[[str], bool]] = None,
                 sim=None) -> None:
        self.wal = wal
        self.sim = sim
        self.landed = landed or (lambda _b: True)
        self.orders: dict[str, Order] = {}
        self.trucks: dict[str, TruckSpec] = {}
        # stacks[truck][lane] = 实物栈，里→外（末尾=最外侧）
        self.stacks: dict[str, dict[str, list[str]]] = {}
        self.sealed_trucks: dict[str, "SealManifest"] = {}
        self.seals: list["SealManifest"] = []
        self.current_plan: Optional[Plan] = None
        self.revision = 0
        self.op_index: dict[str, dict] = {}     # op_id -> 首次成功事件
        self.trace: list[str] = []
        self._rebuild()

    # ------------------------------------------------------- 日志/重放
    def log(self, text: str) -> None:
        self.trace.append(text)
        if self.sim is not None:
            self.sim.log(text)          # 带逻辑 tick 前缀输出
        else:
            print(f"[装车台] {text}")

    def _rebuild(self) -> None:
        for e in self.wal.replay():
            name = e["event"]
            if name == "ORDER_REGISTERED":
                self.orders[e["order_id"]] = Order(
                    e["order_id"], e["priority"], e["branch"],
                    tuple(e["bags"]), dict(e["weights"]))
            elif name == "TRUCK_REGISTERED":
                t = TruckSpec(
                    e["truck_id"], tuple(e["stops"]),
                    tuple(LaneSpec(l["lane_id"], l["capacity"])
                          for l in e["lanes"]),
                    e["weight_limit"])
                self.trucks[t.truck_id] = t
                self.stacks.setdefault(t.truck_id,
                                       {l.lane_id: [] for l in t.lanes})
            elif name == "PLAN_ISSUED":
                self.revision = max(self.revision, e["revision"])
                self.current_plan = Plan(
                    e["revision"], list(e["greedy_order"]),
                    list(e["accepted"]),
                    {t: {l: list(seq) for l, seq in lanes.items()}
                     for t, lanes in e["plan"].items()},
                    [WaitingOrder(w["order_id"], w["reason_code"], w["detail"])
                     for w in e.get("waiting", [])])
            elif name in ("BAG_LOADED", "BAG_UNLOADED"):
                tid, lid, bid = e["truck_id"], e["lane_id"], e["bag_id"]
                self.stacks.setdefault(tid, {}).setdefault(lid, [])
                st = self.stacks[tid][lid]
                if name == "BAG_LOADED":
                    st.append(bid)
                else:
                    if not st or st[-1] != bid:
                        # WAL 是本台自己写的，正常不会发生；发生说明日志损坏
                        raise InvariantViolation(
                            f"重放卸袋事件与实物栈不符：{tid}/{lid} 栈={st} 卸 {bid}")
                    st.pop()
                self.op_index[e["op_id"]] = dict(e)
            elif name == "TRUCK_SEALED":
                m = SealManifest.from_dict(e["manifest"])
                self.sealed_trucks[m.truck_id] = m
                self.seals.append(m)
                self.op_index[e["op_id"]] = dict(e)
            # 其它事件（如未来扩展）忽略

    @property
    def bag_to_order(self) -> dict[str, str]:
        """当前登记订单的袋→订单映射（含已交付订单，供重量/分支查询）。"""
        out: dict[str, str] = {}
        for o in self.orders.values():
            for b in o.bags:
                out[b] = o.order_id
        return out

    def delivered_order_ids(self) -> set[str]:
        done: set[str] = set()
        for m in self.seals:
            done.update(m.order_ids)
        return done

    # ------------------------------------------------------- 登记
    def register_order(self, order_id: str, priority: int, branch: str,
                       bags: list[str], weights: dict[str, int]) -> Order:
        if order_id in self.orders:
            raise LoadingError(f"订单 {order_id} 已登记")
        o = Order(order_id, priority, branch, tuple(bags), dict(weights))
        delivered = self.delivered_order_ids()
        for b in o.bags:
            owner = self.bag_to_order.get(b)
            if owner is not None and owner not in delivered:
                raise LoadingError(
                    f"袋 {b} 已属于未交付订单 {owner}，不能再分配给 {order_id}")
        self.wal.append({"event": "ORDER_REGISTERED", "order_id": o.order_id,
                         "priority": o.priority, "branch": o.branch,
                         "bags": list(o.bags), "weights": o.weights})
        self.orders[o.order_id] = o
        self.log(f"登记订单 {o.order_id}：优先级 P{o.priority}，目的 {o.branch} 馆，"
                 f"袋 {list(o.bags)}，总重 {sum(o.weights[b] for b in o.bags)}")
        return o

    def register_truck(self, truck_id: str, stops: list[str],
                       lanes: list[tuple[str, int] | dict],
                       weight_limit: int) -> TruckSpec:
        if truck_id in self.trucks:
            raise LoadingError(f"车辆 {truck_id} 已登记")
        lane_specs = tuple(
            LaneSpec(l[0], l[1]) if isinstance(l, (tuple, list))
            else LaneSpec(l["lane_id"], l["capacity"]) for l in lanes)
        t = TruckSpec(truck_id, tuple(stops), lane_specs, weight_limit)
        self.wal.append({"event": "TRUCK_REGISTERED", "truck_id": t.truck_id,
                        "stops": list(t.stops),
                        "lanes": [{"lane_id": l.lane_id, "capacity": l.capacity}
                                  for l in t.lanes],
                        "weight_limit": t.weight_limit})
        self.trucks[t.truck_id] = t
        self.stacks[t.truck_id] = {l.lane_id: [] for l in t.lanes}
        self.log(f"登记车辆 {t.truck_id}：停靠序列 {'→'.join(t.stops)}，"
                 f"限重 {t.weight_limit}，货道 "
                 + ", ".join(f"{l.lane_id}×{l.capacity}" for l in t.lanes))
        return t

    # ------------------------------------------------------- 排车
    def eligible_orders(self) -> list[Order]:
        """已登记、未交付且**全部袋都拿到成功落架结果**的订单。"""
        done = self.delivered_order_ids()
        return [o for o in self.orders.values()
                if o.order_id not in done
                and all(self.landed(b) for b in o.bags)]

    def not_ready_orders(self) -> list[tuple[Order, list[str]]]:
        done = self.delivered_order_ids()
        out = []
        for o in self.orders.values():
            if o.order_id in done:
                continue
            missing = [b for b in o.bags if not self.landed(b)]
            if missing:
                out.append((o, missing))
        return out

    def plan(self) -> Plan:
        """执行一次排车（贪心 + 整单可行性求解），签发新 revision 装车单。"""
        ready = sorted(self.eligible_orders(),
                       key=lambda o: (o.priority, natural_key(o.order_id)))
        greedy_order = [o.order_id for o in ready]
        accepted: list[Order] = []
        waiting: list[WaitingOrder] = []
        for o in ready:
            trial = accepted + [o]
            res = solve_assignment(trial, self)
            if not isinstance(res, _Failure):
                accepted.append(o)
                self.log(f"排车纳入 {o.order_id}（P{o.priority}→{o.branch}）："
                         f"保住前 {len(accepted) - 1} 单后仍可整单安排")
            else:
                waiting.append(WaitingOrder(o.order_id, res.code, res.detail))
                self.log(f"排车等待 {o.order_id}（P{o.priority}→{o.branch}）："
                         f"无法纳入——[{res.code}] {res.detail}")

        final = solve_assignment(accepted, self) if accepted else None
        if accepted and isinstance(final, _Failure):  # 理论不可达
            raise LoadingError(f"已纳入订单最终求解失败：{final.detail}")
        sequences = final if isinstance(final, dict) else {}

        self.revision += 1
        plan = Plan(self.revision, greedy_order,
                    [o.order_id for o in accepted], sequences, waiting)
        self.wal.append({
            "event": "PLAN_ISSUED", "revision": plan.revision,
            "greedy_order": plan.greedy_order, "accepted": plan.accepted,
            "waiting": [{"order_id": w.order_id, "reason_code": w.reason_code,
                         "detail": w.detail} for w in plan.waiting],
            "plan": plan.sequences})
        self.current_plan = plan
        self.log(f"===== 签发装车单 rev{plan.revision}：纳入 {len(plan.accepted)} 单，"
                 f"等待 {len(plan.waiting)} 单 =====")
        return plan

    # ------------------------------------------------------- 扫码装车
    def load_bag(self, op_id: str, truck_id: str, lane_id: str,
                 bag_id: str) -> dict:
        """装车扫码（带操作编号幂等）。必须与当前装车单的下一装袋位相符。"""
        cached = self._op_replay(op_id, "LOAD", truck_id, lane_id, bag_id)
        if cached is not None:
            return cached

        t = self._active_truck(truck_id)
        lane = t.lane(lane_id)
        if lane is None:
            raise LoadingError(f"车辆 {truck_id} 没有货道 {lane_id}")
        if self.current_plan is None:
            raise LoadingError("尚无有效装车单，请先排车")
        loc = self.current_plan.locate(bag_id)
        if loc is None:
            raise LoadingError(f"扫码袋 {bag_id} 不在当前装车单 rev{self.current_plan.revision} 上")
        p_tid, p_lid, _ = loc
        if (p_tid, p_lid) != (truck_id, lane_id):
            raise LoadingError(
                f"装车扫码不符：{bag_id} 装车单指定 {p_tid}/{p_lid}，"
                f"现场扫到 {truck_id}/{lane_id}")
        st = self.stacks[truck_id][lane_id]
        expected = self.current_plan.next_instruction(truck_id, lane_id, st)
        if expected != bag_id:
            raise LoadingError(
                f"装车顺序不符：{truck_id}/{lane_id} 下一应装 {expected}，"
                f"本次扫码 {bag_id}（货道当前 {st}）")
        if len(st) >= lane.capacity:
            raise LoadingError(f"货道 {truck_id}/{lane_id} 已满")
        for tid2, lanes in self.stacks.items():
            for lid2, st2 in lanes.items():
                if bag_id in st2:
                    raise LoadingError(f"袋 {bag_id} 已在 {tid2}/{lid2}，不能重复装车")

        rec = self.wal.append({"event": "BAG_LOADED", "op_id": op_id,
                               "truck_id": truck_id, "lane_id": lane_id,
                               "bag_id": bag_id})
        st.append(bag_id)
        receipt = {"op_id": op_id, "kind": "LOAD", "truck_id": truck_id,
                   "lane_id": lane_id, "bag_id": bag_id,
                   "slot_inner_index": len(st) - 1,
                   "outermost": st[-1] == bag_id, "replayed": False,
                   "wal_seq": rec["seq"]}
        self.op_index[op_id] = {
            "seq": rec["seq"], "event": "BAG_LOADED", "op_id": op_id,
            "truck_id": truck_id, "lane_id": lane_id, "bag_id": bag_id}
        self.log(f"扫码装车 {bag_id} -> {truck_id}/{lane_id} 最外侧"
                 f"（该道里→外现为 {st}）op={op_id}")
        return receipt

    # ------------------------------------------------------- 扫码卸袋
    def unload_bag(self, op_id: str, truck_id: str, lane_id: str,
                   bag_id: str) -> dict:
        """封车前卸任一货道最外侧袋（幂等）；卸完自动重新排车。"""
        cached = self._op_replay(op_id, "UNLOAD", truck_id, lane_id, bag_id)
        if cached is not None:
            return cached

        t = self._active_truck(truck_id)
        if t.lane(lane_id) is None:
            raise LoadingError(f"车辆 {truck_id} 没有货道 {lane_id}")
        st = self.stacks[truck_id][lane_id]
        if not st:
            raise LoadingError(f"{truck_id}/{lane_id} 货道为空，无袋可卸")
        if st[-1] != bag_id:
            raise LoadingError(
                f"卸袋扫码不符：{truck_id}/{lane_id} 最外侧是 {st[-1]}，"
                f"扫码为 {bag_id}（只能卸最外侧袋）")

        new_rev = self.revision + 1
        rec = self.wal.append({"event": "BAG_UNLOADED", "op_id": op_id,
                               "truck_id": truck_id, "lane_id": lane_id,
                               "bag_id": bag_id, "plan_revision": new_rev})
        st.pop()
        self.op_index[op_id] = {
            "seq": rec["seq"], "event": "BAG_UNLOADED", "op_id": op_id,
            "truck_id": truck_id, "lane_id": lane_id, "bag_id": bag_id,
            "plan_revision": new_rev}
        self.log(f"扫码卸袋 {bag_id} <- {truck_id}/{lane_id} 最外侧"
                 f"（该道里→外现为 {st}）op={op_id}；旧未装指令失效，重新排车")
        plan = self.plan()
        receipt = {"op_id": op_id, "kind": "UNLOAD", "truck_id": truck_id,
                   "lane_id": lane_id, "bag_id": bag_id,
                   "plan_revision": plan.revision, "replayed": False,
                   "wal_seq": rec["seq"]}
        return receipt

    # ------------------------------------------------------- 封车
    def seal_truck(self, op_id: str, truck_id: str) -> "SealManifest":
        """用车上实物封车：订单未装齐或顺序被破坏则拒绝（幂等）。"""
        if op_id in self.op_index:
            rec = self.op_index[op_id]
            if rec["event"] != "TRUCK_SEALED" or rec["truck_id"] != truck_id:
                raise LoadingError(f"操作编号 {op_id} 已用于其它操作，不能重送封车")
            m = self.sealed_trucks[truck_id]
            self.log(f"封车操作 {op_id} 重送：返回已签发清单 {m.manifest_id}"
                     f"（幂等，不重复封车）")
            return m

        t = self.trucks.get(truck_id)
        if t is None:
            raise LoadingError(f"车辆 {truck_id} 未登记")
        if truck_id in self.sealed_trucks:
            raise LoadingError(f"车辆 {truck_id} 已封车（清单 "
                               f"{self.sealed_trucks[truck_id].manifest_id}），不能重复封车")

        stacks = self.stacks[truck_id]
        on_truck: dict[str, list[str]] = {}
        for lid, st in stacks.items():
            for b in st:
                on_truck.setdefault(self.bag_to_order[b], []).append(b)

        # 1) 车上任何订单必须整单装齐
        missing_lines = []
        for oid, bags_on in on_truck.items():
            o = self.orders[oid]
            absent = [b for b in o.bags if b not in
                      {x for st in stacks.values() for x in st}]
            if absent:
                missing_lines.append(
                    f"订单 {oid}（{o.branch}馆）已在车上 {sorted(set(bags_on))}，"
                    f"但缺袋 {absent}")
        if missing_lines:
            raise SealRejected(
                f"封车被拒绝：{truck_id} 上有订单未装齐——" + "；".join(missing_lines)
                + "（未开始装的订单可留待下一车）")

        # 2) 实物卸货顺序校验（防御性：计划与扫码已保证，封车再核一次实物）
        for lid, ls in ((l.lane_id, l) for l in t.lanes):
            st = stacks[lid]
            ranks = [t.stop_rank(self.orders[self.bag_to_order[b]].branch)
                     for b in st]
            if any(ranks[i] < ranks[i + 1] for i in range(len(ranks) - 1)):
                raise SealRejected(
                    f"封车被拒绝：{truck_id}/{lid} 实物卸货顺序冲突，"
                    f"停靠序号(里→外)={ranks}，到站无法直接取袋")

        manifest = self._build_manifest(t, stacks, op_id)
        self.wal.append({"event": "TRUCK_SEALED", "op_id": op_id,
                         "truck_id": truck_id, "manifest": manifest.to_dict()})
        self.sealed_trucks[truck_id] = manifest
        self.seals.append(manifest)
        self.op_index[op_id] = {
            "seq": None, "event": "TRUCK_SEALED", "op_id": op_id,
            "truck_id": truck_id, "manifest": manifest.to_dict()}
        self.log(f"===== 封车成功 {truck_id}，清单 {manifest.manifest_id}："
                 f"{len(manifest.bags)} 袋 / {len(manifest.order_ids)} 单，"
                 f"按停靠序 {[d.branch for d in manifest.stops_detail]} =====")
        return manifest

    def _build_manifest(self, t: TruckSpec,
                        stacks: dict[str, list[str]],
                        op_id: str) -> "SealManifest":
        details: list[StopDelivery] = []
        flat_bags: list[str] = []
        flat_orders: list[str] = []
        total_weight = 0
        for idx, branch in enumerate(t.stops):
            bags: list[str] = []
            bag_lanes: list[str] = []
            order_ids: set[str] = set()
            for lid in sorted((l.lane_id for l in t.lanes), key=natural_key):
                st = stacks[lid]
                for b in reversed(st):           # 最外侧 → 里侧 = 到站取出序
                    oid = self.bag_to_order[b]
                    o = self.orders[oid]
                    if o.branch == branch:
                        bags.append(b)
                        bag_lanes.append(lid)
                        order_ids.add(oid)
                        total_weight += o.weights[b]
            ordered_orders = sorted(
                order_ids, key=lambda oid: (self.orders[oid].priority,
                                            natural_key(oid)))
            details.append(StopDelivery(idx + 1, branch, ordered_orders,
                                        bags, bag_lanes))
            flat_bags.extend(bags)
            flat_orders.extend(ordered_orders)
        lane_final = {lid: list(stacks[lid]) for lid in
                      sorted(stacks, key=natural_key)}
        return SealManifest(
            manifest_id=f"SEAL-{t.truck_id}-{op_id}",
            op_id=op_id, truck_id=t.truck_id,
            stops=tuple(t.stops), stops_detail=tuple(details),
            order_ids=tuple(dict.fromkeys(flat_orders)),
            bags=tuple(flat_bags), lane_final=lane_final,
            weight=total_weight)

    # ------------------------------------------------------- 幂等辅助
    def _op_replay(self, op_id: str, kind: str, truck_id: str,
                   lane_id: str, bag_id: str) -> Optional[dict]:
        """同一 op_id 重送：校验载荷一致后返回首次回执；否则返回 None。"""
        rec = self.op_index.get(op_id)
        if rec is None:
            return None
        event_name = {"LOAD": "BAG_LOADED", "UNLOAD": "BAG_UNLOADED"}[kind]
        if rec["event"] != event_name:
            raise LoadingError(
                f"操作编号 {op_id} 首次用于 {rec['event']}，不能作为 {kind} 重送")
        if (rec["truck_id"], rec["lane_id"], rec["bag_id"]) != \
                (truck_id, lane_id, bag_id):
            raise LoadingError(
                f"操作编号 {op_id} 重送载荷与首次不一致："
                f"首次 {rec['truck_id']}/{rec['lane_id']}/{rec['bag_id']}，"
                f"本次 {truck_id}/{lane_id}/{bag_id}")
        self.log(f"操作 {op_id} 重送命中幂等记录，不重复改变实物状态"
                 f"（{kind} {bag_id}）")
        receipt = {"op_id": op_id, "kind": kind, "truck_id": truck_id,
                   "lane_id": lane_id, "bag_id": bag_id, "replayed": True,
                   "wal_seq": rec.get("seq")}
        if rec.get("plan_revision") is not None:
            receipt["plan_revision"] = rec["plan_revision"]
        return receipt

    def _active_truck(self, truck_id: str) -> TruckSpec:
        t = self.trucks.get(truck_id)
        if t is None:
            raise LoadingError(f"车辆 {truck_id} 未登记")
        if truck_id in self.sealed_trucks:
            raise LoadingError(f"车辆 {truck_id} 已封车退出，不能再装卸")
        return t

    # ------------------------------------------------------- 单据渲染
    def sheet_text(self, plan: Optional[Plan] = None) -> str:
        plan = plan or self.current_plan
        if plan is None:
            return "（尚无装车单）"
        lines = [f"===== 装车单 rev{plan.revision}（排车处理顺序："
                 f"{' > '.join(plan.greedy_order) or '空'}）====="]
        for tid in sorted(plan.sequences, key=natural_key):
            t = self.trucks[tid]
            loaded_total = sum(len(self.stacks[tid].get(l.lane_id, []))
                               for l in t.lanes)
            cap_total = sum(l.capacity for l in t.lanes)
            weight_now = sum(
                self.orders[self.bag_to_order[b]].weights[b]
                for st in self.stacks[tid].values() for b in st)
            lines.append(
                f"车 {tid}｜停靠顺序 {' → '.join(f'{i+1}:{b}馆' for i, b in enumerate(t.stops))}"
                f"｜限重 {t.weight_limit}（当前实物 {weight_now}）"
                f"｜货位 {loaded_total}/{cap_total}")
            for ls in t.lanes:
                seq = plan.sequences[tid].get(ls.lane_id, [])
                st = self.stacks[tid].get(ls.lane_id, [])
                if not seq:
                    lines.append(f"  货道 {ls.lane_id}（容量{ls.capacity}）：本单无袋")
                    continue
                parts = []
                for i, b in enumerate(seq):
                    oid = self.bag_to_order[b]
                    o = self.orders[oid]
                    mark = "已装" if i < len(st) and st[i] == b else "待装"
                    pos = "最外侧" if i == len(seq) - 1 else f"位{i + 1}"
                    parts.append(f"[{i + 1}/{pos}]{b}({oid}→{o.branch}馆,"
                                 f"{o.weights[b]}kg,{mark})")
                lines.append(f"  货道 {ls.lane_id}（容量{ls.capacity}，"
                             f"里→外装袋顺序）：" + " → ".join(parts))
        if plan.waiting:
            lines.append("—— 本次等待下一次排车的订单 ——")
            for w in plan.waiting:
                o = self.orders[w.order_id]
                lines.append(f"  {w.order_id}（P{o.priority}→{o.branch}馆，"
                             f"袋 {list(o.bags)}）：{w.reason_code} {w.detail}")
        nr = self.not_ready_orders()
        if nr:
            lines.append("—— 尚未具备排车条件（主台未收齐全部成功落架）——")
            for o, missing in nr:
                lines.append(f"  {o.order_id}（P{o.priority}→{o.branch}馆）"
                             f"缺落架袋 {missing}")
        return "\n".join(lines)

    def planned_stop_order(self, plan: Optional[Plan] = None
                           ) -> dict[str, list[StopDelivery]]:
        """把当前装车单的最终货道排列换算成「按停靠顺序卸货」视图。

        对每辆车按停靠次序、每馆列出到站时可直接取出的袋（货道内按
        最外侧→里侧），与封车清单同一套口径；装车完成后它应与封车清单一致。
        """
        plan = plan or self.current_plan
        if plan is None:
            return {}
        result: dict[str, list[StopDelivery]] = {}
        for tid in sorted(plan.sequences, key=natural_key):
            t = self.trucks[tid]
            details: list[StopDelivery] = []
            for idx, branch in enumerate(t.stops):
                bags: list[str] = []
                bag_lanes: list[str] = []
                oids: set[str] = set()
                for lid in sorted((l.lane_id for l in t.lanes),
                                  key=natural_key):
                    seq = plan.sequences[tid].get(lid, [])
                    for b in reversed(seq):          # 最外侧 → 里侧
                        oid = self.bag_to_order[b]
                        if self.orders[oid].branch == branch:
                            bags.append(b)
                            bag_lanes.append(lid)
                            oids.add(oid)
                ordered = sorted(
                    oids, key=lambda oid: (self.orders[oid].priority,
                                            natural_key(oid)))
                details.append(StopDelivery(idx + 1, branch, ordered,
                                            bags, bag_lanes))
            result[tid] = details
        return result

    def delivery_sheet_text(self, plan: Optional[Plan] = None) -> str:
        """值班员卸货用：按停车次序列出每馆应直接取出的袋与订单。"""
        plan = plan or self.current_plan
        if plan is None:
            return "（尚无装车单）"
        stops_by_truck = self.planned_stop_order(plan)
        lines = [f"===== 按停靠顺序卸货单（基于装车单 rev{plan.revision}）====="]
        for tid, details in stops_by_truck.items():
            lines.append(f"车 {tid}：")
            for d in details:
                lines.append(
                    f"  第{d.stop_index}停 {d.branch}馆｜订单 "
                    f"{', '.join(d.orders) or '—'}｜取出："
                    + (", ".join(f"{b}@{l}" for b, l in
                                 zip(d.bags, d.bag_lanes)) or "无袋"))
        return "\n".join(lines)

    def manifest_text(self, m: "SealManifest") -> str:
        lines = [f"===== 封车清单 {m.manifest_id}（车 {m.truck_id}，"
                 f"操作 {m.op_id}，实装 {len(m.bags)} 袋 / "
                 f"{len(m.order_ids)} 单 / {m.weight}kg）====="]
        for d in m.stops_detail:
            lines.append(f"  第{d.stop_index}停 {d.branch}馆｜订单 "
                         f"{', '.join(d.orders)}｜直接取出顺序："
                         + ", ".join(f"{b}@{l}" for b, l in
                                     zip(d.bags, d.bag_lanes))
                         + ("（无袋）" if not d.bags else ""))
        lines.append("  各货道封存排列（里→外）：")
        for lid, seq in m.lane_final.items():
            lines.append(f"    {lid}: {seq}")
        return "\n".join(lines)


@dataclass
class SealManifest:
    manifest_id: str
    op_id: str
    truck_id: str
    stops: tuple[str, ...]
    stops_detail: tuple[StopDelivery, ...]
    order_ids: tuple[str, ...]
    bags: tuple[str, ...]
    lane_final: dict[str, list[str]]
    weight: int

    def to_dict(self) -> dict:
        return {
            "manifest_id": self.manifest_id, "op_id": self.op_id,
            "truck_id": self.truck_id, "stops": list(self.stops),
            "stops_detail": [
                {"stop_index": d.stop_index, "branch": d.branch,
                 "orders": list(d.orders), "bags": list(d.bags),
                 "bag_lanes": list(d.bag_lanes)}
                for d in self.stops_detail],
            "order_ids": list(self.order_ids), "bags": list(self.bags),
            "lane_final": self.lane_final, "weight": self.weight}

    @classmethod
    def from_dict(cls, d: dict) -> "SealManifest":
        return cls(
            manifest_id=d["manifest_id"], op_id=d["op_id"],
            truck_id=d["truck_id"], stops=tuple(d["stops"]),
            stops_detail=tuple(StopDelivery(
                x["stop_index"], x["branch"], tuple(x["orders"]),
                tuple(x["bags"]), tuple(x["bag_lanes"]))
                for x in d["stops_detail"]),
            order_ids=tuple(d["order_ids"]), bags=tuple(d["bags"]),
            lane_final={k: list(v) for k, v in d["lane_final"].items()},
            weight=d["weight"])
