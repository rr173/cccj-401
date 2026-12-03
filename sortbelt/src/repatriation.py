"""异地还书与返库服务：离线开凭条、馆际班车交接、所属馆收书与返库再借。

本模块在原有分拣（``main.py``/``nodes.py``）、排车封车（``loading.py``）、
到馆召回（``recall.py``）之上新增一个独立子系统，仍然**全部是逻辑模拟，
不接任何设备**，也不修改任何原有模块。

业务故事
========
读者把书还到**异地馆**柜台时，异地馆可能连不上中心，但仍必须接下实物、
给读者一张归还凭条；随后由馆际班车把书接走、送回书的**所属馆**验收收书。
馆员要能：办结原借阅、追查手上这本书还在实物链的哪一环、并在所属馆实际
收书（完成返库）后重新出借。

参与方与存储隔离
================
四个参与方各自打开**自己目录**下的追加式 WAL，任何一方都不能读写别人的
存储（每个对象只持有自己的 :class:`~storage.DurableLog`）：

* :class:`ReturnCenter`（节点 ``CENTER``）——中心：登记书目与授权经办方、
  发放借阅（借出回执唯一指向某一笔借阅）、串行接收各方报告并推进状态机；
* :class:`BranchCounter`（节点 ``DESK-<分馆>``）——异地柜台（服务台）：
  离线也可凭借出回执扫码开归还凭条，先落本地 WAL 再尝试上报；
* :class:`Shuttle`（节点 ``SHUTTLE-<班车>``）——馆际班车：从柜台接书时
  出具接运凭据；
* :class:`HomeBranch`（节点 ``HOME-<分馆>``）——所属馆：从班车验收时
  出具收书凭据。

每条交接链对应同一册（``barcode``）、同一笔借阅（``loan_id``）与同一次
返库（``return_id``，由柜台归还凭条号锚定，后续凭据全部引用它），并在
凭据里显式关联上一环凭据（``prev_receipt``）：

    柜台归还凭条 RET-*  →  班车接运凭据 PICK-*（prev=RET-*）
        →  所属馆收书凭据 HOME-*（prev=PICK-*）

中心只接受**本环节经办方**的报告（角色与经办方 id 都要与授权及上一环
凭据一致），并按 ``(角色, 凭据号)`` 幂等去重；同一事实重送只生效一次，
载荷不一致或编号挪用直接拒绝。

实物状态机（每次返库一轮）
==========================
``DESK_HELD``（书仍在异地待发）→ ``IN_TRANSIT``（交给班车、在途）
→ ``RETURNED_HOME``（所属馆收书、返库完成）。中心确认与**仍未还的原
借阅**匹配的异地归还后立即办结这笔借阅（借阅关闭，实物仍在异地）；
先到的下游报告先挂起（``PARKED_*``），缺失的上游报告补齐后自动推进，
不能靠到达顺序跳过交接；与已确认交接矛盾、选错原借阅或交接方错误的
报告整笔拒绝（``REPORT_REJECTED`` 审计），有效链条保持不变。

同一册的下一次借阅是**另一笔**（新的 ``loan_id``）：旧借阅的报告重送
只能幂等返回旧结论，绝不能结清新借阅或改变新一轮实物状态。普通归还
（所属馆扫到实物，:meth:`ReturnCenter.normal_return`）直接办结借阅、
实物即在馆；异地归还的书只有完成整条返库交接后才允许重新出借。

持久化与并发
============
全部命令在中心的全局可重入锁内做检查—决策—落盘，WAL 事件序号即全序；
各经办方本地 WAL 先 fsync 再外发，连不上中心时报告留在本地 outbox，
凭本地记录可重送（重启后 outbox 由 WAL 重放恢复）。中心收到的报告
按任意顺序处理结果一致，进程重启后重放 WAL 即可接续全部已收报告、
已办结借阅与已完成返库。

本地入口
========
* Python API：``from repatriation import ReturnCenter, BranchCounter ...``；
* 命令行：``python3 -I repat_cli.py --root <目录> ...``；
* 可复跑示例：``python3 -I repat_demo.py``（含收书报告先到、借阅先办结、
  返库再借后重送旧凭据三个关键情节）；
* 验收：``python3 -I test_repatriation.py``（WAL 全部用临时目录）。
"""
from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Any, Optional

from storage import DurableLog

# ------------------------------------------------------------- 角色与环节常量
ROLE_DESK = "DESK"            # 异地柜台（服务台）
ROLE_SHUTTLE = "SHUTTLE"      # 馆际班车
ROLE_HOME = "HOME"            # 所属馆
ROLES = (ROLE_DESK, ROLE_SHUTTLE, ROLE_HOME)

# 报告类型（即实物环节）
RPT_OFFSITE_RETURN = "OFFSITE_RETURN"   # 柜台：异地归还凭条
RPT_PICKUP = "PICKUP"                   # 班车：接运凭据
RPT_HOME_ARRIVAL = "HOME_ARRIVAL"       # 所属馆：收书凭据
RPT_NORMAL_RETURN = "NORMAL_RETURN"     # 柜台：所属馆普通归还

# 每次返库的实物状态机
STAGE_LOANED = "LOANED"                 # 借阅中（尚未有异地归还）
STAGE_DESK_HELD = "DESK_HELD"           # 异地柜台收下，待班车接走
STAGE_IN_TRANSIT = "IN_TRANSIT"         # 班车在途
STAGE_RETURNED_HOME = "RETURNED_HOME"   # 所属馆验收收书，返库完成
STAGE_HOME = "HOME"                     # 普通归还后在馆（无返库链）

# 报告在中心的处理结论
ANS_ACCEPTED = "ACCEPTED"               # 已确认并进链
ANS_PARKED = "PARKED"                   # 下游先到，等缺失的上游报告
ANS_REJECTED = "REJECTED"               # 业务矛盾，整笔拒绝
ANS_DUPLICATE = "DUPLICATE"             # 同一事实重送，只返回首次结论

STAGE_LABEL = {
    STAGE_LOANED: "借阅中（实物在读者手上）",
    STAGE_DESK_HELD: "异地柜台持有·待发",
    STAGE_IN_TRANSIT: "馆际班车在途",
    STAGE_RETURNED_HOME: "所属馆已收书·返库完成",
    STAGE_HOME: "所属馆在馆（普通归还）",
}


# ------------------------------------------------------------- 异常体系
class RepatError(RuntimeError):
    """异地还书/返库业务规则被破坏。"""


class UnknownBook(RepatError):
    """条码未在中心登记（书的所属馆未知）。"""


class UnknownLoan(RepatError):
    """借出回执（loan_id）在中心没有对应借阅。"""


class LoanClosed(RepatError):
    """报告引用的借阅已经办结，不能再作用于它（旧借阅重送不结清新借阅）。"""


class AlreadyLoaned(RepatError):
    """同一册已有一笔未还借阅，或书尚在异地返库链上未回馆。"""


class LoanNotOpen(RepatError):
    """该报告需要一笔仍未还的借阅，但当前没有匹配的未还借阅。"""


class WrongLoan(RepatError):
    """报告选错了原借阅：loan_id 与该条码当前未还借阅不是同一笔。"""


class UnknownActor(RepatError):
    """经办方未在中心登记授权，或角色与登记不符。"""


class WrongHandler(RepatError):
    """报告的交接方与本环节要求的经办方不一致。"""


class ReceiptConflict(RepatError):
    """凭据与已确认交接矛盾（同号不同载荷/上一环凭据对不上/册或次不一致）。"""


class BookNotHome(RepatError):
    """书尚未完成返库交接，所属馆还没有实物，不能重新出借。"""


class RecallBlocked(RepatError):
    """该书处于召回标记中，即使所属馆收书也不能解除召回、不能出借。"""


class OpConflict(RepatError):
    """操作/凭据编号首次用于别的事实，或重送载荷与首次不一致。"""


class CenterRejected(RepatError):
    """中心整笔拒绝了该报告（选错借阅/交接方错误/凭据矛盾等），有效链条不变。

    经办方本地仍保留凭据与拒收留痕（可追查），但不会推进任何实物环节。
    ``answer`` 是中心返回的完整拒收结论（含 reason_code/reason/wal_seq）。
    """

    def __init__(self, answer: dict[str, Any]) -> None:
        self.answer = answer
        super().__init__(f"中心拒收 {answer.get('role')}/{answer.get('receipt_id')}"
                         f"（{answer.get('reason_code')}）：{answer.get('reason')}")


# ------------------------------------------------------------- 数据模型
@dataclass(frozen=True)
class Receipt:
    """一张交接凭据：绑定同一册、同一笔借阅、同一次返库并关联上一环。"""
    receipt_id: str
    kind: str                       # OFFSITE_RETURN / PICKUP / HOME_ARRIVAL / NORMAL_RETURN
    role: str                       # 出具凭据的经办方角色
    actor_id: str                   # 经办方 id（分馆号/班车号）
    barcode: str
    loan_id: Optional[str]          # 普通归还之外都引用原借阅
    return_id: Optional[str]        # 同一次返库锚定柜台归还凭条号
    prev_receipt: Optional[str]     # 上一环凭据号（柜台为首环，为 None）
    home_branch: Optional[str] = None
    reader_id: Optional[str] = None
    branch: Optional[str] = None    # 柜台的物理经办分馆号（普通/异地归还判定用）
    seq: Optional[int] = None       # 出具方本地 WAL 序号

    def to_report(self) -> dict[str, Any]:
        """转成上报中心的报告信封（去掉本地序号，中心按自己 WAL 编号）。"""
        return {"kind": self.kind, "role": self.role, "actor_id": self.actor_id,
                "receipt_id": self.receipt_id, "barcode": self.barcode,
                "loan_id": self.loan_id, "return_id": self.return_id,
                "prev_receipt": self.prev_receipt, "home_branch": self.home_branch,
                "reader_id": self.reader_id, "branch": self.branch}


@dataclass
class BookInfo:
    barcode: str
    home_branch: str                # 书的所属馆（沿用开袋登记）
    recalled: bool = False          # 召回标记：所属馆收书也不解除

    def to_dict(self) -> dict[str, Any]:
        return {"barcode": self.barcode, "home_branch": self.home_branch,
                "recalled": self.recalled}


@dataclass
class Loan:
    """一笔借阅；同一条码的下一次借阅是新的 loan_id、新的对象。"""
    loan_id: str
    barcode: str
    reader_id: str
    home_branch: str
    issue_seq: int
    closed: bool = False
    close_seq: Optional[int] = None
    close_reason: Optional[str] = None     # OFFSITE_RETURN / NORMAL_RETURN
    close_return_id: Optional[str] = None  # 哪一次返库/归还办结的

    def to_dict(self) -> dict[str, Any]:
        return {"loan_id": self.loan_id, "barcode": self.barcode,
                "reader_id": self.reader_id, "home_branch": self.home_branch,
                "issue_seq": self.issue_seq, "closed": self.closed,
                "close_seq": self.close_seq, "close_reason": self.close_reason,
                "close_return_id": self.close_return_id}


@dataclass
class Trip:
    """一次异地返库（同一册、同一笔借阅、同一条交接链）。"""
    return_id: str
    barcode: str
    loan_id: str
    home_branch: str
    desk_branch: str
    stage: str = STAGE_DESK_HELD
    desk_receipt: Optional[str] = None
    pickup_receipt: Optional[str] = None
    shuttle_id: Optional[str] = None
    home_receipt: Optional[str] = None
    confirmed: list[str] = field(default_factory=list)   # 已确认环节（报告 kind）
    missing: list[str] = field(default_factory=list)     # 暂缺的确认
    events: list[dict] = field(default_factory=list)     # 中心侧处理轨迹

    def snapshot(self) -> dict[str, Any]:
        return {"return_id": self.return_id, "barcode": self.barcode,
                "loan_id": self.loan_id, "home_branch": self.home_branch,
                "desk_branch": self.desk_branch, "stage": self.stage,
                "stage_label": STAGE_LABEL[self.stage],
                "desk_receipt": self.desk_receipt,
                "pickup_receipt": self.pickup_receipt,
                "shuttle_id": self.shuttle_id,
                "home_receipt": self.home_receipt,
                "confirmed": list(self.confirmed), "missing": list(self.missing)}


# ------------------------------------------------------------- 中心：返库服务
class ReturnCenter:
    """中心服务：书目/授权登记、借阅发放、报告汇聚与实物状态机，全进 WAL。"""

    def __init__(self, wal: DurableLog, echo: bool = True) -> None:
        self.wal = wal
        self.echo = echo
        self.trace: list[str] = []
        self._lock = threading.RLock()
        # 授权经办方：actor_id -> 角色
        self.actors: dict[str, str] = {}
        self.books: dict[str, BookInfo] = {}
        self.loans: dict[str, Loan] = {}                 # loan_id -> Loan
        self.loan_seq_by_book: dict[str, list[str]] = {} # barcode -> 历次 loan_id
        self.open_loan: dict[str, str] = {}             # barcode -> 当前未还 loan_id
        self.trips: dict[str, Trip] = {}                # return_id -> Trip
        self.trip_of_loan: dict[str, str] = {}          # loan_id -> return_id（本借阅轮次）
        self.normal_returns: dict[str, dict] = {}       # receipt_id -> 普通归还记录
        # 已收报告：(role, receipt_id) -> 首次事件（ACCEPTED/PARKED/REJECTED 全留痕）
        self.report_index: dict[tuple[str, str], dict] = {}
        self.op_index: dict[str, dict] = {}
        self._rebuild()

    # ----------------------------------------------------------- 日志/输出
    def log(self, text: str) -> None:
        self.trace.append(text)
        if self.echo:
            print(f"[返库中心] {text}")

    def _append(self, event: dict[str, Any]) -> dict[str, Any]:
        return self.wal.append(event)

    # ----------------------------------------------------------- 重放恢复
    def _rebuild(self) -> None:
        for e in self.wal.replay():
            name = e["event"]
            op_id = e.get("op_id")
            if op_id:
                self.op_index[op_id] = e
            if name == "ACTOR_REGISTERED":
                self.actors[e["actor_id"]] = e["role"]
            elif name == "BOOK_REGISTERED":
                self.books[e["barcode"]] = BookInfo(
                    e["barcode"], e["home_branch"], recalled=e.get("recalled", False))
            elif name == "RECALL_MARKED":
                self.books[e["barcode"]].recalled = True
            elif name == "RECALL_LIFTED":
                self.books[e["barcode"]].recalled = False
            elif name == "LOAN_ISSUED":
                loan = Loan(e["loan_id"], e["barcode"], e["reader_id"],
                            e["home_branch"], e["seq"], closed=False)
                self.loans[loan.loan_id] = loan
                self.loan_seq_by_book.setdefault(loan.barcode, []).append(loan.loan_id)
                self.open_loan[loan.barcode] = loan.loan_id
            elif name == "LOAN_CLOSED":
                loan = self.loans[e["loan_id"]]
                loan.closed = True
                loan.close_seq = e["seq"]
                loan.close_reason = e["reason"]
                loan.close_return_id = e.get("return_id")
                if self.open_loan.get(loan.barcode) == loan.loan_id:
                    self.open_loan.pop(loan.barcode, None)
            elif name == "NORMAL_RETURN_LOGGED":
                self.normal_returns[e["receipt_id"]] = e
                self.report_index[(e["role"], e["receipt_id"])] = e
            elif name in ("RETURN_REPORT_ACCEPTED", "RETURN_REPORT_PARKED",
                          "REPORT_REJECTED", "PARKED_REPORT_ADVANCED"):
                self._apply_report_event(e)

    def _skeleton_trip(self, e: dict[str, Any]) -> Trip:
        """下游报告先到时建挂起骨架：三个环节全部暂缺，不计任何已确认。"""
        bc, ret_id = e["barcode"], e.get("return_id")
        book = self.books.get(bc)
        trip = Trip(ret_id, bc, e.get("loan_id"),
                    e.get("home_branch") or (book.home_branch if book else "?"),
                    desk_branch="?", stage=STAGE_LOANED, confirmed=[],
                    missing=[RPT_OFFSITE_RETURN, RPT_PICKUP, RPT_HOME_ARRIVAL])
        self.trips[ret_id] = trip
        return trip

    def _apply_report_event(self, e: dict[str, Any]) -> None:
        """重放一条报告处理事件，重建报告索引与 Trip 状态机（与在线处理同构）。"""
        role, rid = e["role"], e["receipt_id"]
        self.report_index[(role, rid)] = e
        kind = e["kind"]
        if e["event"] == "REPORT_REJECTED":
            return
        bc, lid, ret_id = e["barcode"], e.get("loan_id"), e.get("return_id")
        if kind == RPT_OFFSITE_RETURN:
            trip = self.trips.get(ret_id)
            if trip is None:
                trip = Trip(ret_id, bc, lid, e["home_branch"], e["actor_id"],
                            stage=STAGE_DESK_HELD, desk_receipt=rid,
                            confirmed=[RPT_OFFSITE_RETURN],
                            missing=[RPT_PICKUP, RPT_HOME_ARRIVAL])
                self.trips[ret_id] = trip
            else:  # 下游先挂起、柜台归还后到：填充骨架而不是覆盖挂起事实
                trip.home_branch = e["home_branch"]
                trip.desk_branch = e["actor_id"]
                trip.loan_id = lid
                trip.desk_receipt = rid
                trip.confirmed = [RPT_OFFSITE_RETURN]
                trip.missing = [RPT_PICKUP, RPT_HOME_ARRIVAL]
                trip.stage = STAGE_DESK_HELD
            self.trip_of_loan[lid] = ret_id
            trip.events.append(e)
        elif e["event"] == "RETURN_REPORT_PARKED":
            trip = self.trips.get(ret_id)
            if trip is None:
                trip = self._skeleton_trip(e)
            trip.events.append(e)
            if kind == RPT_PICKUP:
                trip.shuttle_id = e["actor_id"]   # 只登记事实，不计入 confirmed
        else:  # ACCEPTED（PICKUP/HOME）或 PARKED_REPORT_ADVANCED
            trip = self.trips.get(ret_id)
            if trip is None:                       # 防御：正常 WAL 顺序不会发生
                trip = self._skeleton_trip(e)
            trip.events.append(e)
            if kind == RPT_PICKUP:
                trip.pickup_receipt = rid
                trip.shuttle_id = e["actor_id"]
                if RPT_PICKUP not in trip.confirmed:
                    trip.confirmed.append(RPT_PICKUP)
                if RPT_PICKUP in trip.missing:
                    trip.missing.remove(RPT_PICKUP)
                # 柜台归还已确认才进在途；否则保持 LOANED 挂起
                if RPT_OFFSITE_RETURN in trip.confirmed:
                    trip.stage = STAGE_IN_TRANSIT
            elif kind == RPT_HOME_ARRIVAL:
                trip.home_receipt = rid
                if RPT_HOME_ARRIVAL not in trip.confirmed:
                    trip.confirmed.append(RPT_HOME_ARRIVAL)
                if RPT_HOME_ARRIVAL in trip.missing:
                    trip.missing.remove(RPT_HOME_ARRIVAL)
                if (RPT_OFFSITE_RETURN in trip.confirmed
                        and RPT_PICKUP in trip.confirmed):
                    trip.stage = STAGE_RETURNED_HOME
            if e["event"] == "PARKED_REPORT_ADVANCED":
                # 上游补齐时把当时挂起的环节标成已确认（不重复计数）
                for advanced in e.get("advanced", []):
                    if advanced not in trip.confirmed:
                        trip.confirmed.append(advanced)
                    if advanced in trip.missing:
                        trip.missing.remove(advanced)
                if (RPT_HOME_ARRIVAL in trip.confirmed
                        and RPT_PICKUP in trip.confirmed):
                    trip.stage = STAGE_RETURNED_HOME
                elif RPT_PICKUP in trip.confirmed:
                    trip.stage = STAGE_IN_TRANSIT

    # ----------------------------------------------------------- 登记/授权
    def register_actor(self, actor_id: str, role: str,
                       op_id: Optional[str] = None) -> dict:
        """登记一个授权经办方（分馆柜台/班车/所属馆），持久化后才可上报。"""
        with self._lock:
            hit = self._op_hit(op_id, "ACTOR_REGISTERED",
                               actor_id=actor_id, role=role)
            if hit is not None:
                return {"actor_id": actor_id, "role": role, "replayed": True,
                        "wal_seq": hit["seq"]}
            if role not in ROLES:
                raise RepatError(f"未知经办方角色 {role!r}，合法角色 {ROLES}")
            if not actor_id:
                raise RepatError("经办方 id 不能为空")
            if actor_id in self.actors:
                if self.actors[actor_id] != role:
                    raise OpConflict(
                        f"经办方 {actor_id} 已登记角色 {self.actors[actor_id]}，"
                        f"不能再登记为 {role}")
                return {"actor_id": actor_id, "role": role, "replayed": True}
            rec = self._append({"event": "ACTOR_REGISTERED",
                                "actor_id": actor_id, "role": role,
                                "op_id": op_id})
            if op_id:
                self.op_index[op_id] = rec
            self.actors[actor_id] = role
            self.log(f"登记授权经办方 {actor_id}（角色 {role}）seq={rec['seq']}")
            return {"actor_id": actor_id, "role": role, "replayed": False,
                    "wal_seq": rec["seq"]}

    def register_book(self, barcode: str, home_branch: str,
                      recalled: bool = False, op_id: Optional[str] = None) -> BookInfo:
        """登记一册书及其所属馆（沿用开袋登记口径），可带初始召回标记。"""
        with self._lock:
            hit = self._op_hit(op_id, "BOOK_REGISTERED", barcode=barcode)
            if hit is not None:
                return self.books[barcode]
            if not barcode:
                raise RepatError("条码不能为空")
            if not home_branch:
                raise RepatError("书的所属馆不能为空")
            if barcode in self.books:
                raise OpConflict(f"条码 {barcode} 已登记，所属馆 "
                                 f"{self.books[barcode].home_branch}")
            rec = self._append({"event": "BOOK_REGISTERED", "barcode": barcode,
                                "home_branch": home_branch, "recalled": bool(recalled),
                                "op_id": op_id})
            if op_id:
                self.op_index[op_id] = rec
            info = BookInfo(barcode, home_branch, recalled=bool(recalled))
            self.books[barcode] = info
            self.loan_seq_by_book.setdefault(barcode, [])
            self.log(f"登记书目 {barcode}：所属馆 {home_branch}"
                     + ("（带召回标记）" if recalled else "") + f" seq={rec['seq']}")
            return info

    def import_recall_books(self, desk: Any) -> list[str]:
        """从召回服务 ``recall.RecallDesk`` 导入在馆/在借书册与召回标记。

        只读召回服务的派生状态（不修改它）：条码 -> 开袋登记馆作为所属馆，
        当前受召回管控的条码带召回标记。返回新登记的条码列表。
        """
        added: list[str] = []
        with self._lock:
            reg_branch = {bc: reg.branch
                          for reg in desk.registrations.values()
                          for bc in reg.barcodes}
            recalled = {a.barcode for a in desk.affected_books()
                        if a.status in ("DETAIN", "CONTACT")}
            for bc, branch in reg_branch.items():
                if bc in self.books:
                    continue
                self.register_book(bc, branch, recalled=bc in recalled)
                added.append(bc)
        return added

    def mark_recall(self, barcode: str, op_id: Optional[str] = None) -> dict:
        with self._lock:
            hit = self._op_hit(op_id, "RECALL_MARKED", barcode=barcode)
            if hit is not None:
                return {"barcode": barcode, "recalled": True, "replayed": True,
                        "wal_seq": hit["seq"]}
            book = self._require_book(barcode)
            if book.recalled:
                return {"barcode": barcode, "recalled": True, "replayed": True}
            rec = self._append({"event": "RECALL_MARKED", "barcode": barcode,
                                "op_id": op_id})
            if op_id:
                self.op_index[op_id] = rec
            book.recalled = True
            self.log(f"召回标记 {barcode}：所属馆收书也不解除，返库后仍不得出借")
            return {"barcode": barcode, "recalled": True, "replayed": False,
                    "wal_seq": rec["seq"]}

    def lift_recall(self, barcode: str, op_id: Optional[str] = None) -> dict:
        with self._lock:
            hit = self._op_hit(op_id, "RECALL_LIFTED", barcode=barcode)
            if hit is not None:
                return {"barcode": barcode, "recalled": False, "replayed": True,
                        "wal_seq": hit["seq"]}
            book = self._require_book(barcode)
            if not book.recalled:
                return {"barcode": barcode, "recalled": False, "replayed": True}
            rec = self._append({"event": "RECALL_LIFTED", "barcode": barcode,
                                "op_id": op_id})
            if op_id:
                self.op_index[op_id] = rec
            book.recalled = False
            self.log(f"解除召回标记 {barcode}（需显式处置，收书不会自动解除）")
            return {"barcode": barcode, "recalled": False, "replayed": False,
                    "wal_seq": rec["seq"]}

    # ----------------------------------------------------------- 借出
    def issue_loan(self, barcode: str, reader_id: str,
                   op_id: Optional[str] = None) -> dict:
        """中心发放一笔借阅，借出回执 loan_id 唯一指向这次借阅。

        异地归还的书只有完成返库（所属馆收书）后才可重新出借；召回标记中
        的书任何时候都不能出借。
        """
        with self._lock:
            hit = self._op_hit(op_id, "LOAN_ISSUED", barcode=barcode,
                               reader_id=reader_id)
            if hit is not None:
                return self._loan_receipt(self.loans[hit["loan_id"]], replayed=True,
                                          wal_seq=hit["seq"])
            if not reader_id:
                raise RepatError("读者编号不能为空")
            book = self._require_book(barcode)
            if book.recalled:
                raise RecallBlocked(
                    f"书 {barcode} 处于召回标记中，禁止借出（所属馆收书也不解除召回）")
            if barcode in self.open_loan:
                raise AlreadyLoaned(
                    f"书 {barcode} 已有未还借阅 {self.open_loan[barcode]}，"
                    f"同一册同时只能一笔未还借阅")
            # 异地返库链未走完：书的实物还没回到所属馆
            active = self._active_trip(barcode)
            if active is not None and active.stage != STAGE_RETURNED_HOME:
                raise BookNotHome(
                    f"书 {barcode} 的返库 {active.return_id} 尚在环节 "
                    f"{STAGE_LABEL[active.stage]}，所属馆未实际收书，不能重新出借；"
                    f"暂缺确认 {active.missing or '无'}")
            loan_id = self._next_loan_id(barcode)
            rec = self._append({"event": "LOAN_ISSUED", "loan_id": loan_id,
                                "barcode": barcode, "reader_id": reader_id,
                                "home_branch": book.home_branch, "op_id": op_id})
            if op_id:
                self.op_index[op_id] = rec
            loan = Loan(loan_id, barcode, reader_id, book.home_branch, rec["seq"])
            self.loans[loan_id] = loan
            self.loan_seq_by_book.setdefault(barcode, []).append(loan_id)
            self.open_loan[barcode] = loan_id
            self.log(f"借出 {barcode} -> 读者 {reader_id}：借出回执 {loan_id} "
                     f"唯一指向本笔借阅 seq={rec['seq']} op={op_id or '-'}")
            return self._loan_receipt(loan, replayed=False, wal_seq=rec["seq"])

    def _next_loan_id(self, barcode: str) -> str:
        n = len(self.loan_seq_by_book.get(barcode, [])) + 1
        return f"LOAN-{barcode}-{n:03d}"

    @staticmethod
    def _loan_receipt(loan: Loan, replayed: bool, wal_seq: int) -> dict[str, Any]:
        return {"loan_id": loan.loan_id, "barcode": loan.barcode,
                "reader_id": loan.reader_id, "home_branch": loan.home_branch,
                "replayed": replayed, "wal_seq": wal_seq,
                "receipt": f"借出回执 {loan.loan_id}：条码 {loan.barcode}，"
                           f"读者 {loan.reader_id}，所属馆 {loan.home_branch}"}

    # ----------------------------------------------------------- 报告汇聚
    def receive_report(self, report: dict[str, Any]) -> dict[str, Any]:
        """中心接收一条经办方报告，任意到达顺序下结果一致（串行处理）。

        返回 ``{"verdict": ACCEPTED/PARKED/REJECTED/DUPLICATE, ...}``；
        拒绝与挂起都落 WAL（拒绝写 ``REPORT_REJECTED`` 审计，挂起写
        ``RETURN_REPORT_PARKED``，补齐推进写 ``PARKED_REPORT_ADVANCED``）。
        """
        with self._lock:
            return self._receive_locked(dict(report))

    def _receive_locked(self, rpt: dict[str, Any]) -> dict[str, Any]:
        self._check_envelope(rpt)
        role, rid = rpt["role"], rpt["receipt_id"]
        key = (role, rid)
        prior = self.report_index.get(key)
        if prior is not None:
            # 同一事实重送：校验载荷一致后只返回首次结论，绝不二次生效
            self._assert_same_fact(prior, rpt)
            self.log(f"重送 {role}/{rid}：同一事实只生效一次，返回首次结论 "
                     f"{prior['event']}")
            return self._duplicate_reply(prior, rpt)

        kind = rpt["kind"]
        if kind == RPT_NORMAL_RETURN:
            return self._handle_normal_return(rpt)
        if kind == RPT_OFFSITE_RETURN:
            return self._handle_offsite(rpt)
        if kind == RPT_PICKUP:
            return self._handle_pickup(rpt)
        if kind == RPT_HOME_ARRIVAL:
            return self._handle_home(rpt)
        raise RepatError(f"未知报告类型 {kind!r}")

    # -- 信封/授权/同事实校验 ------------------------------------------------
    def _check_envelope(self, rpt: dict[str, Any]) -> None:
        required = ("kind", "role", "actor_id", "receipt_id", "barcode")
        for f in required:
            if f not in rpt or rpt[f] in (None, ""):
                raise RepatError(f"报告缺少必填字段 {f}：{rpt}")
        role, actor = rpt["role"], rpt["actor_id"]
        if role not in ROLES:
            raise RepatError(f"报告角色 {role!r} 非法（合法 {ROLES}）")
        registered_role = self.actors.get(actor)
        if registered_role is None:
            raise UnknownActor(f"经办方 {actor} 未在中心登记授权，报告被拒收")
        if registered_role != role:
            raise WrongHandler(
                f"经办方 {actor} 登记角色是 {registered_role}，"
                f"不能以 {role} 身份出具报告（本环节只接受对应经办方）")
        if rpt["kind"] not in (RPT_OFFSITE_RETURN, RPT_PICKUP,
                               RPT_HOME_ARRIVAL, RPT_NORMAL_RETURN):
            raise RepatError(f"报告类型 {rpt['kind']!r} 非法")

    def _assert_same_fact(self, prior: dict[str, Any], rpt: dict[str, Any]) -> None:
        # 身份字段必须逐字一致：同一凭据、同一册、同一笔借阅、同一次返库、
        # 同一经办方与上一环凭据——任何一项不同都是与已确认交接矛盾。
        identity = ("kind", "actor_id", "barcode", "loan_id", "return_id",
                    "prev_receipt")
        for f in identity:
            if prior.get(f) != rpt.get(f):
                raise ReceiptConflict(
                    f"凭据 {rpt['receipt_id']} 重送载荷与首次确认矛盾"
                    f"（字段 {f}：首次 {prior.get(f)!r}，本次 {rpt.get(f)!r}），"
                    f"拒绝重送，保留有效链条")
        # branch 为后加字段且早期事件可能缺省；双方都有值且不一致才算矛盾
        old_b, new_b = prior.get("branch"), rpt.get("branch")
        if old_b is not None and new_b is not None and old_b != new_b:
            raise ReceiptConflict(
                f"凭据 {rpt['receipt_id']} 重送的经办分馆与首次确认矛盾"
                f"（首次 {old_b!r}，本次 {new_b!r}），拒绝重送，保留有效链条")
        # 上下文字段：下游报告先挂起时可能还不知道读者/所属馆（记为 None），
        # 首环补齐后才回填；只在双方都有值且不一致时才算矛盾。
        for f in ("home_branch", "reader_id"):
            old, new = prior.get(f), rpt.get(f)
            if old is not None and new is not None and old != new:
                raise ReceiptConflict(
                    f"凭据 {rpt['receipt_id']} 重送的 {f} 与首次确认矛盾"
                    f"（首次 {old!r}，本次 {new!r}），拒绝重送，保留有效链条")

    def _duplicate_reply(self, prior: dict[str, Any], rpt: dict[str, Any]) -> dict[str, Any]:
        if prior["event"] == "REPORT_REJECTED":
            verdict = ANS_REJECTED
        elif prior["event"] == "RETURN_REPORT_PARKED":
            verdict = ANS_PARKED
        else:
            verdict = ANS_ACCEPTED
        trip = self.trips.get(prior.get("return_id"))
        return {"verdict": ANS_DUPLICATE, "first_verdict": verdict,
                "role": rpt["role"], "receipt_id": rpt["receipt_id"],
                "barcode": rpt["barcode"], "return_id": rpt.get("return_id"),
                "first_seq": prior["seq"],
                "stage": trip.stage if trip is not None else None,
                "message": "同一事实重送只生效一次，返回首次处理结论"}

    def _require_book(self, barcode: str) -> BookInfo:
        book = self.books.get(barcode)
        if book is None:
            raise UnknownBook(f"条码 {barcode} 未在中心登记，不知道所属馆")
        return book

    def _reject(self, rpt: dict[str, Any], code: str, reason: str) -> dict[str, Any]:
        """整笔拒绝：写 REPORT_REJECTED 审计，不改变任何有效链条。"""
        rec = self._append({"event": "REPORT_REJECTED", "kind": rpt["kind"],
                            "role": rpt["role"], "actor_id": rpt["actor_id"],
                            "receipt_id": rpt["receipt_id"],
                            "barcode": rpt["barcode"], "loan_id": rpt.get("loan_id"),
                            "return_id": rpt.get("return_id"),
                            "prev_receipt": rpt.get("prev_receipt"),
                            "home_branch": rpt.get("home_branch"),
                            "reader_id": rpt.get("reader_id"),
                            "reason_code": code, "reason": reason})
        self.report_index[(rpt["role"], rpt["receipt_id"])] = rec
        self.log(f"拒绝报告 {rpt['role']}/{rpt['receipt_id']}（{code}）：{reason}")
        return {"verdict": ANS_REJECTED, "role": rpt["role"],
                "receipt_id": rpt["receipt_id"], "barcode": rpt["barcode"],
                "return_id": rpt.get("return_id"), "reason_code": code,
                "reason": reason, "wal_seq": rec["seq"]}

    # -- 普通归还（所属馆扫到实物） ------------------------------------------
    def _handle_normal_return(self, rpt: dict[str, Any]) -> dict[str, Any]:
        bc = rpt["barcode"]
        book = self.books.get(bc)
        if book is None:
            return self._reject(rpt, "UNKNOWN_BOOK",
                                f"条码 {bc} 未登记，不能办理普通归还")
        if rpt.get("home_branch") != book.home_branch:
            return self._reject(rpt, "WRONG_HANDLER",
                                f"普通归还只能由所属馆 {book.home_branch} 扫实物办理，"
                                f"当前经办分馆 {rpt.get('home_branch')} 不是所属馆")
        active = self._active_trip(bc)
        if active is not None:
            return self._reject(rpt, "TRIP_CONFLICT",
                                f"书 {bc} 已有进行中的异地返库 {active.return_id}"
                                f"（{STAGE_LABEL[active.stage]}），不能再走普通归还")
        lid = rpt.get("loan_id")
        open_id = self.open_loan.get(bc)
        if open_id is None:
            loan = self.loans.get(lid) if lid else None
            if loan is not None and loan.closed:
                # 已办结的旧借阅重送：幂等返回，不产生新事实
                prior_log = self.normal_returns.get(rpt["receipt_id"])
                if prior_log is not None:
                    return self._duplicate_reply(prior_log, rpt)
                return self._reject(rpt, "LOAN_CLOSED",
                                    f"借阅 {lid} 已于 seq={loan.close_seq} 办结，"
                                    f"旧借阅的普通归还不能再生效")
            return self._reject(rpt, "NO_OPEN_LOAN",
                                f"书 {bc} 当前没有未还借阅，无需普通归还")
        if lid is not None and lid != open_id:
            return self._reject(rpt, "WRONG_LOAN",
                                f"普通归还选错原借阅：回执 {lid} 不是 {bc} 当前"
                                f"未还借阅 {open_id}")
        loan = self.loans[open_id]
        rec = self._append({"event": "NORMAL_RETURN_LOGGED",
                            "kind": RPT_NORMAL_RETURN, "role": rpt["role"],
                            "actor_id": rpt["actor_id"],
                            "receipt_id": rpt["receipt_id"], "barcode": bc,
                            "loan_id": open_id, "return_id": None,
                            "prev_receipt": None, "home_branch": book.home_branch,
                            "reader_id": loan.reader_id})
        self.normal_returns[rpt["receipt_id"]] = rec
        self.report_index[(rpt["role"], rpt["receipt_id"])] = rec
        close_rec = self._append({"event": "LOAN_CLOSED", "loan_id": open_id,
                                  "barcode": bc, "reason": RPT_NORMAL_RETURN,
                                  "return_id": rpt["receipt_id"]})
        loan.closed = True
        loan.close_seq = close_rec["seq"]
        loan.close_reason = RPT_NORMAL_RETURN
        loan.close_return_id = rpt["receipt_id"]
        self.open_loan.pop(bc, None)
        self.log(f"普通归还 {bc}（所属馆 {book.home_branch} 扫到实物）：办结借阅 "
                 f"{open_id}，实物即在馆 seq={rec['seq']}")
        return {"verdict": ANS_ACCEPTED, "role": rpt["role"],
                "receipt_id": rpt["receipt_id"], "barcode": bc,
                "loan_id": open_id, "stage": STAGE_HOME,
                "loan_closed": True, "wal_seq": rec["seq"],
                "confirmed": [RPT_NORMAL_RETURN], "missing": []}

    # -- 异地归还（柜台首环） -------------------------------------------------
    def _handle_offsite(self, rpt: dict[str, Any]) -> dict[str, Any]:
        bc, lid, ret_id = rpt["barcode"], rpt.get("loan_id"), rpt.get("return_id")
        book = self.books.get(bc)
        if book is None:
            return self._reject(rpt, "UNKNOWN_BOOK",
                                f"条码 {bc} 未登记，异地归还无法匹配所属馆")
        if not ret_id or ret_id != rpt["receipt_id"]:
            return self._reject(rpt, "BAD_RETURN_ID",
                                "异地归还的返库号必须等于柜台归还凭条号（一次返库的锚点）")
        if rpt.get("prev_receipt") is not None:
            return self._reject(rpt, "BAD_PREV",
                                "柜台归还是交接链首环，不能携带上一环凭据")
        # 物理经办分馆（报告 branch 字段）就是所属馆 → 应走普通归还
        if rpt.get("branch") == book.home_branch:
            return self._reject(rpt, "NOT_OFFSITE",
                                f"经办分馆 {rpt.get('branch')} 是书 {bc} 的所属馆，"
                                f"所属馆扫到实物应走普通归还而非异地归还")
        # 先核验借阅匹配：选错原借阅 / 旧借阅重送，都在交接链检查之前拒绝，
        # 保证旧借阅的报告不能借新返库号结清新借阅或改变新一轮实物状态。
        cited = self.loans.get(lid) if lid else None
        open_id = self.open_loan.get(bc)
        if cited is not None and cited.closed:
            # 引用的是已办结的旧借阅：无论该书当前是否又借出，都不能再生效
            return self._reject(rpt, "LOAN_CLOSED",
                                f"借阅 {lid} 已经办结（{cited.close_reason}），"
                                f"旧借阅的异地归还不能结清新借阅或改变新一轮实物状态")
        if open_id is None:
            return self._reject(rpt, "NO_OPEN_LOAN",
                                f"书 {bc} 当前没有未还借阅，异地归还无法办结原借阅")
        if lid != open_id:
            return self._reject(rpt, "WRONG_LOAN",
                                f"异地归还选错原借阅：凭条指向 {lid}，"
                                f"但 {bc} 当前未还借阅是 {open_id}")
        existing = self.trips.get(ret_id)
        if existing is not None:
            if RPT_OFFSITE_RETURN in existing.confirmed or existing.desk_receipt:
                return self._reject(rpt, "TRIP_EXISTS",
                                    f"返库 {ret_id}/借阅 {lid} 已有确认的柜台归还，"
                                    f"同一笔借阅只能开一次异地归还")
            if lid in self.trip_of_loan:
                return self._reject(rpt, "TRIP_EXISTS",
                                    f"借阅 {lid} 已绑定返库 {self.trip_of_loan[lid]}，"
                                    f"不能再开第二次异地归还")
            # 下游报告先到留下的挂起骨架：首环现在补齐，填充而不是拒绝
            if existing.loan_id not in (None, lid) or existing.barcode != bc:
                return self._reject(rpt, "FACT_MISMATCH",
                                    f"柜台归还的册/借阅与已挂起返库 {ret_id} 不对应")
        elif lid in self.trip_of_loan:
            return self._reject(rpt, "TRIP_EXISTS",
                                f"借阅 {lid} 已存在交接链，同一笔借阅只能开一次异地归还")
        # 受理：先办结借阅，实物状态进入「异地待发」
        rec = self._append({"event": "RETURN_REPORT_ACCEPTED",
                            "kind": RPT_OFFSITE_RETURN, "role": ROLE_DESK,
                            "actor_id": rpt["actor_id"],
                            "receipt_id": rpt["receipt_id"], "barcode": bc,
                            "loan_id": lid, "return_id": ret_id,
                            "prev_receipt": None, "home_branch": book.home_branch,
                            "reader_id": self.loans[lid].reader_id})
        self.report_index[(ROLE_DESK, rpt["receipt_id"])] = rec
        if existing is None:
            trip = Trip(ret_id, bc, lid, book.home_branch, rpt["actor_id"],
                        stage=STAGE_DESK_HELD, desk_receipt=rpt["receipt_id"],
                        confirmed=[RPT_OFFSITE_RETURN],
                        missing=[RPT_PICKUP, RPT_HOME_ARRIVAL], events=[rec])
            self.trips[ret_id] = trip
        else:  # 填充挂起骨架（下游报告先到的情形）
            trip = existing
            trip.desk_branch = rpt["actor_id"]
            trip.home_branch = book.home_branch
            trip.loan_id = lid
            trip.desk_receipt = rpt["receipt_id"]
            trip.confirmed = [RPT_OFFSITE_RETURN]
            if RPT_OFFSITE_RETURN in trip.missing:
                trip.missing.remove(RPT_OFFSITE_RETURN)
            trip.stage = STAGE_DESK_HELD
            trip.events.append(rec)
        self.trip_of_loan[lid] = ret_id
        close_rec = self._append({"event": "LOAN_CLOSED", "loan_id": lid,
                                  "barcode": bc, "reason": RPT_OFFSITE_RETURN,
                                  "return_id": ret_id})
        loan = self.loans[lid]
        loan.closed = True
        loan.close_seq = close_rec["seq"]
        loan.close_reason = RPT_OFFSITE_RETURN
        loan.close_return_id = ret_id
        self.open_loan.pop(bc, None)
        self._advance_parked(trip)   # 下游报告可能早已挂起，补齐后自动推进
        self.log(f"确认异地归还 {ret_id}（{bc}，柜台 {rpt['actor_id']}）：办结借阅 "
                 f"{lid}；实物仍在异地待发，当前环节 {STAGE_LABEL[trip.stage]}，"
                 f"暂缺 {trip.missing}")
        return {"verdict": ANS_ACCEPTED, "role": ROLE_DESK,
                "receipt_id": rpt["receipt_id"], "barcode": bc, "loan_id": lid,
                "return_id": ret_id, "stage": trip.stage,
                "loan_closed": True, "confirmed": list(trip.confirmed),
                "missing": list(trip.missing), "wal_seq": rec["seq"]}

    # -- 班车接运（第二环） ---------------------------------------------------
    def _handle_pickup(self, rpt: dict[str, Any]) -> dict[str, Any]:
        bc, ret_id = rpt["barcode"], rpt.get("return_id")
        if not ret_id:
            return self._reject(rpt, "BAD_RETURN_ID",
                                "接运凭据必须引用柜台归还凭条号 return_id")
        trip = self.trips.get(ret_id)
        if trip is None or RPT_OFFSITE_RETURN not in trip.confirmed:
            # 柜台异地归还尚未确认：接运报告先挂起，等首环补齐，绝不跳环
            return self._park(rpt, [RPT_OFFSITE_RETURN],
                              reason="班车接运报告先到，柜台异地归还尚未上报，挂起等待")
        if rpt.get("prev_receipt") != trip.desk_receipt:
            return self._reject(rpt, "PREV_MISMATCH",
                                f"接运凭据的上一环 {rpt.get('prev_receipt')!r} 与已确认的"
                                f"柜台归还凭条 {trip.desk_receipt!r} 不一致")
        if rpt.get("loan_id") != trip.loan_id or bc != trip.barcode:
            return self._reject(rpt, "FACT_MISMATCH",
                                f"接运凭据的册/借阅与返库 {ret_id} 不对应"
                                f"（凭据 {rpt.get('loan_id')}/{bc}，"
                                f"链条 {trip.loan_id}/{trip.barcode}）")
        if trip.pickup_receipt is not None:
            return self._reject(rpt, "STAGE_CONFLICT",
                                f"返库 {ret_id} 已有接运凭据 {trip.pickup_receipt}"
                                f"（班车 {trip.shuttle_id}），交接不能重复或替换")
        rec = self._append({"event": "RETURN_REPORT_ACCEPTED",
                            "kind": RPT_PICKUP, "role": ROLE_SHUTTLE,
                            "actor_id": rpt["actor_id"],
                            "receipt_id": rpt["receipt_id"], "barcode": bc,
                            "loan_id": trip.loan_id, "return_id": ret_id,
                            "prev_receipt": trip.desk_receipt,
                            "home_branch": trip.home_branch,
                            "reader_id": self.loans[trip.loan_id].reader_id})
        self.report_index[(ROLE_SHUTTLE, rpt["receipt_id"])] = rec
        trip.events.append(rec)
        trip.pickup_receipt = rpt["receipt_id"]
        trip.shuttle_id = rpt["actor_id"]
        trip.confirmed.append(RPT_PICKUP)
        trip.missing.remove(RPT_PICKUP)
        if RPT_OFFSITE_RETURN in trip.confirmed:
            trip.stage = STAGE_IN_TRANSIT
        self._advance_parked(trip)
        self.log(f"确认班车接运 {rpt['receipt_id']}（班车 {rpt['actor_id']}，"
                 f"返库 {ret_id}）：实物转入在途，当前环节 {STAGE_LABEL[trip.stage]}，"
                 f"暂缺 {trip.missing}")
        return {"verdict": ANS_ACCEPTED, "role": ROLE_SHUTTLE,
                "receipt_id": rpt["receipt_id"], "barcode": bc,
                "loan_id": trip.loan_id, "return_id": ret_id,
                "stage": trip.stage, "confirmed": list(trip.confirmed),
                "missing": list(trip.missing), "wal_seq": rec["seq"]}

    # -- 所属馆收书（第三环） -------------------------------------------------
    def _handle_home(self, rpt: dict[str, Any]) -> dict[str, Any]:
        bc, ret_id = rpt["barcode"], rpt.get("return_id")
        if not ret_id:
            return self._reject(rpt, "BAD_RETURN_ID",
                                "收书凭据必须引用返库号 return_id")
        book = self.books.get(bc)
        # 角色与授权已在 _check_envelope 核验；这里核验物理收书馆就是所属馆
        if book is not None and rpt.get("home_branch") != book.home_branch:
            return self._reject(rpt, "WRONG_HANDLER",
                                f"收书只能由所属馆 {book.home_branch} 验收，"
                                f"报告收书馆 {rpt.get('home_branch')} 无权收书")
        trip = self.trips.get(ret_id)
        if trip is None:
            return self._park(rpt, [RPT_OFFSITE_RETURN, RPT_PICKUP],
                              reason="所属馆收书报告先到，柜台/班车报告均缺失，挂起等待")
        if book is not None and rpt.get("home_branch") != trip.home_branch:
            return self._reject(rpt, "WRONG_HANDLER",
                                f"收书馆 {rpt.get('home_branch')} 不是返库 {ret_id} 的"
                                f"所属馆 {trip.home_branch}")
        if rpt.get("loan_id") != trip.loan_id or bc != trip.barcode:
            return self._reject(rpt, "FACT_MISMATCH",
                                f"收书凭据的册/借阅与返库 {ret_id} 不对应")
        if trip.home_receipt is not None:
            return self._reject(rpt, "STAGE_CONFLICT",
                                f"返库 {ret_id} 已出具收书凭据 {trip.home_receipt}，"
                                f"验收不能重复")
        # 上一环必须是班车接运凭据；链条不允许跳过班车
        if trip.pickup_receipt is not None:
            if rpt.get("prev_receipt") != trip.pickup_receipt:
                return self._reject(rpt, "PREV_MISMATCH",
                                    f"收书凭据的上一环 {rpt.get('prev_receipt')!r} 与已确认"
                                    f"接运凭据 {trip.pickup_receipt!r} 不一致")
        need = [k for k in (RPT_OFFSITE_RETURN, RPT_PICKUP)
                if k not in trip.confirmed]
        if need:
            # 班车/柜台凭据缺失：挂起，绝不能靠收书报告先到就跳过交接
            return self._park(rpt, need,
                              reason=f"收书报告先到，上游环节 {need} 尚未确认，挂起等待")
        rec = self._append({"event": "RETURN_REPORT_ACCEPTED",
                            "kind": RPT_HOME_ARRIVAL, "role": ROLE_HOME,
                            "actor_id": rpt["actor_id"],
                            "receipt_id": rpt["receipt_id"], "barcode": bc,
                            "loan_id": trip.loan_id, "return_id": ret_id,
                            "prev_receipt": trip.pickup_receipt,
                            "home_branch": trip.home_branch,
                            "reader_id": self.loans[trip.loan_id].reader_id})
        self.report_index[(ROLE_HOME, rpt["receipt_id"])] = rec
        trip.events.append(rec)
        trip.home_receipt = rpt["receipt_id"]
        trip.confirmed.append(RPT_HOME_ARRIVAL)
        trip.missing.remove(RPT_HOME_ARRIVAL)
        trip.stage = STAGE_RETURNED_HOME
        recalled = book.recalled if book is not None else False
        self.log(f"确认所属馆收书 {rpt['receipt_id']}（{trip.home_branch}，返库 "
                 f"{ret_id}）：返库完成，实物回到所属馆"
                 + ("；该书带召回标记，收书不解除召回、仍不得出借" if recalled else
                    "；可重新出借"))
        return {"verdict": ANS_ACCEPTED, "role": ROLE_HOME,
                "receipt_id": rpt["receipt_id"], "barcode": bc,
                "loan_id": trip.loan_id, "return_id": ret_id,
                "stage": trip.stage, "confirmed": list(trip.confirmed),
                "missing": [], "recalled": recalled, "wal_seq": rec["seq"]}

    # -- 挂起与自动推进 -------------------------------------------------------
    def _park(self, rpt: dict[str, Any], missing: list[str],
              reason: str) -> dict[str, Any]:
        """下游报告先到：落盘挂起，等缺失的上游报告；不推进任何实物环节。"""
        ret_id = rpt.get("return_id")
        bc, lid = rpt["barcode"], rpt.get("loan_id")
        book = self.books.get(bc)
        trip = self.trips.get(ret_id)
        if trip is None:
            # 骨架：三个环节全部暂缺（含本报告自身的环节，未确认前不算数）
            full_missing = [RPT_OFFSITE_RETURN, RPT_PICKUP, RPT_HOME_ARRIVAL]
            trip = Trip(ret_id, bc, lid,
                        rpt.get("home_branch") or (book.home_branch if book else "?"),
                        desk_branch="?", stage=STAGE_LOANED,
                        confirmed=[], missing=full_missing)
            self.trips[ret_id] = trip
        # 本环节未确认前一律列入暂缺（即便骨架已存在）
        if rpt["kind"] not in trip.missing and rpt["kind"] not in trip.confirmed:
            trip.missing.append(rpt["kind"])
        rec = self._append({"event": "RETURN_REPORT_PARKED", "kind": rpt["kind"],
                            "role": rpt["role"], "actor_id": rpt["actor_id"],
                            "receipt_id": rpt["receipt_id"], "barcode": bc,
                            "loan_id": lid, "return_id": ret_id,
                            "prev_receipt": rpt.get("prev_receipt"),
                            "home_branch": rpt.get("home_branch"),
                            "reader_id": rpt.get("reader_id"),
                            "missing_upstream": list(missing), "reason": reason})
        self.report_index[(rpt["role"], rpt["receipt_id"])] = rec
        trip.events.append(rec)
        # 挂起骨架登记已知事实（便于重放/看板），但不计入 confirmed
        if rpt["kind"] == RPT_PICKUP:
            trip.shuttle_id = rpt["actor_id"]
        self.log(f"挂起 {rpt['role']}/{rpt['receipt_id']}：{reason}；"
                 f"返库 {ret_id} 暂缺 {trip.missing}")
        return {"verdict": ANS_PARKED, "role": rpt["role"],
                "receipt_id": rpt["receipt_id"], "barcode": bc,
                "loan_id": lid, "return_id": ret_id,
                "stage": trip.stage, "confirmed": list(trip.confirmed),
                "missing": list(trip.missing), "wal_seq": rec["seq"]}

    def _advance_parked(self, trip: Trip) -> None:
        """上游报告补齐后，把挂起的下游报告按链自动推进（仍不得跳环）。

        按 WAL（到达）顺序反复消化仍处于 PARKED 的报告直到不动点：班车
        接运先于所属馆收书，同一环节只允许与已确认上一环匹配的第一条推进，
        其余挂起凭据保持挂起（不自动生效，也不覆盖有效链条）。
        """
        progressed = True
        while progressed:
            progressed = False
            parked = [e for e in self.wal.replay()
                      if e.get("event") == "RETURN_REPORT_PARKED"
                      and e.get("return_id") == trip.return_id]
            for e in parked:
                key = (e["role"], e["receipt_id"])
                if self.report_index.get(key, {}).get("event") != "RETURN_REPORT_PARKED":
                    continue  # 已被先前的推进消化
                kind = e["kind"]
                if kind == RPT_PICKUP and RPT_OFFSITE_RETURN in trip.confirmed:
                    if e.get("prev_receipt") not in (None, trip.desk_receipt):
                        continue  # 上一环矛盾：保持挂起，不自动推进
                    if trip.pickup_receipt is not None:
                        continue  # 同一环节已有有效接运，后来的挂起凭据不覆盖
                    trip.pickup_receipt = e["receipt_id"]
                    trip.shuttle_id = e["actor_id"]
                    trip.confirmed.append(RPT_PICKUP)
                    if RPT_PICKUP in trip.missing:
                        trip.missing.remove(RPT_PICKUP)
                    trip.stage = STAGE_IN_TRANSIT
                    self._mark_advanced(e, trip, [RPT_PICKUP])
                    progressed = True
                    break  # 重新扫 WAL（_mark_advanced 已追加新事件）
                if kind == RPT_HOME_ARRIVAL:
                    need = [k for k in (RPT_OFFSITE_RETURN, RPT_PICKUP)
                            if k not in trip.confirmed]
                    if need:
                        continue
                    if e.get("prev_receipt") not in (None, trip.pickup_receipt):
                        continue
                    if trip.home_receipt is not None:
                        continue
                    trip.home_receipt = e["receipt_id"]
                    trip.confirmed.append(RPT_HOME_ARRIVAL)
                    if RPT_HOME_ARRIVAL in trip.missing:
                        trip.missing.remove(RPT_HOME_ARRIVAL)
                    trip.stage = STAGE_RETURNED_HOME
                    self._mark_advanced(e, trip,
                                        [RPT_PICKUP, RPT_HOME_ARRIVAL])
                    progressed = True
                    break

    def _mark_advanced(self, parked_event: dict[str, Any], trip: Trip,
                       advanced: list[str]) -> None:
        loan = self.loans.get(trip.loan_id)
        rec = self._append({"event": "PARKED_REPORT_ADVANCED",
                            "kind": parked_event["kind"],
                            "role": parked_event["role"],
                            "actor_id": parked_event["actor_id"],
                            "receipt_id": parked_event["receipt_id"],
                            "barcode": parked_event["barcode"],
                            "loan_id": parked_event.get("loan_id"),
                            "return_id": trip.return_id,
                            "prev_receipt": parked_event.get("prev_receipt"),
                            "home_branch": trip.home_branch,
                            "reader_id": loan.reader_id if loan else
                                         parked_event.get("reader_id"),
                            "advanced": list(advanced)})
        # 报告索引升级为已推进（保留同一事实只生效一次的语义）
        self.report_index[(parked_event["role"], parked_event["receipt_id"])] = rec
        trip.events.append(rec)
        self.log(f"补齐上游，挂起报告 {parked_event['role']}/"
                 f"{parked_event['receipt_id']} 自动推进；当前环节 "
                 f"{STAGE_LABEL[trip.stage]}，暂缺 {trip.missing or '无'}")

    # ----------------------------------------------------------- 查询/看板
    def _active_trip(self, barcode: str) -> Optional[Trip]:
        for trip in self.trips.values():
            if trip.barcode == barcode and trip.stage != STAGE_RETURNED_HOME:
                return trip
        return None

    def book_state(self, barcode: str) -> dict[str, Any]:
        """单册当前实物与借阅状态（含已确认环节与暂缺确认）。"""
        book = self._require_book(barcode)
        open_id = self.open_loan.get(barcode)
        trip = self._active_trip(barcode)
        finished = [t for t in self.trips.values()
                    if t.barcode == barcode and t.stage == STAGE_RETURNED_HOME]
        if trip is not None:
            stage = trip.stage
            confirmed, missing = list(trip.confirmed), list(trip.missing)
            ret_id = trip.return_id
        elif open_id is not None:
            stage = STAGE_LOANED
            confirmed, missing, ret_id = [], [], None
        elif finished:
            # 完成异地返库后在馆：保留返库三环节凭据，而不是伪装成普通归还
            last = finished[-1]
            stage = STAGE_RETURNED_HOME
            confirmed, missing, ret_id = list(last.confirmed), [], last.return_id
        else:
            stage = STAGE_HOME
            confirmed, missing, ret_id = [RPT_NORMAL_RETURN], [], None
        return {"barcode": barcode, "home_branch": book.home_branch,
                "recalled": book.recalled, "stage": stage,
                "stage_label": STAGE_LABEL[stage], "open_loan_id": open_id,
                "return_id": ret_id, "confirmed": confirmed, "missing": missing,
                "loan_history": list(self.loan_seq_by_book.get(barcode, []))}

    def trip_view(self, return_id: str) -> dict[str, Any]:
        trip = self.trips.get(return_id)
        if trip is None:
            raise RepatError(f"返库号 {return_id} 不存在")
        snap = trip.snapshot()
        loan = self.loans.get(trip.loan_id)
        snap["loan_closed"] = loan.closed if loan else None
        snap["loan_close_reason"] = loan.close_reason if loan else None
        snap["recalled"] = self.books[trip.barcode].recalled
        snap["can_reloan"] = (trip.stage == STAGE_RETURNED_HOME
                              and not self.books[trip.barcode].recalled)
        return snap

    def all_trips(self) -> list[dict[str, Any]]:
        return [self.trip_view(rid) for rid in sorted(self.trips)]

    def board_text(self) -> str:
        lines = ["=" * 78,
                 "异地还书 · 返库跟踪看板（按中心 WAL 处理顺序，任意到达顺序结果一致）",
                 "=" * 78]
        if not self.trips:
            lines.append("（尚无异地返库）")
        for rid in sorted(self.trips):
            t = self.trips[rid]
            loan = self.loans.get(t.loan_id)
            lines.append(f"返库 {rid}｜条码 {t.barcode}｜原借阅 {t.loan_id}"
                         f"（读者 {loan.reader_id if loan else '?'}）")
            lines.append(f"  异地柜台 {t.desk_branch} → 班车 {t.shuttle_id or '—'} "
                         f"→ 所属馆 {t.home_branch}")
            lines.append(f"  借阅办结：{'是（' + str(loan.close_reason) + '）' if loan and loan.closed else '否'}")
            lines.append(f"  当前实物环节：{STAGE_LABEL[t.stage]}")
            lines.append("  已确认环节："
                         + ("、".join(t.confirmed) if t.confirmed else "无"))
            lines.append("  暂缺确认：" + ("、".join(t.missing) if t.missing else "无（链齐）"))
            chain = [f"柜台 {t.desk_receipt or '—'}",
                     f"班车 {t.pickup_receipt or '—'}",
                     f"所属馆 {t.home_receipt or '—'}"]
            lines.append("  凭据链：" + " → ".join(chain))
            if self.books[t.barcode].recalled:
                lines.append("  召回标记：生效中（收书不解除，返库后仍不得出借）")
            lines.append("-" * 78)
        # 借阅与在馆单册
        lines.append("【借阅台账】")
        for lid in sorted(self.loans):
            ln = self.loans[lid]
            status = "未还" if not ln.closed else f"已办结（{ln.close_reason}）"
            lines.append(f"  {lid}｜{ln.barcode}｜读者 {ln.reader_id}｜{status}")
        lines.append("=" * 78)
        return "\n".join(lines)

    def outbox_audit(self) -> dict[str, Any]:
        """统计中心收到的各类报告结论（供演示/测试核对）。"""
        counts: dict[str, int] = {}
        for e in self.wal.replay():
            if e["event"] in ("RETURN_REPORT_ACCEPTED", "RETURN_REPORT_PARKED",
                              "REPORT_REJECTED", "PARKED_REPORT_ADVANCED",
                              "NORMAL_RETURN_LOGGED"):
                counts[e["event"]] = counts.get(e["event"], 0) + 1
        return dict(sorted(counts.items()))

    # ----------------------------------------------------------- 幂等辅助
    def _op_hit(self, op_id: Optional[str], event_name: str,
                **match: Any) -> Optional[dict[str, Any]]:
        if not op_id:
            return None
        rec = self.op_index.get(op_id)
        if rec is None:
            return None
        if rec.get("event") != event_name:
            raise OpConflict(
                f"操作编号 {op_id} 首次用于 {rec.get('event')}，"
                f"不能作为 {event_name} 重送")
        for k, v in match.items():
            if rec.get(k) != v:
                raise OpConflict(
                    f"操作编号 {op_id} 重送载荷与首次不一致（字段 {k}："
                    f"首次 {rec.get(k)!r}，本次 {v!r}）")
        return rec


# ------------------------------------------------------------- 经办方基类
class _Actor:
    """经办方共同行为：只持有自己的 WAL 与 outbox，绝不访问别人的存储。"""

    role = "ACTOR"

    def __init__(self, wal: DurableLog, actor_id: str, center: ReturnCenter,
                 online: bool = True, echo: bool = True) -> None:
        if center.actors.get(actor_id) not in (None, self.role):
            raise UnknownActor(
                f"经办方 {actor_id} 在中心登记的角色不是 {self.role}")
        self.wal = wal
        self.actor_id = actor_id
        self.center = center
        self.online = online
        self.echo = echo
        self.trace: list[str] = []
        self._lock = threading.RLock()
        # 离线上报：receipt_id -> OutboxRecord（重放 WAL 恢复）
        self.outbox: dict[str, dict[str, Any]] = {}
        self._rebuild_outbox()

    def log(self, text: str) -> None:
        self.trace.append(text)
        if self.echo:
            print(f"[{self.role}:{self.actor_id}] {text}")

    def _rebuild_outbox(self) -> None:
        for e in self.wal.replay():
            if e["event"] == "OUTBOX_DELIVERY":
                rec = {"receipt_id": e["receipt_id"], "report": e["report"],
                        "delivered": e["delivered"], "verdict": e.get("verdict")}
                self.outbox[e["receipt_id"]] = rec
                if e["delivered"]:
                    self.outbox.pop(e["receipt_id"], None)

    def _deliver(self, receipt: Receipt) -> dict[str, Any]:
        """先把凭据落本地 WAL，再尝试上报；离线则留 outbox 可重送。"""
        with self._lock:
            report = receipt.to_report()
            if receipt.receipt_id not in self.outbox and not self._receipt_exists(
                    receipt.receipt_id):
                self._persist_receipt(receipt)
            if not self.online:
                rec = self._append_outbox(receipt.receipt_id, report, delivered=False,
                                          verdict=None)
                self.outbox[receipt.receipt_id] = rec
                self.log(f"中心不可达，{receipt.kind} 凭据 {receipt.receipt_id} "
                         f"已落本地 WAL 并进入 outbox，可凭本地记录重送")
                return {"delivered": False, "verdict": None,
                        "receipt_id": receipt.receipt_id, "offline": True}
            return self._send(receipt.receipt_id, report)

    def _send(self, receipt_id: str, report: dict[str, Any]) -> dict[str, Any]:
        try:
            ans = self.center.receive_report(report)
        except RepatError as exc:
            # 信封级拒收（未授权/角色错误等）：记本地失败留痕，异常抛给经办方
            self._append_outbox(receipt_id, report, delivered=True,
                                verdict=f"ERROR:{type(exc).__name__}")
            self.outbox.pop(receipt_id, None)
            self.log(f"中心拒收 {receipt_id}：{type(exc).__name__}: {exc}")
            raise
        rec = self._append_outbox(receipt_id, report, delivered=True,
                                  verdict=ans["verdict"])
        self.outbox.pop(receipt_id, None)
        self.log(f"凭据 {receipt_id} 上报完成，中心结论 {ans['verdict']}"
                 + (f"（{ans.get('missing')} 暂缺）" if ans.get("missing") else ""))
        out = {"delivered": True, **ans}
        if ans["verdict"] == ANS_REJECTED:
            # 业务级拒收：本地留痕可追查，但抛出明确异常，调用方不能当成办结
            raise CenterRejected(ans)
        return out

    def resend_pending(self, raise_on_reject: bool = False) -> list[dict[str, Any]]:
        """重送全部未传凭据（网络恢复/重启后调用），逐条返回中心结论。

        默认吞掉单条拒收、把结论（含 ``error``）放进结果列表，保证一条失败
        不阻断其余凭据重送；``raise_on_reject=True`` 时遇首条拒收即抛出。
        """
        results: list[dict[str, Any]] = []
        with self._lock:
            for rid in list(self.outbox):
                rec = self.outbox[rid]
                if not self.online:
                    results.append({"receipt_id": rid, "delivered": False,
                                    "offline": True})
                    continue
                try:
                    results.append(self._send(rid, rec["report"]))
                except CenterRejected as exc:
                    item = {"receipt_id": rid, "delivered": True,
                            "verdict": ANS_REJECTED, "error": str(exc),
                            **exc.answer}
                    results.append(item)
                    if raise_on_reject:
                        raise
        return results

    def set_online(self, online: bool) -> None:
        self.online = online
        self.log(f"网络状态切换为 {'在线' if online else '离线'}")

    def pending_receipts(self) -> list[str]:
        return sorted(self.outbox)

    def resend_receipt(self, receipt_id: str) -> dict[str, Any]:
        """按本地凭据号重送一张已开具凭据（含此前已送达、现需再确认的旧凭据）。

        只读本经办方自己 WAL 里的凭据记录；离线则留 outbox，在线则重新上报，
        中心按 ``(角色, 凭据号)`` 幂等处理，同一事实只生效一次。
        """
        with self._lock:
            # 先看 outbox（未送达的离线上报）
            rec = self.outbox.get(receipt_id)
            if rec is not None:
                if not self.online:
                    return {"delivered": False, "verdict": None,
                            "receipt_id": receipt_id, "offline": True}
                return self._send(receipt_id, rec["report"])
            # 已送达过的凭据：从本地凭据事件里找回原报告再重送
            ev = self.wal.find(lambda e: e.get("receipt_id") == receipt_id
                               and e["event"] in self._receipt_events())
            if ev is None:
                raise OpConflict(f"本地 WAL 没有凭据 {receipt_id}，无法重送")
            if not self.online:
                rec = self._append_outbox(receipt_id, ev["receipt"],
                                          delivered=False, verdict=None)
                self.outbox[receipt_id] = rec
                return {"delivered": False, "verdict": None,
                        "receipt_id": receipt_id, "offline": True}
            return self._send(receipt_id, ev["receipt"])

    def _append_outbox(self, receipt_id: str, report: dict[str, Any],
                       delivered: bool, verdict: Optional[str]) -> dict[str, Any]:
        rec = self.wal.append({"event": "OUTBOX_DELIVERY",
                               "receipt_id": receipt_id, "report": report,
                               "delivered": delivered, "verdict": verdict})
        return {"receipt_id": receipt_id, "report": report,
                "delivered": delivered, "verdict": verdict, "seq": rec["seq"]}

    def _receipt_exists(self, receipt_id: str) -> bool:
        return self.wal.find(lambda e: e.get("receipt_id") == receipt_id
                             and e["event"] in self._receipt_events()) is not None

    def _receipt_events(self) -> tuple[str, ...]:
        raise NotImplementedError

    def _receipt_event_name(self, receipt: Receipt) -> str:
        """凭据类型 -> 本经办方 WAL 事件名（子类给出映射）。"""
        raise NotImplementedError

    def _persist_receipt(self, receipt: Receipt) -> None:
        """统一的本地凭据落盘：顶层带 receipt_id，正文是完整报告信封。"""
        self.wal.append({"event": self._receipt_event_name(receipt),
                         "receipt_id": receipt.receipt_id,
                         "receipt": receipt.to_report()})

    def _stored_report(self, receipt_id: str) -> Optional[dict[str, Any]]:
        ev = self.wal.find(lambda e: e.get("receipt_id") == receipt_id
                           and e["event"] in self._receipt_events())
        return ev["receipt"] if ev else None

    def _resend_if_known(self, receipt: Receipt) -> Optional[dict[str, Any]]:
        """同号凭据已存在时：同事实则重送原凭据，异事实则报编号挪用。"""
        stored = self._stored_report(receipt.receipt_id)
        if stored is None:
            return None
        if stored != receipt.to_report():
            raise OpConflict(
                f"凭据号 {receipt.receipt_id} 已用于另一事实，"
                f"同号重送载荷与首次不一致；中心与本地有效链条保持不变")
        self.log(f"凭据 {receipt.receipt_id} 已存在，按本地记录重送同一事实")
        return self.resend_receipt(receipt.receipt_id)


# ------------------------------------------------------------- 异地柜台
class BranchCounter(_Actor):
    """异地馆服务台：离线也能凭借出回执扫码开异地归还凭条；也办普通归还。

    ``actor_id`` 是中心授权的经办方身份；``branch_id`` 是物理分馆号
    （普通归还时与书的所属馆比较）。
    """

    role = ROLE_DESK

    def __init__(self, wal: DurableLog, actor_id: str, center: ReturnCenter,
                 branch_id: Optional[str] = None,
                 online: bool = True, echo: bool = True) -> None:
        super().__init__(wal, actor_id, center, online=online, echo=echo)
        self.branch_id = branch_id or actor_id
        # 重启后按本地 WAL 已开凭条数续号，避免新凭条号与历史凭据碰撞
        self._seq = sum(1 for e in wal.replay()
                        if e["event"] in self._receipt_events())

    def _receipt_events(self) -> tuple[str, ...]:
        return ("OFFSITE_RECEIPT_ISSUED", "NORMAL_RECEIPT_ISSUED")

    def _next_id(self, prefix: str) -> str:
        self._seq += 1
        return f"{prefix}-{self.actor_id}-{self._seq:03d}"

    def accept_offsite_return(self, barcode: str, loan_id: str,
                              home_branch: str, reader_id: Optional[str] = None,
                              receipt_id: Optional[str] = None) -> dict[str, Any]:
        """读者异地还书：扫借出回执 + 扫码，离线也开凭条并接下实物。"""
        with self._lock:
            rid = receipt_id or self._next_id("RET")
            receipt = Receipt(rid, RPT_OFFSITE_RETURN, ROLE_DESK, self.actor_id,
                              barcode, loan_id, rid, prev_receipt=None,
                              home_branch=home_branch, reader_id=reader_id,
                              branch=self.branch_id)
            known = self._resend_if_known(receipt)
            if known is not None:
                return known
            self._persist_receipt(receipt)
            self.log(f"异地还书接下实物 {barcode}（凭借出回执 {loan_id}），"
                     f"开具归还凭条 {rid}（一次返库的锚点）")
            return self._deliver(receipt)

    def accept_normal_return(self, barcode: str, loan_id: str,
                             reader_id: Optional[str] = None,
                             receipt_id: Optional[str] = None) -> dict[str, Any]:
        """所属馆柜台扫到实物的普通归还（本柜台即所属馆时）。"""
        with self._lock:
            rid = receipt_id or self._next_id("NRET")
            receipt = Receipt(rid, RPT_NORMAL_RETURN, ROLE_DESK, self.actor_id,
                              barcode, loan_id, None, prev_receipt=None,
                              home_branch=self.branch_id, reader_id=reader_id,
                              branch=self.branch_id)
            known = self._resend_if_known(receipt)
            if known is not None:
                return known
            self._persist_receipt(receipt)
            self.log(f"普通归还 {barcode}（所属馆 {self.branch_id} 扫到实物），"
                     f"凭据 {rid}")
            return self._deliver(receipt)

    def _receipt_event_name(self, receipt: Receipt) -> str:
        return ("OFFSITE_RECEIPT_ISSUED" if receipt.kind == RPT_OFFSITE_RETURN
                else "NORMAL_RECEIPT_ISSUED")

    def receipts(self) -> list[dict[str, Any]]:
        return [e["receipt"] for e in self.wal.replay()
                if e["event"] in self._receipt_events()]


# ------------------------------------------------------------- 馆际班车
class Shuttle(_Actor):
    """馆际班车：从异地柜台接书时出具接运凭据，关联柜台归还凭条。"""

    role = ROLE_SHUTTLE

    def __init__(self, wal: DurableLog, shuttle_id: str, center: ReturnCenter,
                 online: bool = True, echo: bool = True) -> None:
        super().__init__(wal, shuttle_id, center, online=online, echo=echo)
        self.shuttle_id = shuttle_id
        self._seq = sum(1 for e in wal.replay()
                        if e["event"] in self._receipt_events())

    def _receipt_events(self) -> tuple[str, ...]:
        return ("PICKUP_RECEIPT_ISSUED",)

    def _receipt_event_name(self, receipt: Receipt) -> str:
        return "PICKUP_RECEIPT_ISSUED"

    def pickup(self, barcode: str, loan_id: str, return_id: str,
               desk_receipt_id: str, home_branch: str,
               reader_id: Optional[str] = None,
               receipt_id: Optional[str] = None) -> dict[str, Any]:
        """从异地柜台接书：凭据必须引用柜台归还凭条（上一环）。"""
        with self._lock:
            rid = receipt_id or f"PICK-{self.shuttle_id}-{self._seq + 1:03d}"
            self._seq += 1
            receipt = Receipt(rid, RPT_PICKUP, ROLE_SHUTTLE, self.shuttle_id,
                              barcode, loan_id, return_id,
                              prev_receipt=desk_receipt_id,
                              home_branch=home_branch, reader_id=reader_id)
            known = self._resend_if_known(receipt)
            if known is not None:
                return known
            self.log(f"从柜台接走 {barcode}（返库 {return_id}），出具接运凭据 "
                     f"{rid}，关联上一环 {desk_receipt_id}")
            return self._deliver(receipt)


# ------------------------------------------------------------- 所属馆
class HomeBranch(_Actor):
    """所属馆：从班车验收收书时出具收书凭据，关联班车接运凭据。

    ``actor_id`` 是中心授权的经办方身份（写进报告、做角色核验）；
    ``branch_id`` 是物理分馆号（与书的 ``home_branch`` 比较，判断是否有权收书）。
    """

    role = ROLE_HOME

    def __init__(self, wal: DurableLog, actor_id: str, center: ReturnCenter,
                 branch_id: Optional[str] = None,
                 online: bool = True, echo: bool = True) -> None:
        super().__init__(wal, actor_id, center, online=online, echo=echo)
        self.branch_id = branch_id or actor_id
        self._seq = sum(1 for e in wal.replay()
                        if e["event"] in self._receipt_events())

    def _receipt_events(self) -> tuple[str, ...]:
        return ("HOME_RECEIPT_ISSUED",)

    def _receipt_event_name(self, receipt: Receipt) -> str:
        return "HOME_RECEIPT_ISSUED"

    def receive_from_shuttle(self, barcode: str, loan_id: str, return_id: str,
                             pickup_receipt_id: str,
                             reader_id: Optional[str] = None,
                             receipt_id: Optional[str] = None) -> dict[str, Any]:
        """从班车验收实物：收书凭据关联接运凭据，返库到此环完成。"""
        with self._lock:
            rid = receipt_id or f"HOME-{self.actor_id}-{self._seq + 1:03d}"
            self._seq += 1
            receipt = Receipt(rid, RPT_HOME_ARRIVAL, ROLE_HOME, self.actor_id,
                              barcode, loan_id, return_id,
                              prev_receipt=pickup_receipt_id,
                              home_branch=self.branch_id, reader_id=reader_id)
            known = self._resend_if_known(receipt)
            if known is not None:
                return known
            self.log(f"从班车验收收书 {barcode}（返库 {return_id}），出具收书凭据 "
                     f"{rid}，关联上一环 {pickup_receipt_id}；返库交接完成")
            return self._deliver(receipt)
