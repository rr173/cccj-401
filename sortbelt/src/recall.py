"""到馆后的召回服务：开袋登记、重叠核查推断、召回管控、借还与持久恢复。

本模块是在原有自动分拣（``main.py``/``nodes.py``）与排车封车
（``loading.py``）流程之上新增的**分馆到馆召回子系统**，仍然全部是
逻辑模拟，不接任何硬件，也不修改原有模块。

业务故事与领域规则（与需求逐条对应）
------------------------------------
分馆收到封车清单（:class:`loading.SealManifest`）送来的运输袋后，可能把
几袋书倒在同一张工作台上贴本馆条码，只保留每袋原有册数。此后某袋被召回，
馆员必须知道：哪些书必须停止外借、哪些已借出要联系读者、新核查能放行
哪些书。

1. **袋的身份**：运输袋由 ``(封车清单号 manifest_id, 袋号 bag_id)``
   共同标识。封车清单的每个停靠馆（收货馆）下列出本馆应取出的袋；
   开袋登记只能由清单为这些袋列出的收货馆提交；每个袋只能登记一次。
2. **开袋登记** :meth:`RecallDesk.open_registration`：提交收货馆、若干
   运输袋、与袋对齐的正整数册数、以及本批在系统内全局唯一的条码。
   一次登记最多 ``MAX_BOOKS_PER_REGISTRATION = 16`` 册；各袋册数之和
   必须恰好等于条码数。登记时每册恰好属于其中一袋，但归属未知。
3. **核查记录** :meth:`RecallDesk.add_verification`：为同一次登记补交
   一条「指定条码组 ``S`` 中恰有 ``k`` 册来自指定袋 ``g``」的基数约束。
   新记录必须与**全部已接受记录 + 各袋册数**同时可满足；矛盾则整笔
   拒绝（不落事件、不改内存），原有管控继续有效。
4. **归属推断** :func:`analyze_theory`：把「条码→袋」建成带各袋精确
   配额与核查基数等式的约束满足问题，用带状态记忆的回溯求每个条码
   在**所有**可行归属中可能落入的袋集合（n≤16，状态空间有界）。
   - 某条码的可能袋集合恰为 ``{g}`` ⇒ 它**确定来自**袋 ``g``；
   - ``g`` 在其可能袋集合中但不唯一 ⇒ 它**仍有可能来自**袋 ``g``。
5. **召回** :meth:`RecallDesk.recall_bag` 针对清单中的某一袋，可早于
   开袋登记。召回视图 :meth:`RecallDesk.recall_view` 在袋未登记时给出
   ``UNREGISTERED``；登记后区分「确定来自该袋」与「仍有可能来自该袋」。
   管控规则是**可能性口径**：只要存在一种符合全部资料的归属让某册来自
   任一已召回袋，该册就拦住新借出（``possible(book) ∩ recalled_bags
   ≠ ∅``）。核查使某册从所有已召回袋的可能集合中消失时，自动解除其
   召回管控，原借阅事实保留。
6. **借还** :meth:`RecallDesk.loan_book` / :meth:`RecallDesk.return_book`：
   按条码借出给读者，同一册同时至多一笔未还借阅。借出时若处于召回
   管控则抛 :class:`LoanBlocked` 并写一条 ``LOAN_DENIED`` 决策审计；
   已有借阅的归还照常办理，仍受影响的书归还后在看板上转为「扣留」。
7. **同一处理顺序**：所有命令在服务台的全局可重入锁内做检查—决策—
   落盘，WAL 事件序号就是全局处理顺序；每笔借出回执带 ``wal_seq``。
   :func:`audit_wal_events` 可重放整条 WAL 前缀，逐条核对借出/拒绝决策
   与当时顺序下的管控状态一致（并发线程也被同一把锁串行化）。
8. **持久化**：登记、核查、召回、借还、拒绝审计全部追加到本服务自己的
   ``wal.jsonl``（先写日志再改内存）；新建 :class:`RecallDesk` 重放即
   恢复全部资料、未还借阅与操作去重表，推断结果由事件重新计算。

本地入口
========
* Python API：``from recall import RecallDesk``（见 ``recall_cli.py``）；
* 命令行：``python3 -I recall_cli.py --root <目录> board``；
* 可复跑示例：``python3 -I recall_demo.py``（复用原分拣与封车流程）；
* 验收：``python3 -I test_recall.py``（WAL 全部用临时目录）。
"""
from __future__ import annotations

import json
import os
import threading
from dataclasses import dataclass, field
from functools import lru_cache
from typing import Any, Optional

from storage import DurableLog

MAX_BOOKS_PER_REGISTRATION = 16


# ------------------------------------------------------------- 异常体系
class RecallError(RuntimeError):
    """召回服务业务规则被破坏（登记/核查/召回/借还校验失败）。"""


class ManifestUnknown(RecallError):
    """引用的封车清单或袋不在已知清单中。"""


class BranchMismatch(RecallError):
    """开袋登记的收货馆不是封车清单为该袋列出的收货馆。"""


class BagAlreadyRegistered(RecallError):
    """同一运输袋已在某次开袋登记中登记（每袋只能登记一次）。"""


class BarcodeAlreadyUsed(RecallError):
    """条码已在本系统其他登记批次中出现（条码全局唯一）。"""


class VerificationContradiction(RecallError):
    """新核查记录与既有册数/核查资料矛盾，整笔拒绝且不留痕。"""


class LoanRejected(RecallError):
    """借出被规则拒绝（管控中/已有未还借阅/条码未知）。"""


class LoanBlocked(LoanRejected):
    """该书存在一种符合资料的归属使其来自已召回袋，禁止新借出。"""


class AlreadyLoaned(LoanRejected):
    """同一册已有一笔未还借阅。"""


class UnknownBarcode(LoanRejected):
    """条码不属于任何已登记批次。"""


class NoOpenLoan(RecallError):
    """归还的书当前没有未还借阅。"""


class OpConflict(RecallError):
    """操作编号首次用于别的操作或重送载荷不一致。"""


# ------------------------------------------------------------- 数据模型
@dataclass(frozen=True)
class BagRef:
    """运输袋的全局标识：封车清单号 + 袋号。"""
    manifest_id: str
    bag_id: str

    @property
    def key(self) -> tuple[str, str]:
        return (self.manifest_id, self.bag_id)

    def to_dict(self) -> dict[str, str]:
        return {"manifest_id": self.manifest_id, "bag_id": self.bag_id}

    @classmethod
    def coerce(cls, ref: "BagRef | tuple[str, str] | list[str]") -> "BagRef":
        if isinstance(ref, BagRef):
            return ref
        if isinstance(ref, (tuple, list)) and len(ref) == 2:
            return cls(str(ref[0]), str(ref[1]))
        raise RecallError(f"袋标识必须是 (封车清单号, 袋号)，得到 {ref!r}")


@dataclass(frozen=True)
class ManifestInfo:
    """一份已知封车清单及其按收货馆列出的袋。"""
    manifest_id: str
    deliveries: tuple["StopBags", ...]          # 按清单停靠次序
    truck_id: Optional[str] = None
    source: str = "manual"                        # seal / manual

    def __post_init__(self) -> None:
        if not self.manifest_id:
            raise RecallError("封车清单号不能为空")
        if not self.deliveries:
            raise RecallError(f"清单 {self.manifest_id} 没有任何停靠交货记录")

    @property
    def bag_branch(self) -> dict[tuple[str, str], str]:
        out: dict[tuple[str, str], str] = {}
        for d in self.deliveries:
            for b in d.bags:
                k = (self.manifest_id, b)
                if k in out:
                    raise RecallError(
                        f"清单 {self.manifest_id} 中袋 {b} 出现在多个收货馆")
                out[k] = d.branch
        return out

    def branch_of(self, bag_id: str) -> Optional[str]:
        return self.bag_branch.get((self.manifest_id, bag_id))

    def all_bags(self) -> list[str]:
        return [b for d in self.deliveries for b in d.bags]

    def to_dict(self) -> dict[str, Any]:
        return {
            "manifest_id": self.manifest_id, "truck_id": self.truck_id,
            "source": self.source,
            "deliveries": [{"branch": d.branch, "bags": list(d.bags)}
                           for d in self.deliveries],
        }


@dataclass(frozen=True)
class StopBags:
    branch: str
    bags: tuple[str, ...]


@dataclass
class Registration:
    reg_id: str
    branch: str
    refs: list[BagRef]                 # 与 counts 对齐
    counts: list[int]                  # 每袋正整数册数
    barcodes: list[str]                # 本批唯一条码（顺序即推断下标顺序）
    record_ids: list[str] = field(default_factory=list)
    opened_seq: Optional[int] = None
    op_id: Optional[str] = None

    def bag_index(self, ref: BagRef) -> int:
        for i, r in enumerate(self.refs):
            if r.key == ref.key:
                return i
        raise RecallError(
            f"登记 {self.reg_id} 不包含袋 {ref.manifest_id}/{ref.bag_id}")


@dataclass(frozen=True)
class Verification:
    record_id: str
    reg_id: str
    bag_index: int
    bag: BagRef
    group: tuple[str, ...]
    count: int
    seq: Optional[int] = None
    op_id: Optional[str] = None


@dataclass(frozen=True)
class RecallRecord:
    ref: BagRef
    reason: str
    seq: Optional[int] = None
    op_id: Optional[str] = None


@dataclass(frozen=True)
class LoanRecord:
    barcode: str
    reader_id: str
    loan_seq: Optional[int] = None
    op_id: Optional[str] = None


@dataclass(frozen=True)
class Analysis:
    """一次归属推断的结果。

    ``possible[i]`` 是第 ``i`` 个条码在**所有可行归属**中可能落入的
    登记内袋下标集合（非空，因为理论可满足）。
    """
    possible: tuple[frozenset[int], ...]

    def bag_barcodes(self, j: int, barcodes: list[str]) -> tuple[list[str], list[str]]:
        """返回袋 j 的 (确定来自, 仍有可能来自) 条码，按登记顺序。"""
        definite: list[str] = []
        maybe: list[str] = []
        for i, bc in enumerate(barcodes):
            p = self.possible[i]
            if j not in p:
                continue
            if p == frozenset({j}):
                definite.append(bc)
            else:
                maybe.append(bc)
        return definite, maybe


@dataclass(frozen=True)
class RecallBagView:
    """某张召回令针对的袋的清单视图。"""
    ref: BagRef
    branch: Optional[str]               # 清单列出的收货馆（未知清单时 None）
    reason: str
    recall_seq: Optional[int]
    registered: bool
    reg_id: Optional[str]
    definite: list[str]
    possible: list[str]

    @property
    def status(self) -> str:
        return "REGISTERED" if self.registered else "UNREGISTERED"


@dataclass(frozen=True)
class AffectedBook:
    barcode: str
    reg_id: str
    status: str                         # DETAIN / CONTACT / FREE
    borrower: Optional[str]
    controlling: list[BagRef]           # 使该书被管控的已召回袋（可能口径）
    forced_recall: bool                 # 是否确定来自某个已召回袋


# ------------------------------------------------------------- 归属推断
def group_mask(group: list[str] | tuple[str, ...],
               barcodes: list[str]) -> int:
    """把条码组转成 barcodes 下标位掩码（n≤16）。"""
    index = {b: i for i, b in enumerate(barcodes)}
    mask = 0
    for b in group:
        if b not in index:
            raise RecallError(f"核查条码 {b} 不在登记批次 {barcodes} 中")
        mask |= 1 << index[b]
    return mask


def analyze_theory(n: int, quotas: list[int],
                   constraints: list[tuple[int, int, int]]
                   ) -> tuple[bool, tuple[frozenset[int], ...]]:
    """求解「n 个条码 → m 个袋」的精确配额 + 基数等式 CSP。

    参数
    ----
    n: 条码数（≤16）；
    quotas[j]: 袋 j 的精确册数（正整数，和为 n）；
    constraints: 每项 ``(group_mask, bag_j, k)``，表示条码组掩码中恰有
      ``k`` 册归属袋 ``bag_j``。

    返回 ``(satisfiable, possible)``；``possible[i]`` 是条码 i 在所有解中
    可能归属的袋下标集合。算法按固定条码顺序做记忆化回溯，状态为
    ``(已分配位数 i, 各袋已用配额 used, 各核查已满足计数 prog)``，并用
    核查的剩余可满足区间与袋剩余配额剪枝；再沿所有能到达可行叶的转移
    前向收集每个 (条码, 袋) 的可能性，因此不必枚举可能多达 n! 的解。
    """
    m = len(quotas)
    cons = [(mask, j, k) for mask, j, k in constraints]

    def prune_ok(i: int, used: tuple[int, ...], prog: tuple[int, ...]) -> bool:
        for r, (mask, j, k) in enumerate(cons):
            a = prog[r]
            unassigned_in_group = (mask & ~((1 << i) - 1)).bit_count()
            rem_slots = quotas[j] - used[j]
            # 已计入该袋的不能回退；还需 k-a 册来自未分配成员，
            # 其数量既不能超过组内未分配成员数，也不能超过袋剩余位。
            if a > k or k - a > unassigned_in_group or k - a > rem_slots:
                return False
        return True

    @lru_cache(maxsize=None)
    def good(i: int, used: tuple[int, ...], prog: tuple[int, ...]) -> bool:
        if not prune_ok(i, used, prog):
            return False
        if i == n:
            return all(prog[r] == k for r, (_, _, k) in enumerate(cons))
        for j in range(m):
            if used[j] >= quotas[j]:
                continue
            new_used = list(used)
            new_used[j] += 1
            new_prog = list(prog)
            bit = 1 << i
            for r, (mask, gj, _k) in enumerate(cons):
                if (mask & bit) and gj == j:
                    new_prog[r] += 1
            if good(i + 1, tuple(new_used), tuple(new_prog)):
                return True
        return False

    zero_used = tuple(0 for _ in range(m))
    zero_prog = tuple(0 for _ in range(len(cons)))
    if not good(0, zero_used, zero_prog):
        return False, tuple(frozenset() for _ in range(n))

    possible: list[set[int]] = [set() for _ in range(n)]
    seen: set[tuple[int, tuple[int, ...], tuple[int, ...]]] = set()
    stack: list[tuple[int, tuple[int, ...], tuple[int, ...]]] = [
        (0, zero_used, zero_prog)]
    while stack:
        i, used, prog = stack.pop()
        state = (i, used, prog)
        if state in seen:
            continue
        seen.add(state)
        if i == n:
            continue
        bit = 1 << i
        for j in range(m):
            if used[j] >= quotas[j]:
                continue
            new_used = list(used)
            new_used[j] += 1
            new_prog = list(prog)
            for r, (mask, gj, _k) in enumerate(cons):
                if (mask & bit) and gj == j:
                    new_prog[r] += 1
            tu, tp = tuple(new_used), tuple(new_prog)
            if good(i + 1, tu, tp):
                possible[i].add(j)
                stack.append((i + 1, tu, tp))
    return True, tuple(frozenset(p) for p in possible)


# ------------------------------------------------------------- 召回服务台
class RecallDesk:
    """到馆召回服务台：清单导入、开袋登记、核查、召回、借还，全部进 WAL。"""

    def __init__(self, wal: DurableLog, echo: bool = True) -> None:
        self.wal = wal
        self.echo = echo
        self.trace: list[str] = []
        self._lock = threading.RLock()
        self.manifests: dict[str, ManifestInfo] = {}
        self.registrations: dict[str, Registration] = {}
        self.reg_by_bagkey: dict[tuple[str, str], str] = {}
        self.barcode_reg: dict[str, str] = {}
        self.verifications: dict[str, Verification] = {}
        self.recalls: dict[tuple[str, str], RecallRecord] = {}
        self.open_loans: dict[str, LoanRecord] = {}
        self.op_index: dict[str, dict] = {}
        self.analyses: dict[str, Analysis] = {}
        self._rebuild()

    # ------------------------------------------------------- 日志/输出
    def log(self, text: str) -> None:
        self.trace.append(text)
        if self.echo:
            print(f"[召回服务] {text}")

    def _append(self, event: dict[str, Any]) -> dict[str, Any]:
        return self.wal.append(event)

    # ------------------------------------------------------- 重放恢复
    def _rebuild(self) -> None:
        for e in self.wal.replay():
            name = e["event"]
            op_id = e.get("op_id")
            if op_id:
                self.op_index[op_id] = e
            if name == "MANIFEST_IMPORTED":
                info = ManifestInfo(
                    e["manifest_id"],
                    tuple(StopBags(d["branch"], tuple(d["bags"]))
                          for d in e["deliveries"]),
                    truck_id=e.get("truck_id"), source=e.get("source", "manual"))
                self.manifests[info.manifest_id] = info
            elif name == "REGISTRATION_OPENED":
                reg = Registration(
                    e["reg_id"], e["branch"],
                    [BagRef(b["manifest_id"], b["bag_id"]) for b in e["bags"]],
                    [b["count"] for b in e["bags"]],
                    list(e["barcodes"]),
                    opened_seq=e["seq"], op_id=e.get("op_id"))
                self.registrations[reg.reg_id] = reg
                for ref in reg.refs:
                    self.reg_by_bagkey[ref.key] = reg.reg_id
                for bc in reg.barcodes:
                    self.barcode_reg[bc] = reg.reg_id
            elif name == "VERIFICATION_ACCEPTED":
                v = Verification(
                    e["record_id"], e["reg_id"], e["bag_index"],
                    BagRef(e["bag"]["manifest_id"], e["bag"]["bag_id"]),
                    tuple(e["group"]), e["count"],
                    seq=e["seq"], op_id=e.get("op_id"))
                self.verifications[v.record_id] = v
                self.registrations[v.reg_id].record_ids.append(v.record_id)
            elif name == "RECALL_ISSUED":
                r = RecallRecord(
                    BagRef(e["manifest_id"], e["bag_id"]),
                    e.get("reason", ""), seq=e["seq"], op_id=e.get("op_id"))
                self.recalls[r.ref.key] = r
            elif name == "LOAN_ISSUED":
                loan = LoanRecord(e["barcode"], e["reader_id"],
                                  loan_seq=e["seq"], op_id=e.get("op_id"))
                self.open_loans[loan.barcode] = loan
            elif name == "BOOK_RETURNED":
                self.open_loans.pop(e["barcode"], None)
            # LOAN_DENIED 为决策审计，不重建状态
        for reg_id in self.registrations:
            self.analyses[reg_id] = self._compute_analysis(reg_id)

    # ------------------------------------------------------- 清单导入
    def register_manifest(self, manifest_id: str,
                          deliveries: "dict[str, list[str]] | list[tuple[str, list[str]]]",
                          op_id: Optional[str] = None,
                          truck_id: Optional[str] = None,
                          source: str = "manual") -> ManifestInfo:
        """登记一份封车清单及其按收货馆列出的袋（本地入口/外部清单）。

        ``deliveries`` 可以是 ``{分馆: [袋号...]}`` 或
        ``[(分馆, [袋号...]), ...]``（后者保留停靠次序）。
        """
        with self._lock:
            hit = self._op_hit(op_id, "MANIFEST_IMPORTED",
                               manifest_id=manifest_id)
            if hit is not None:
                return self.manifests[manifest_id]

            if isinstance(deliveries, dict):
                items = list(deliveries.items())
            else:
                items = [(br, list(bags)) for br, bags in deliveries]
            stops: list[StopBags] = []
            seen_bags: set[tuple[str, str]] = set()
            for branch, bags in items:
                if not branch or not isinstance(branch, str):
                    raise RecallError("封车清单的收货馆不能为空")
                if not bags:
                    raise RecallError(
                        f"清单 {manifest_id} 的 {branch} 馆交货袋列表为空")
                norm = tuple(str(b) for b in bags)
                if len(set(norm)) != len(norm):
                    raise RecallError(
                        f"清单 {manifest_id} 的 {branch} 馆袋号重复：{norm}")
                for b in norm:
                    k = (manifest_id, b)
                    if k in seen_bags:
                        raise RecallError(
                            f"清单 {manifest_id} 中袋 {b} 重复出现在多个收货馆")
                    seen_bags.add(k)
                stops.append(StopBags(branch, norm))

            existing = self.manifests.get(manifest_id)
            info = ManifestInfo(manifest_id, tuple(stops), truck_id=truck_id,
                                source=source)
            if existing is not None:
                if existing.to_dict()["deliveries"] != info.to_dict()["deliveries"]:
                    raise RecallError(
                        f"封车清单号 {manifest_id} 已登记但交货内容不一致")
                return existing

            rec = self._append({"event": "MANIFEST_IMPORTED",
                                "manifest_id": manifest_id,
                                "truck_id": truck_id, "source": source,
                                "deliveries": [{"branch": d.branch,
                                                "bags": list(d.bags)}
                                               for d in stops],
                                "op_id": op_id})
            if op_id:
                self.op_index[op_id] = rec
            self.manifests[manifest_id] = info
            self.log(f"导入封车清单 {manifest_id}（{source}）："
                     + "；".join(f"{d.branch}馆={list(d.bags)}" for d in stops))
            return info

    def import_seal_manifest(self, manifest: Any,
                             op_id: Optional[str] = None) -> ManifestInfo:
        """把 ``loading.SealManifest``（封车成功产物）导入召回服务。"""
        deliveries = [(d.branch, list(d.bags))
                      for d in manifest.stops_detail if d.bags]
        return self.register_manifest(
            manifest.manifest_id, deliveries, op_id=op_id,
            truck_id=getattr(manifest, "truck_id", None), source="seal")

    def import_loading_yard(self, yard: Any) -> int:
        """导入一个 ``LoadingYard`` 上全部已签发封车清单，返回新导入份数。"""
        n = 0
        for m in getattr(yard, "seals", []):
            if m.manifest_id not in self.manifests:
                self.import_seal_manifest(m)
                n += 1
        return n

    # ------------------------------------------------------- 开袋登记
    def open_registration(self, reg_id: str, branch: str,
                          bags: list[BagRef | tuple[str, str]],
                          counts: list[int],
                          barcodes: list[str],
                          op_id: Optional[str] = None) -> Registration:
        """开袋登记：收货馆 + 若干运输袋及每袋册数 + 本批唯一条码。"""
        with self._lock:
            hit = self._op_hit(op_id, "REGISTRATION_OPENED", reg_id=reg_id)
            if hit is not None:
                return self.registrations[reg_id]

            if not reg_id or not isinstance(reg_id, str):
                raise RecallError("登记编号不能为空")
            if reg_id in self.registrations:
                raise RecallError(f"开袋登记 {reg_id} 已存在")
            if not branch or not isinstance(branch, str):
                raise RecallError("收货馆不能为空")
            if not bags:
                raise RecallError("开袋登记至少要有一个运输袋")
            if len(bags) != len(counts):
                raise RecallError("运输袋列表与每袋册数列表长度必须一致")
            refs = [BagRef.coerce(b) for b in bags]
            if len({r.key for r in refs}) != len(refs):
                raise RecallError(f"登记 {reg_id} 中运输袋重复：{refs}")
            for c in counts:
                if not isinstance(c, int) or isinstance(c, bool) or c <= 0:
                    raise RecallError(f"每袋册数必须是正整数，得到 {c!r}")
            if not barcodes or any(not isinstance(b, str) or not b for b in barcodes):
                raise RecallError("条码列表不能为空且每个条码必须是非空字符串")
            if len(set(barcodes)) != len(barcodes):
                raise RecallError("本批条码有重复（系统内条码必须唯一）")
            if len(barcodes) > MAX_BOOKS_PER_REGISTRATION:
                raise RecallError(
                    f"一次登记最多 {MAX_BOOKS_PER_REGISTRATION} 册，"
                    f"本次 {len(barcodes)} 册")
            total = sum(counts)
            if total != len(barcodes):
                raise RecallError(
                    f"各袋册数之和 {total} 与条码数 {len(barcodes)} 不一致")

            for ref, c in zip(refs, counts):
                info = self.manifests.get(ref.manifest_id)
                if info is None:
                    raise ManifestUnknown(
                        f"封车清单 {ref.manifest_id} 未知：召回服务尚未导入该清单")
                listed_branch = info.branch_of(ref.bag_id)
                if listed_branch is None:
                    raise ManifestUnknown(
                        f"清单 {ref.manifest_id} 中没有袋 {ref.bag_id}")
                if listed_branch != branch:
                    raise BranchMismatch(
                        f"袋 {ref.manifest_id}/{ref.bag_id} 在封车清单中由 "
                        f"{listed_branch} 馆收货，不能由 {branch} 馆登记"
                        f"（只能由清单列出的收货馆登记）")
                owner = self.reg_by_bagkey.get(ref.key)
                if owner is not None:
                    raise BagAlreadyRegistered(
                        f"袋 {ref.manifest_id}/{ref.bag_id} 已在登记 {owner} "
                        f"中登记，每袋只能登记一次")
            for bc in barcodes:
                owner = self.barcode_reg.get(bc)
                if owner is not None:
                    raise BarcodeAlreadyUsed(
                        f"条码 {bc} 已在登记 {owner} 中使用，条码在系统内必须唯一")

            rec = self._append({
                "event": "REGISTRATION_OPENED", "reg_id": reg_id,
                "branch": branch,
                "bags": [{"manifest_id": r.manifest_id, "bag_id": r.bag_id,
                          "count": c} for r, c in zip(refs, counts)],
                "barcodes": list(barcodes), "op_id": op_id})
            if op_id:
                self.op_index[op_id] = rec
            reg = Registration(reg_id, branch, refs, list(counts),
                                list(barcodes), opened_seq=rec["seq"], op_id=op_id)
            self.registrations[reg_id] = reg
            for r in refs:
                self.reg_by_bagkey[r.key] = reg_id
            for bc in barcodes:
                self.barcode_reg[bc] = reg_id
            self.analyses[reg_id] = self._compute_analysis(reg_id)
            self.log(f"开袋登记 {reg_id}（{branch} 馆）：{len(refs)} 袋 "
                     f"{[(r.bag_id, c) for r, c in zip(refs, counts)]}，"
                     f"共 {len(barcodes)} 册条码 {list(barcodes)}；"
                     f"初始归属未知，全部组合待核查")
            return reg

    # ------------------------------------------------------- 核查记录
    def add_verification(self, record_id: str, reg_id: str,
                         bag: BagRef | tuple[str, str],
                         group: list[str] | tuple[str, ...],
                         count: int,
                         op_id: Optional[str] = None) -> tuple[Verification, dict]:
        """补交一条核查：``group`` 中恰有 ``count`` 册来自 ``bag``。

        新约束与既有全部资料做整体可满足性校验；矛盾时抛
        :class:`VerificationContradiction` 且不写任何事件。
        返回 ``(核查记录, 管控变化)``，变化含本次证据自动放行/新受控条码。
        """
        with self._lock:
            hit = self._op_hit(op_id, "VERIFICATION_ACCEPTED",
                               record_id=record_id)
            if hit is not None:
                v = self.verifications[record_id]
                return v, {"released": [], "newly_controlled": [],
                           "replayed": True, "wal_seq": hit["seq"]}

            reg = self.registrations.get(reg_id)
            if reg is None:
                raise RecallError(f"登记 {reg_id} 不存在，不能补交核查")
            if not record_id or record_id in self.verifications:
                raise RecallError(f"核查记录号 {record_id} 已存在")
            ref = BagRef.coerce(bag)
            try:
                j = reg.bag_index(ref)
            except RecallError:
                raise RecallError(
                    f"核查指定的袋 {ref.manifest_id}/{ref.bag_id} 不属于登记 {reg_id}")
            group = tuple(group)
            if not group:
                raise RecallError("核查条码组不能为空")
            if len(set(group)) != len(group):
                raise RecallError(f"核查条码组 {group} 内有条码重复")
            for bc in group:
                if bc not in reg.barcodes:
                    raise RecallError(
                        f"核查条码 {bc} 不属于登记 {reg_id} 的批次 {reg.barcodes}")
            if not isinstance(count, int) or isinstance(count, bool):
                raise RecallError(f"核查册数必须是整数，得到 {count!r}")
            if count < 0 or count > len(group):
                raise RecallError(
                    f"核查册数 {count} 必须在 0..组内条码数 {len(group)} 之间")

            before = self._control_snapshot(reg)
            trial = self._constraints(reg) + [(group_mask(group, reg.barcodes), j, count)]
            sat, possible = analyze_theory(
                len(reg.barcodes), reg.counts, trial)
            if not sat:
                msg = (f"核查记录 {record_id} 被整笔拒绝：「组 {list(group)} 中恰 "
                       f"{count} 册来自 {ref.bag_id}」与登记 {reg_id} 的各袋册数及 "
                       f"已接受的 {len(reg.record_ids)} 条核查无法同时成立；"
                       f"原有管控继续有效")
                self.log("拒绝矛盾核查 " + record_id + "（不落事件）："
                         + f"group={list(group)} bag={ref.bag_id} k={count}")
                raise VerificationContradiction(msg)

            rec = self._append({
                "event": "VERIFICATION_ACCEPTED", "record_id": record_id,
                "reg_id": reg_id, "bag_index": j, "bag": ref.to_dict(),
                "group": list(group), "count": count, "op_id": op_id})
            if op_id:
                self.op_index[op_id] = rec
            v = Verification(record_id, reg_id, j, ref, group, count,
                             seq=rec["seq"], op_id=op_id)
            self.verifications[record_id] = v
            reg.record_ids.append(record_id)
            self.analyses[reg_id] = Analysis(possible)
            after = self._control_snapshot(reg)
            released = sorted(before["controlled"] - after["controlled"],
                              key=reg.barcodes.index)
            newly = sorted(after["controlled"] - before["controlled"],
                           key=reg.barcodes.index)
            self.log(f"接受核查 {record_id}：{list(group)} 中恰 {count} 册来自 "
                     f"{ref.bag_id}（第 {j + 1} 袋）；推断更新："
                     f"自动解除管控 {released or '无'}，新增受控 {newly or '无'}")
            return v, {"released": released, "newly_controlled": newly,
                       "replayed": False, "wal_seq": rec["seq"]}

    # ------------------------------------------------------- 召回
    def recall_bag(self, manifest_id: str, bag_id: str,
                   reason: str = "", op_id: Optional[str] = None) -> RecallRecord:
        """对封车清单中的某一袋签发召回（可早于开袋登记）。"""
        with self._lock:
            hit = self._op_hit(op_id, "RECALL_ISSUED",
                               manifest_id=manifest_id, bag_id=bag_id)
            if hit is not None:
                return self.recalls[(manifest_id, bag_id)]

            info = self.manifests.get(manifest_id)
            if info is None:
                raise ManifestUnknown(f"封车清单 {manifest_id} 未知，不能对其袋召回")
            if info.branch_of(bag_id) is None:
                raise ManifestUnknown(
                    f"清单 {manifest_id} 中没有袋 {bag_id}，不能召回")
            key = (manifest_id, bag_id)
            if key in self.recalls:
                self.log(f"召回 {manifest_id}/{bag_id} 已存在（{self.recalls[key].reason}），"
                         f"自然幂等返回，不重复签发")
                return self.recalls[key]

            rec = self._append({
                "event": "RECALL_ISSUED", "manifest_id": manifest_id,
                "bag_id": bag_id, "reason": reason, "op_id": op_id})
            if op_id:
                self.op_index[op_id] = rec
            r = RecallRecord(BagRef(manifest_id, bag_id), reason,
                             seq=rec["seq"], op_id=op_id)
            self.recalls[key] = r
            owner = self.reg_by_bagkey.get(key)
            if owner is None:
                self.log(f"签发召回 {manifest_id}/{bag_id}（{reason or '未填原因'}）："
                         f"该袋尚未开袋登记，召回清单将显示 UNREGISTERED")
            else:
                reg = self.registrations[owner]
                an = self.analyses[owner]
                j = reg.bag_index(r.ref)
                candidates = [bc for i, bc in enumerate(reg.barcodes)
                              if j in an.possible[i]]
                self.log(f"签发召回 {manifest_id}/{bag_id}（{reason or '未填原因'}）："
                         f"袋已登记于 {owner}，当前可能来自该袋的条码 {candidates}")
            return r

    # ------------------------------------------------------- 借出/归还
    def loan_book(self, barcode: str, reader_id: str,
                  op_id: Optional[str] = None) -> dict:
        """按条码把书借给读者；受召回可能性管控或已有未还借阅则拒绝。"""
        with self._lock:
            hit = self._op_hit(op_id, "LOAN_ISSUED",
                                barcode=barcode, reader_id=reader_id)
            if hit is not None:
                return {"op_id": op_id, "replayed": True,
                        "wal_seq": hit["seq"], "barcode": barcode,
                        "reader_id": reader_id}

            if not reader_id or not isinstance(reader_id, str):
                raise RecallError("读者编号不能为空")
            reg_id = self.barcode_reg.get(barcode)
            if reg_id is None:
                self._deny_loan(barcode, reader_id, "UNKNOWN_BARCODE",
                                f"条码 {barcode} 不属于任何开袋登记批次")
                raise UnknownBarcode(f"条码 {barcode} 未在召回服务登记，不能借出")
            if barcode in self.open_loans:
                cur = self.open_loans[barcode]
                self._deny_loan(
                    barcode, reader_id, "ALREADY_LOANED",
                    f"{barcode} 已借给读者 {cur.reader_id}（WAL seq={cur.loan_seq}），"
                    f"同一册同时只能有一笔未还借阅")
                raise AlreadyLoaned(
                    f"书 {barcode} 已有未还借阅（读者 {cur.reader_id}），不能重复借出")

            state = self.control_state(barcode)
            if state["controlled"]:
                refs = ", ".join(f"{r.manifest_id}/{r.bag_id}"
                                 for r in state["controlling"])
                detail = (f"书 {barcode} 存在符合全部资料的归属使其可能来自已召回袋"
                          f"（{refs}），按可能性口径停止新借出")
                self._deny_loan(barcode, reader_id, "RECALL_CONTROL", detail,
                                controlling=state["controlling"])
                raise LoanBlocked(
                    f"条码 {barcode} 处于召回管控中，禁止新借出：{detail}")

            rec = self._append({"event": "LOAN_ISSUED", "barcode": barcode,
                                "reader_id": reader_id, "op_id": op_id})
            if op_id:
                self.op_index[op_id] = rec
            loan = LoanRecord(barcode, reader_id, loan_seq=rec["seq"], op_id=op_id)
            self.open_loans[barcode] = loan
            self.log(f"借出 {barcode} -> 读者 {reader_id}（处理序号 seq={rec['seq']}，"
                     f"当前无召回管控）op={op_id or '-'}")
            return {"op_id": op_id, "replayed": False, "wal_seq": rec["seq"],
                    "barcode": barcode, "reader_id": reader_id,
                    "loan_seq": rec["seq"]}

    def return_book(self, barcode: str, op_id: Optional[str] = None) -> dict:
        """归还按条码办理；不管召回状态，归还后仍受控则由看板转为扣留。"""
        with self._lock:
            hit = self._op_hit(op_id, "BOOK_RETURNED", barcode=barcode)
            if hit is not None:
                return {"op_id": op_id, "replayed": True,
                        "wal_seq": hit["seq"], "barcode": barcode,
                        "reader_id": hit.get("reader_id")}
            loan = self.open_loans.get(barcode)
            if loan is None:
                raise NoOpenLoan(f"书 {barcode} 当前没有未还借阅，无需归还")
            rec = self._append({"event": "BOOK_RETURNED", "barcode": barcode,
                                "reader_id": loan.reader_id,
                                "loan_seq": loan.loan_seq, "op_id": op_id})
            if op_id:
                self.op_index[op_id] = rec
            self.open_loans.pop(barcode)
            state = self.control_state(barcode)
            after = "仍受召回管控，归还后转为扣留" if state["controlled"] else \
                    "已无召回管控，归还后回馆可正常外借"
            self.log(f"归还 {barcode}（原借读者 {loan.reader_id}，"
                     f"借出 seq={loan.loan_seq}）seq={rec['seq']}：{after}")
            return {"op_id": op_id, "replayed": False, "wal_seq": rec["seq"],
                    "barcode": barcode, "reader_id": loan.reader_id,
                    "still_controlled": state["controlled"]}

    def _deny_loan(self, barcode: str, reader_id: Optional[str],
                   reason_code: str, detail: str,
                   controlling: Optional[list[BagRef]] = None) -> None:
        """写一条借出拒绝审计（决策顺序证据），随后调用方抛异常。"""
        self._append({"event": "LOAN_DENIED", "barcode": barcode,
                      "reader_id": reader_id, "reason_code": reason_code,
                      "detail": detail,
                      "controlling": [r.to_dict() for r in (controlling or [])]})

    # ------------------------------------------------------- 推断/管控
    def _constraints(self, reg: Registration) -> list[tuple[int, int, int]]:
        out: list[tuple[int, int, int]] = []
        for vid in reg.record_ids:
            v = self.verifications[vid]
            out.append((group_mask(v.group, reg.barcodes), v.bag_index, v.count))
        return out

    def _compute_analysis(self, reg_id: str) -> Analysis:
        reg = self.registrations[reg_id]
        sat, possible = analyze_theory(
            len(reg.barcodes), reg.counts, self._constraints(reg))
        if not sat:  # WAL 自己写的已接受记录不应矛盾；发生说明日志损坏
            raise RecallError(f"登记 {reg_id} 重放后推断不可满足，WAL 数据异常")
        return Analysis(possible)

    def _recalled_indices(self, reg: Registration) -> set[int]:
        return {j for j, ref in enumerate(reg.refs) if ref.key in self.recalls}

    def _control_snapshot(self, reg: Registration) -> dict[str, set[str]]:
        """当前资料下该登记每册是否受控（受控条码集合）等快照。"""
        an = self.analyses[reg.reg_id]
        q = self._recalled_indices(reg)
        controlled: set[str] = set()
        for i, bc in enumerate(reg.barcodes):
            if an.possible[i] & q:
                controlled.add(bc)
        return {"controlled": controlled}

    def control_state(self, barcode: str) -> dict[str, Any]:
        """返回单册当前管控状态（借出决策与看板共用同一口径）。"""
        reg_id = self.barcode_reg.get(barcode)
        if reg_id is None:
            return {"known": False, "controlled": False, "controlling": [],
                    "forced_recall": False}
        reg = self.registrations[reg_id]
        an = self.analyses[reg_id]
        i = reg.barcodes.index(barcode)
        q = self._recalled_indices(reg)
        hit = an.possible[i] & q
        controlling = [reg.refs[j] for j in sorted(hit)]
        forced = len(an.possible[i]) == 1 and bool(hit)
        return {"known": True, "reg_id": reg_id, "controlled": bool(hit),
                "controlling": controlling, "forced_recall": forced,
                "possible_bag_indices": sorted(an.possible[i])}

    # ------------------------------------------------------- 召回视图/看板
    def recall_view(self, manifest_id: str, bag_id: str) -> RecallBagView:
        """单个召回袋的清单视图：未登记 / 确定来自 / 仍可能来自。"""
        key = (manifest_id, bag_id)
        r = self.recalls.get(key)
        info = self.manifests.get(manifest_id)
        branch = info.branch_of(bag_id) if info else None
        reg_id = self.reg_by_bagkey.get(key)
        if r is None:
            raise RecallError(f"袋 {manifest_id}/{bag_id} 尚未签发召回")
        if reg_id is None:
            return RecallBagView(r.ref, branch, r.reason, r.seq, False, None,
                                  [], [])
        reg = self.registrations[reg_id]
        an = self.analyses[reg_id]
        j = reg.bag_index(r.ref)
        definite, maybe = an.bag_barcodes(j, reg.barcodes)
        return RecallBagView(r.ref, branch, r.reason, r.seq, True, reg_id,
                              definite, maybe)

    def recall_board(self) -> list[RecallBagView]:
        """按召回签发顺序返回全部召回袋视图。"""
        return [self.recall_view(m, b) for (m, b) in self.recalls]

    def affected_books(self) -> list[AffectedBook]:
        """全部登记批次的书册管控清单（扣留 / 待联系 / 已解除）。"""
        out: list[AffectedBook] = []
        for reg_id in self.registrations:
            reg = self.registrations[reg_id]
            an = self.analyses[reg_id]
            q = self._recalled_indices(reg)
            for i, bc in enumerate(reg.barcodes):
                hit = an.possible[i] & q
                controlling = [reg.refs[j] for j in sorted(hit)]
                loan = self.open_loans.get(bc)
                if hit:
                    status = "CONTACT" if loan is not None else "DETAIN"
                else:
                    status = "FREE"
                forced = len(an.possible[i]) == 1 and bool(hit)
                out.append(AffectedBook(
                    bc, reg_id, status,
                    loan.reader_id if loan is not None else None,
                    controlling, forced))
        return out

    def detain_list(self) -> list[AffectedBook]:
        return [a for a in self.affected_books() if a.status == "DETAIN"]

    def contact_list(self) -> list[AffectedBook]:
        return [a for a in self.affected_books() if a.status == "CONTACT"]

    def released_list(self) -> list[AffectedBook]:
        """证据已把该书排除出所有已召回袋（自动解除管控）的书。"""
        recalled_keys = set(self.recalls)
        out = []
        for a in self.affected_books():
            if a.status != "FREE":
                continue
            reg = self.registrations[a.reg_id]
            # 只列「确实曾在召回资料范围内、现在被排除」的书：
            # 其批次中存在已召回袋，且该书可能袋集合与召回袋不相交。
            if any(ref.key in recalled_keys for ref in reg.refs):
                out.append(a)
        return out

    # ------------------------------------------------------- 文本渲染
    def recall_list_text(self, v: RecallBagView) -> str:
        head = (f"召回清单｜封车清单 {v.ref.manifest_id} / 袋 {v.ref.bag_id}"
                + (f"（清单收货馆：{v.branch}）" if v.branch else "")
                + f"｜召回序号 seq={v.recall_seq}｜原因：{v.reason or '—'}")
        if not v.registered:
            return (head + "\n  状态：目标袋**尚未开袋登记**——召回先于到馆登记；"
                    "登记并接受核查后，本清单将按全部资料区分确定/可能归属。")
        lines = [head, f"  开袋登记：{v.reg_id}"]
        if v.definite:
            lines.append(f"  确定来自该袋（{len(v.definite)} 册，必须停止外借并扣留）："
                         + ", ".join(v.definite))
        else:
            lines.append("  确定来自该袋：无")
        if v.possible:
            lines.append(f"  仍有可能来自该袋（{len(v.possible)} 册，可能性口径一并管控）："
                         + ", ".join(v.possible))
        else:
            lines.append("  仍有可能来自该袋：无")
        return "\n".join(lines)

    def board_text(self) -> str:
        lines = ["=" * 72, "到馆召回管控看板（按 WAL 处理顺序与全部已接受资料计算）",
                 "=" * 72]
        views = self.recall_board()
        if not views:
            lines.append("（尚无召回令）")
        for v in views:
            lines.append(self.recall_list_text(v))
            lines.append("-" * 72)

        detain = self.detain_list()
        contact = self.contact_list()
        released = self.released_list()
        lines.append(f"【在馆 · 扣留】{len(detain)} 册（不得外借，待召回处置）")
        for a in detain:
            tag = "确定来自召回袋" if a.forced_recall else \
                  "可能来自召回袋：" + "/".join(f"{r.bag_id}" for r in a.controlling)
            lines.append(f"  {a.barcode}（登记 {a.reg_id}）[{tag}]")
        lines.append(f"【外借中 · 待联系】{len(contact)} 册（需联系当前借阅人）")
        for a in contact:
            tag = "确定来自召回袋" if a.forced_recall else \
                  "可能来自召回袋：" + "/".join(f"{r.bag_id}" for r in a.controlling)
            lines.append(f"  {a.barcode}｜当前借阅人 {a.borrower}"
                         f"（登记 {a.reg_id}）[{tag}]")
        lines.append(f"【证据排除 · 自动解除召回管控】{len(released)} 册"
                     f"（原借阅事实保留）")
        for a in released:
            where = f"仍在借：读者 {a.borrower}" if a.borrower else "已在馆"
            lines.append(f"  {a.barcode}（登记 {a.reg_id}，{where}）")
        lines.append("=" * 72)
        return "\n".join(lines)

    # ------------------------------------------------------- 幂等辅助
    def _op_hit(self, op_id: Optional[str], event_name: str,
                **match: Any) -> Optional[dict]:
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


# ------------------------------------------------------------- 处理顺序审计
def audit_wal_events(events: list[dict[str, Any]]) -> dict[str, Any]:
    """按 WAL 事件顺序前缀重放，逐条核对借出决策与同一处理顺序一致。

    对每条 ``LOAN_ISSUED`` 核对：当时条码已登记、无未还借阅、且按此前
    全部登记/核查/召回资料该书不受控；对每条 ``LOAN_DENIED`` 核对其
    ``reason_code`` 与前缀状态相符；``BOOK_RETURNED`` 核对确有未还借阅。
    返回 ``{"ok": bool, "checks": [...], "errors": [...]}``。
    """
    manifests: dict[str, ManifestInfo] = {}
    regs: dict[str, dict[str, Any]] = {}
    recalls: set[tuple[str, str]] = set()
    open_loans: dict[str, str] = {}
    checks: list[dict[str, Any]] = []
    errors: list[str] = []
    # 同一登记在同一核查前缀下的推断结果只算一次（借还事件很多时避免重复求解）
    analysis_cache: dict[tuple[str, int], tuple[bool, tuple[frozenset[int], ...]]] = {}

    def analysis_for(r: dict[str, Any]):
        key = (r["reg_id"], len(r["record_ids"]))
        cached = analysis_cache.get(key)
        if cached is not None:
            return cached
        constraints = []
        for vid in r["record_ids"]:
            v = r["verifications"][vid]
            constraints.append((group_mask(v["group"], r["barcodes"]),
                                v["bag_index"], v["count"]))
        result = analyze_theory(len(r["barcodes"]), r["counts"], constraints)
        analysis_cache[key] = result
        return result

    def controlled_at(barcode: str) -> tuple[bool, list[BagRef]]:
        rid = None
        for r in regs.values():
            if barcode in r["barcodes"]:
                rid = r["reg_id"]
                break
        if rid is None:
            return False, []
        r = regs[rid]
        _sat, possible = analysis_for(r)
        idx = r["barcodes"].index(barcode)
        q = {j for j, ref in enumerate(r["refs"]) if ref.key in recalls}
        hit = possible[idx] & q
        return bool(hit), [r["refs"][j] for j in sorted(hit)]

    for e in events:
        name = e["event"]
        seq = e.get("seq")
        if name == "MANIFEST_IMPORTED":
            manifests[e["manifest_id"]] = ManifestInfo(
                e["manifest_id"],
                tuple(StopBags(d["branch"], tuple(d["bags"]))
                      for d in e["deliveries"]),
                truck_id=e.get("truck_id"), source=e.get("source", "manual"))
        elif name == "REGISTRATION_OPENED":
            refs = [BagRef(b["manifest_id"], b["bag_id"]) for b in e["bags"]]
            regs[e["reg_id"]] = {
                "reg_id": e["reg_id"], "branch": e["branch"], "refs": refs,
                "counts": [b["count"] for b in e["bags"]],
                "barcodes": list(e["barcodes"]), "record_ids": [],
                "verifications": {}}
        elif name == "VERIFICATION_ACCEPTED":
            r = regs[e["reg_id"]]
            r["record_ids"].append(e["record_id"])
            r["verifications"][e["record_id"]] = e
        elif name == "RECALL_ISSUED":
            recalls.add((e["manifest_id"], e["bag_id"]))
        elif name == "LOAN_ISSUED":
            bc, reader = e["barcode"], e["reader_id"]
            problems = []
            if bc not in {b for r in regs.values() for b in r["barcodes"]}:
                problems.append("借出时条码尚未登记")
            if bc in open_loans:
                problems.append(f"借出时已有未还借阅（{open_loans[bc]}）")
            ctrl, _refs = controlled_at(bc)
            if ctrl:
                problems.append("借出时该书处于召回管控")
            ok = not problems
            checks.append({"seq": seq, "kind": "LOAN_ISSUED", "barcode": bc,
                            "reader": reader, "ok": ok, "problems": problems})
            if not ok:
                errors.append(f"seq={seq} LOAN_ISSUED {bc}: {'; '.join(problems)}")
            else:
                open_loans[bc] = reader
        elif name == "BOOK_RETURNED":
            bc = e["barcode"]
            if bc not in open_loans:
                errors.append(f"seq={seq} BOOK_RETURNED {bc}: 前缀中无未还借阅")
                checks.append({"seq": seq, "kind": "BOOK_RETURNED",
                               "barcode": bc, "ok": False,
                               "problems": ["无未还借阅"]})
            else:
                open_loans.pop(bc, None)
                checks.append({"seq": seq, "kind": "BOOK_RETURNED",
                               "barcode": bc, "ok": True, "problems": []})
        elif name == "LOAN_DENIED":
            bc, code = e["barcode"], e["reason_code"]
            problems: list[str] = []
            known = bc in {b for r in regs.values() for b in r["barcodes"]}
            ctrl, _refs = controlled_at(bc) if known else (False, [])
            if code == "UNKNOWN_BARCODE" and known:
                problems.append("拒绝原因 UNKNOWN_BARCODE 但条码已登记")
            if code == "ALREADY_LOANED" and bc not in open_loans:
                problems.append("拒绝原因 ALREADY_LOANED 但前缀中无未还借阅")
            if code == "RECALL_CONTROL" and not ctrl:
                problems.append("拒绝原因 RECALL_CONTROL 但前缀状态不受控")
            ok = not problems
            checks.append({"seq": seq, "kind": "LOAN_DENIED", "barcode": bc,
                           "reason": code, "ok": ok, "problems": problems})
            if not ok:
                errors.append(f"seq={seq} LOAN_DENIED {bc} [{code}]: "
                              + "; ".join(problems))
    return {"ok": not errors, "checks": checks, "errors": errors,
            "open_loans_final": dict(open_loans)}


def audit_wal(wal: DurableLog) -> dict[str, Any]:
    return audit_wal_events(list(wal.replay()))


def load_manifest_json(path: str) -> dict[str, Any]:
    """读取本地清单 JSON：可以是 SealManifest.to_dict() 形状或
    ``{"manifest_id": ..., "deliveries": [{"branch":..., "bags":[...]}]}``。

    返回归一化字典（含 ``source``：``seal`` 或 ``manual``）。
    """
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    if "stops_detail" in data:  # SealManifest 字典
        return {
            "manifest_id": data["manifest_id"],
            "truck_id": data.get("truck_id"),
            "source": "seal",
            "deliveries": [{"branch": d["branch"], "bags": d["bags"]}
                           for d in data["stops_detail"] if d.get("bags")]}
    if "deliveries" not in data or "manifest_id" not in data:
        raise RecallError(
            f"清单 JSON {path} 需含 manifest_id 与 deliveries（或 stops_detail）")
    data.setdefault("source", "manual")
    return data
