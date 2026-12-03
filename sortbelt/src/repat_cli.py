#!/usr/bin/env python3
"""异地还书与返库服务的本地命令行入口（可直接调用，无需起服务）。

中心与各经办方各自打开自己目录下的 WAL（存储隔离）：

* ``<root>/CENTER/wal.jsonl``   中心（书目/授权/借阅/报告汇聚/状态机）
* ``<root>/DESK-<分馆>/wal.jsonl``  异地柜台（归还凭条 + outbox）
* ``<root>/SHUTTLE-<班车>/wal.jsonl``  馆际班车（接运凭据 + outbox）
* ``<root>/HOME-<分馆>/wal.jsonl``  所属馆（收书凭据 + outbox）

每次调用都是新进程、重放各自 WAL 恢复状态后执行一条命令，因此可在
shell / 脚本 / 其它程序中本地调用，也能演示「关机重开后找回未传凭据」。

示例（在 src 目录下）::

    python3 -I repat_cli.py --root ../data_repat actor add --id DESK-B --role DESK
    python3 -I repat_cli.py --root ../data_repat book add --barcode b01 --home A
    python3 -I repat_cli.py --root ../data_repat loan --barcode b01 --reader 林小夏
    python3 -I repat_cli.py --root ../data_repat desk --desk DESK-B --branch B offsite \
        --barcode b01 --loan LOAN-b01-001 --home A --receipt RET-B-001 --offline
    python3 -I repat_cli.py --root ../data_repat desk --desk DESK-B --branch B resend
    python3 -I repat_cli.py --root ../data_repat shuttle --id S1 pickup \
        --barcode b01 --loan LOAN-b01-001 --return RET-B-001 --prev RET-B-001 --home A
    python3 -I repat_cli.py --root ../data_repat home --actor HOME-A --branch A receive \
        --barcode b01 --loan LOAN-b01-001 --return RET-B-001 --prev PICK-S1-001
    python3 -I repat_cli.py --root ../data_repat board
"""
from __future__ import annotations

import argparse
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from repatriation import (  # noqa: E402
    BranchCounter,
    CenterRejected,
    HomeBranch,
    RepatError,
    ReturnCenter,
    Shuttle,
    ROLE_DESK,
    ROLE_HOME,
    ROLE_SHUTTLE,
)
from storage import DurableLog  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
PROJECT = os.path.dirname(HERE)
DEFAULT_ROOT = os.path.join(PROJECT, "data_repat")
CENTER_NODE = "CENTER"


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="repat_cli.py",
        description="异地还书/返库服务本地命令行（柜台/班车/所属馆各自独立 WAL）")
    p.add_argument("--root", default=DEFAULT_ROOT,
                   help=f"WAL 根目录（默认 {DEFAULT_ROOT}）")
    sub = p.add_subparsers(dest="cmd", required=True)

    # 中心：授权经办方
    pa = sub.add_parser("actor", help="登记授权经办方")
    asub = pa.add_subparsers(dest="actor_cmd", required=True)
    paa = asub.add_parser("add")
    paa.add_argument("--id", required=True)
    paa.add_argument("--role", required=True, choices=[ROLE_DESK, ROLE_SHUTTLE, ROLE_HOME])
    paa.add_argument("--op", default=None)

    # 中心：书目 / 召回
    pb = sub.add_parser("book", help="登记书目或处置召回标记")
    bsub = pb.add_subparsers(dest="book_cmd", required=True)
    pba = bsub.add_parser("add")
    pba.add_argument("--barcode", required=True)
    pba.add_argument("--home", required=True, help="所属馆（沿用开袋登记）")
    pba.add_argument("--recalled", action="store_true")
    pba.add_argument("--op", default=None)
    pbr = bsub.add_parser("recall")
    pbr.add_argument("--barcode", required=True)
    pbl = bsub.add_parser("lift")
    pbl.add_argument("--barcode", required=True)

    # 中心：借出
    pl = sub.add_parser("loan", help="中心发放借阅（借出回执唯一指向本笔）")
    pl.add_argument("--barcode", required=True)
    pl.add_argument("--reader", required=True)
    pl.add_argument("--op", default=None)

    # 异地柜台
    pd = sub.add_parser("desk", help="异地/所属馆柜台（独立 WAL）")
    pd.add_argument("--desk", required=True, help="授权经办方 id（DESK 角色）")
    pd.add_argument("--branch", required=True, help="物理分馆号")
    pd.add_argument("--offline", action="store_true", help="离线开凭条，先存本地 outbox")
    dsub = pd.add_subparsers(dest="desk_cmd", required=True)
    doff = dsub.add_parser("offsite", help="异地还书开归还凭条")
    doff.add_argument("--barcode", required=True)
    doff.add_argument("--loan", required=True, help="扫到的借出回执 loan_id")
    doff.add_argument("--home", required=True, help="书的所属馆")
    doff.add_argument("--reader", default=None)
    doff.add_argument("--receipt", default=None)
    dnor = dsub.add_parser("normal", help="所属馆扫实物普通归还")
    dnor.add_argument("--barcode", required=True)
    dnor.add_argument("--loan", required=True)
    dnor.add_argument("--reader", default=None)
    dnor.add_argument("--receipt", default=None)
    dsub.add_parser("resend", help="重送本地 outbox 全部未传凭据")
    dsub.add_parser("pending", help="列出尚未成功上报的凭据号")

    # 班车
    ps = sub.add_parser("shuttle", help="馆际班车（独立 WAL）")
    ps.add_argument("--id", required=True, help="授权班车 id（SHUTTLE 角色）")
    ps.add_argument("--offline", action="store_true")
    ssub = ps.add_subparsers(dest="shuttle_cmd", required=True)
    pp = ssub.add_parser("pickup", help="从柜台接书出接运凭据")
    pp.add_argument("--barcode", required=True)
    pp.add_argument("--loan", required=True)
    pp.add_argument("--return", dest="return_id", required=True,
                    help="柜台归还凭条号（同一次返库锚点）")
    pp.add_argument("--prev", required=True, help="上一环（柜台归还）凭据号")
    pp.add_argument("--home", required=True)
    pp.add_argument("--reader", default=None)
    pp.add_argument("--receipt", default=None)
    ssub.add_parser("resend")
    ssub.add_parser("pending")

    # 所属馆
    ph = sub.add_parser("home", help="所属馆收书（独立 WAL）")
    ph.add_argument("--actor", required=True, help="授权经办方 id（HOME 角色）")
    ph.add_argument("--branch", required=True, help="物理所属馆号")
    ph.add_argument("--offline", action="store_true")
    hsub = ph.add_subparsers(dest="home_cmd", required=True)
    hr = hsub.add_parser("receive", help="从班车验收收书出收书凭据")
    hr.add_argument("--barcode", required=True)
    hr.add_argument("--loan", required=True)
    hr.add_argument("--return", dest="return_id", required=True)
    hr.add_argument("--prev", required=True, help="上一环（班车接运）凭据号")
    hr.add_argument("--reader", default=None)
    hr.add_argument("--receipt", default=None)
    hsub.add_parser("resend")
    hsub.add_parser("pending")

    # 查询
    sub.add_parser("board", help="打印返库跟踪看板与借阅台账")
    pst = sub.add_parser("state", help="查询单册实物环节/已确认/暂缺")
    pst.add_argument("--barcode", required=True)
    pt = sub.add_parser("trip", help="查询一次返库的凭据链与状态")
    pt.add_argument("--return-id", required=True)
    sub.add_parser("audit", help="统计中心各类报告处理结论")
    return p


def _center(root: str, echo: bool = False) -> tuple[DurableLog, ReturnCenter]:
    wal = DurableLog(CENTER_NODE, root)
    return wal, ReturnCenter(wal, echo=echo)


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    wal: DurableLog | None = None
    try:
        if args.cmd in ("actor", "book", "loan", "board", "state", "trip", "audit"):
            wal, center = _center(args.root)
            if args.cmd == "actor":
                out = center.register_actor(args.id, args.role, op_id=args.op)
                print(json.dumps(out, ensure_ascii=False, indent=2))
            elif args.cmd == "book":
                if args.book_cmd == "add":
                    info = center.register_book(args.barcode, args.home,
                                                recalled=args.recalled, op_id=args.op)
                    print(json.dumps(info.to_dict(), ensure_ascii=False, indent=2))
                elif args.book_cmd == "recall":
                    print(json.dumps(center.mark_recall(args.barcode),
                                     ensure_ascii=False, indent=2))
                else:
                    print(json.dumps(center.lift_recall(args.barcode),
                                     ensure_ascii=False, indent=2))
            elif args.cmd == "loan":
                print(json.dumps(center.issue_loan(args.barcode, args.reader,
                                                    op_id=args.op),
                                 ensure_ascii=False, indent=2))
            elif args.cmd == "board":
                print(center.board_text())
            elif args.cmd == "state":
                print(json.dumps(center.book_state(args.barcode),
                                 ensure_ascii=False, indent=2))
            elif args.cmd == "trip":
                print(json.dumps(center.trip_view(args.return_id),
                                 ensure_ascii=False, indent=2))
            else:
                print(json.dumps(center.outbox_audit(),
                                 ensure_ascii=False, indent=2))
            wal.close()
            return 0

        # 经办方命令：打开各自独立 WAL（绝不碰别人的目录）
        _cwal, center = _center(args.root)
        if args.cmd == "desk":
            awal = DurableLog(f"DESK-{args.desk}", args.root)
            actor = BranchCounter(awal, args.desk, center, branch_id=args.branch,
                                  online=not args.offline, echo=False)
            if args.desk_cmd == "offsite":
                out = actor.accept_offsite_return(
                    args.barcode, args.loan, args.home, reader_id=args.reader,
                    receipt_id=args.receipt)
            elif args.desk_cmd == "normal":
                out = actor.accept_normal_return(
                    args.barcode, args.loan, reader_id=args.reader,
                    receipt_id=args.receipt)
            elif args.desk_cmd == "resend":
                out = actor.resend_pending()
            else:
                out = {"pending": actor.pending_receipts()}
            print(json.dumps(out, ensure_ascii=False, indent=2))
            awal.close()
        elif args.cmd == "shuttle":
            swal = DurableLog(f"SHUTTLE-{args.id}", args.root)
            actor = Shuttle(swal, args.id, center, online=not args.offline, echo=False)
            if args.shuttle_cmd == "pickup":
                out = actor.pickup(args.barcode, args.loan, args.return_id,
                                   args.prev, args.home, reader_id=args.reader,
                                   receipt_id=args.receipt)
            elif args.shuttle_cmd == "resend":
                out = actor.resend_pending()
            else:
                out = {"pending": actor.pending_receipts()}
            print(json.dumps(out, ensure_ascii=False, indent=2))
            swal.close()
        else:  # home
            hwal = DurableLog(f"HOME-{args.actor}", args.root)
            actor = HomeBranch(hwal, args.actor, center, branch_id=args.branch,
                               online=not args.offline, echo=False)
            if args.home_cmd == "receive":
                out = actor.receive_from_shuttle(
                    args.barcode, args.loan, args.return_id, args.prev,
                    reader_id=args.reader, receipt_id=args.receipt)
            elif args.home_cmd == "resend":
                out = actor.resend_pending()
            else:
                out = {"pending": actor.pending_receipts()}
            print(json.dumps(out, ensure_ascii=False, indent=2))
            hwal.close()
        _cwal.close()
        return 0
    except CenterRejected as exc:
        print(json.dumps(exc.answer, ensure_ascii=False, indent=2), file=sys.stderr)
        print(f"[中心拒收] {exc}", file=sys.stderr)
        return 2
    except RepatError as exc:
        print(f"[拒绝] {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2
    except (OSError, json.JSONDecodeError) as exc:
        print(f"[IO/JSON 错误] {exc}", file=sys.stderr)
        return 3


if __name__ == "__main__":
    sys.exit(main())
