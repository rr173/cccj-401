#!/usr/bin/env python3
"""到馆召回服务的本地命令行入口（可直接调用，无需起服务）。

所有子命令都在同一个 WAL 目录 ``<root>/RECALL/wal.jsonl`` 上事件溯源：
每次调用都是一个新进程，重放 WAL 恢复全部登记/核查/召回/借还状态后执行
一条命令并追加事件，因此可以在 shell / 脚本 / 其它程序中本地调用。

示例（在 src 目录下）::

    python3 -I recall_cli.py board --root ../data_recall_cli
    python3 -I recall_cli.py manifest add --id M-1 \\
        --deliver A:BA,BB,BC --deliver B:BD --root ../data_recall_cli
    python3 -I recall_cli.py open --reg R-1 --branch A \\
        --bag M-1:BA:4 --bag M-1:BB:3 --bag M-1:BC:3 \\
        --barcodes b01,b02,b03,b04,b05,b06,b07,b08,b09,b10 \\
        --root ../data_recall_cli
    python3 -I recall_cli.py recall --manifest M-1 --bag BB --reason 批次召回
    python3 -I recall_cli.py verify --reg R-1 --id V-1 --bag M-1:BA \\
        --group b01,b02,b03,b04 --count 4
    python3 -I recall_cli.py loan --barcode b05 --reader R1002
    python3 -I recall_cli.py return --barcode b05
    python3 -I recall_cli.py board
    python3 -I recall_cli.py audit

清单也可以用 ``manifest add --json manifest.json`` 导入：JSON 支持
``loading.SealManifest.to_dict()`` 的形状（含 ``stops_detail``），或
``{"manifest_id": ..., "deliveries": [{"branch": "A", "bags": [...]}]}``。
"""
from __future__ import annotations

import argparse
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from recall import (  # noqa: E402
    RecallDesk, RecallError, audit_wal, load_manifest_json,
)
from storage import DurableLog  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
PROJECT = os.path.dirname(HERE)
DEFAULT_ROOT = os.path.join(PROJECT, "data_recall")
NODE = "RECALL"


def _split_csv(text: str) -> list[str]:
    return [x.strip() for x in text.split(",") if x.strip()]


def _parse_deliver(spec: str) -> tuple[str, list[str]]:
    """``A:BA,BB,BC`` -> ``("A", ["BA", "BB", "BC"])``。"""
    if ":" not in spec:
        raise argparse.ArgumentTypeError(
            f"--deliver 格式应为 分馆:袋1,袋2，得到 {spec!r}")
    branch, bags = spec.split(":", 1)
    branch = branch.strip()
    bag_list = [b.strip() for b in bags.split(",") if b.strip()]
    if not branch or not bag_list:
        raise argparse.ArgumentTypeError(f"--deliver {spec!r} 分馆或袋为空")
    return branch, bag_list


def _parse_bag_count(spec: str) -> tuple[str, str, int]:
    """``M1:BA:4`` -> ``(manifest_id, bag_id, count)``。"""
    parts = spec.split(":")
    if len(parts) != 3 or not parts[0] or not parts[1]:
        raise argparse.ArgumentTypeError(
            f"--bag 格式应为 清单号:袋号:册数，得到 {spec!r}")
    try:
        count = int(parts[2])
    except ValueError:
        raise argparse.ArgumentTypeError(f"册数必须是整数：{parts[2]!r}")
    if count <= 0:
        raise argparse.ArgumentTypeError(f"每袋册数必须为正整数：{count}")
    return parts[0], parts[1], count


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="recall_cli.py",
        description="到馆召回服务本地命令行（开袋登记/核查/召回/借还/看板/审计）")
    p.add_argument("--root", default=DEFAULT_ROOT,
                  help=f"WAL 根目录（默认 {DEFAULT_ROOT}，其下 {NODE}/wal.jsonl）")
    sub = p.add_subparsers(dest="cmd", required=True)

    pm = sub.add_parser("manifest", help="导入封车清单")
    msub = pm.add_subparsers(dest="manifest_cmd", required=True)
    pa = msub.add_parser("add", help="登记一份封车清单")
    pa.add_argument("--id", default=None, help="封车清单号（用 --json 时可省略，取 JSON 内 id）")
    pa.add_argument("--truck", default=None, help="车号（可选）")
    pa.add_argument("--deliver", action="append", default=[], type=_parse_deliver,
                     help="重复给出：分馆:袋1,袋2")
    pa.add_argument("--json", dest="json_path", default=None,
                    help="从清单 JSON 文件导入（SealManifest 字典或 deliveries 形状）")
    pa.add_argument("--op", default=None)

    po = sub.add_parser("open", help="开袋登记")
    po.add_argument("--reg", required=True, help="登记编号（同一次登记的标识）")
    po.add_argument("--branch", required=True, help="收货馆")
    po.add_argument("--bag", action="append", required=True, type=_parse_bag_count,
                    help="运输袋，格式 清单号:袋号:册数，按袋重复且与册数对齐")
    po.add_argument("--barcodes", required=True, type=_split_csv,
                    help="本批条码，逗号分隔（总数须等于各袋册数之和，≤16）")
    po.add_argument("--op", default=None)

    pv = sub.add_parser("verify", help="补交核查记录")
    pv.add_argument("--reg", required=True)
    pv.add_argument("--id", required=True, help="核查记录号")
    pv.add_argument("--bag", required=True, type=lambda s: tuple(s.split(":", 1)),
                    help="指定袋，格式 清单号:袋号")
    pv.add_argument("--group", required=True, type=_split_csv, help="指定条码组")
    pv.add_argument("--count", required=True, type=int, help="组中来自该袋的册数")
    pv.add_argument("--op", default=None)

    pr = sub.add_parser("recall", help="对清单中的某一袋签发召回")
    pr.add_argument("--manifest", required=True)
    pr.add_argument("--bag", required=True)
    pr.add_argument("--reason", default="")
    pr.add_argument("--op", default=None)

    pl = sub.add_parser("loan", help="按条码借出给读者")
    pl.add_argument("--barcode", required=True)
    pl.add_argument("--reader", required=True, help="读者编号")
    pl.add_argument("--op", default=None)

    pret = sub.add_parser("return", help="按条码归还")
    pret.add_argument("--barcode", required=True)
    pret.add_argument("--op", default=None)

    sub.add_parser("board", help="打印召回清单与扣留/待联系看板")
    sub.add_parser("audit", help="重放 WAL，核对全部借出决策的处理顺序一致性")

    ps = sub.add_parser("status", help="查询单册管控状态")
    ps.add_argument("--barcode", required=True)
    return p


def _desk(root: str) -> tuple[DurableLog, RecallDesk]:
    wal = DurableLog(NODE, root)
    # CLI 每个子命令自己打印 JSON/看板；关掉服务台逐行 echo，保证输出可被脚本解析。
    return wal, RecallDesk(wal, echo=False)


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        wal, desk = _desk(args.root)
        if args.cmd == "manifest":
            if args.manifest_cmd == "add":
                if args.json_path:
                    data = load_manifest_json(args.json_path)
                    info = desk.register_manifest(
                        data["manifest_id"],
                        [(d["branch"], list(d["bags"]))
                         for d in data["deliveries"]],
                        op_id=args.op, truck_id=data.get("truck_id"),
                        source=data.get("source", "manual"))
                else:
                    if not args.deliver:
                        raise RecallError(
                            "manifest add 需要 --deliver 或 --json 之一")
                    if not args.id:
                        raise RecallError("manifest add 非 JSON 导入时必须提供 --id")
                    info = desk.register_manifest(
                        args.id, args.deliver, op_id=args.op,
                        truck_id=args.truck)
                print(json.dumps(info.to_dict(), ensure_ascii=False, indent=2))
        elif args.cmd == "open":
            bags = [(m, b) for (m, b, _c) in args.bag]
            counts = [c for (_m, _b, c) in args.bag]
            reg = desk.open_registration(
                args.reg, args.branch, bags, counts, args.barcodes,
                op_id=args.op)
            print(json.dumps({"reg_id": reg.reg_id, "branch": reg.branch,
                              "barcodes": reg.barcodes,
                              "bags": [r.to_dict() for r in reg.refs],
                              "counts": reg.counts}, ensure_ascii=False, indent=2))
        elif args.cmd == "verify":
            m, b = args.bag
            v, changes = desk.add_verification(
                args.id, args.reg, (m, b), args.group, args.count, op_id=args.op)
            print(json.dumps({"record_id": v.record_id, "accepted": True,
                              "changes": changes}, ensure_ascii=False, indent=2))
        elif args.cmd == "recall":
            r = desk.recall_bag(args.manifest, args.bag, args.reason,
                                op_id=args.op)
            print(json.dumps({"recall": r.ref.to_dict(), "reason": r.reason,
                              "seq": r.seq}, ensure_ascii=False, indent=2))
            print(desk.recall_list_text(desk.recall_view(args.manifest, args.bag)))
        elif args.cmd == "loan":
            receipt = desk.loan_book(args.barcode, args.reader, op_id=args.op)
            print(json.dumps(receipt, ensure_ascii=False, indent=2))
        elif args.cmd == "return":
            receipt = desk.return_book(args.barcode, op_id=args.op)
            print(json.dumps(receipt, ensure_ascii=False, indent=2))
        elif args.cmd == "board":
            print(desk.board_text())
        elif args.cmd == "audit":
            report = audit_wal(wal)
            print(json.dumps({"ok": report["ok"], "errors": report["errors"],
                              "n_checks": len(report["checks"]),
                              "open_loans_final": report["open_loans_final"]},
                             ensure_ascii=False, indent=2))
            if not report["ok"]:
                return 1
        elif args.cmd == "status":
            st = desk.control_state(args.barcode)
            st["controlling"] = [
                r.to_dict() if hasattr(r, "to_dict") else r
                for r in st.get("controlling", [])]
            print(json.dumps(st, ensure_ascii=False, indent=2))
        wal.close()
        return 0
    except RecallError as exc:
        print(f"[拒绝] {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2
    except (OSError, json.JSONDecodeError) as exc:
        print(f"[IO/JSON 错误] {exc}", file=sys.stderr)
        return 3


if __name__ == "__main__":
    sys.exit(main())
