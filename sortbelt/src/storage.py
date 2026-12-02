"""持久化层：每个节点拥有各自目录下的追加式 WAL（逻辑磁盘）。

两个端点 / 转辙口 / 主台各自持有独立目录，任何代码路径都只打开
*本节点* 的目录，因此两个端点不共享存储；节点崩溃重启后靠重放 WAL
恢复内存状态（write-ahead logging）。
"""
from __future__ import annotations

import json
import os
import threading
from typing import Any, Iterator, Optional


class InvariantViolation(RuntimeError):
    """业务不变量被破坏（例如一个袋被提交了第二个有效分拣结果）。"""


class DurableLog:
    def __init__(self, node_id: str, root: str):
        self.node_id = node_id
        self.dir = os.path.join(root, node_id)
        os.makedirs(self.dir, exist_ok=True)
        self.path = os.path.join(self.dir, "wal.jsonl")
        self._lock = threading.Lock()
        # 逻辑磁盘：真实系统这里是 fsync，本模拟用 append + flush 表示落盘
        self._file = open(self.path, "a", encoding="utf-8", buffering=1)

    def append(self, event: dict[str, Any]) -> dict[str, Any]:
        """先写日志再改内存（WAL 语义）。返回带序号的事件。"""
        with self._lock:
            seq = sum(1 for _ in open(self.path, encoding="utf-8"))
            record = {"seq": seq, **event}
            self._file.write(json.dumps(record, ensure_ascii=False) + "\n")
            self._file.flush()
            os.fsync(self._file.fileno())
        return record

    def replay(self) -> Iterator[dict[str, Any]]:
        if not os.path.exists(self.path):
            return
        with open(self.path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line:
                    yield json.loads(line)

    def exists(self, predicate) -> bool:
        return any(predicate(e) for e in self.replay())

    def find(self, predicate) -> Optional[dict[str, Any]]:
        for e in self.replay():
            if predicate(e):
                return e
        return None

    def count(self, predicate) -> int:
        return sum(1 for e in self.replay() if predicate(e))

    def close(self) -> None:
        self._file.close()

    def line_count(self) -> int:
        return sum(1 for _ in open(self.path, encoding="utf-8"))
