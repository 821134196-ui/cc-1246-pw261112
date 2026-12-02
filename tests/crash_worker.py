"""崩溃注入工作进程：由 test_recovery.py 以 SIGKILL 场景驱动。

用法：python -I crash_worker.py <table_dir> <gc_mode> <phase> <crash_point>
phase:
  seed               建表写 30 行并 flush（干净基线）
  crash_flush        再写 30 行，flush 时在指定点崩溃
  crash_gc           删到只剩 10 行并 flush，然后 compact 时崩溃
  write_unflushed    写 10 行不 flush（保留 WAL）后正常退出
  add_batch:<k>      追加 10 行并 flush
"""

import os
import signal
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from colengine import ColumnEngine, set_crash_hook
from util import CITIES, SCHEMA, TAGS


def die():
    # 模拟断电：立即 SIGKILL，不给任何 finally/缓冲执行机会。
    os.kill(os.getpid(), signal.SIGKILL)
    os._exit(1)  # 兜底，理论上不可达


def row(pk: int) -> dict:
    return {
        "pk": pk,
        "city": CITIES[pk % len(CITIES)],
        "tag": TAGS[pk % len(TAGS)],
        "score": pk * 10,
    }


def main() -> int:
    table_dir, gc_mode, phase, crash_point = sys.argv[1:5]
    if crash_point == "-":
        crash_point = None
    if crash_point:
        set_crash_hook(crash_point, die)
    exists = os.path.exists(os.path.join(table_dir, "manifest.json"))
    if exists:
        eng = ColumnEngine(table_dir, gc_mode=gc_mode)
    else:
        eng = ColumnEngine(table_dir, SCHEMA, gc_mode=gc_mode)

    if phase == "seed":
        for pk in range(30):
            eng.put(row(pk))
        eng.flush()
        eng.close()
        return 0

    if phase == "crash_flush":
        for pk in range(30, 60):
            eng.put(row(pk))
        eng.flush()  # 崩溃点在内部
        eng.close()
        return 0

    if phase == "crash_gc":
        # 只留前 4 行，确保杭州/成都与 tag-4..9 成为真正的死值，
        # GC 不会被「无垃圾」短路跳过，崩溃钩子才会触发。
        for pk in range(4, 30):
            eng.delete(pk)
        eng.flush()
        eng.compact()  # 崩溃点在内部
        eng.close()
        return 0

    if phase == "write_unflushed":
        for pk in range(60, 70):
            eng.put(row(pk))
        eng.close()  # 不 flush，WAL 保留
        return 0

    if phase.startswith("add_batch:"):
        k = int(phase.split(":", 1)[1])
        base = 1000 + k * 10
        for pk in range(base, base + 10):
            eng.put(row(pk))
        eng.flush()
        eng.close()
        return 0

    print(f"未知 phase: {phase}", file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main())
