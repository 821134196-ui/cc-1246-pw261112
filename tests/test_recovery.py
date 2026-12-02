"""崩溃恢复测试：在各个注入点用 SIGKILL 真实杀死进程，再重开校验。

每个崩溃场景分两个进程：
  1. crash_worker（子进程）：挂好钩子，跑到注入点即被 SIGKILL；
  2. 主进程：重新打开表，校验数据一致、无孤儿文件、旧编号未被曲解。

钩子点：
  flush_before_manifest   行组文件已写、清单未提交
  flush_manifest_rename   新清单临时文件已 fsync、尚未 rename
  gc_after_new_dict       新字典已写、清单未切换
  gc_rewrite_before_manifest  重写页已写、清单未切换
  gc_manifest_rename      GC 清单 rename 前
  gc_after_rg_delete      旧行组已删、旧字典可能还在
  gc_after_dict_delete    旧字典已删
"""

import os
import shutil
import signal
import subprocess
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from util import CITIES, SCHEMA, TAGS, expected_rows, fresh_tmp, make_engine, seed

WORKER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "crash_worker.py")


def run_worker(table_dir: str, mode: str, phase: str, crash_point: str | None):
    env = dict(os.environ)
    env["PYTHONPATH"] = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    python = sys.executable or shutil.which("python3")
    cmd = [
        python,
        "-I",
        WORKER,
        table_dir,
        mode,
        phase,
        crash_point or "-",
    ]
    return subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=60)


class TestCrashRecovery(unittest.TestCase):
    def setUp(self):
        self.tmp = fresh_tmp()
        self.table = os.path.join(self.tmp, "table")

    def assert_no_orphans(self, eng):
        # 字典目录里每个文件都必须被清单的某世代版本引用。
        declared = set()
        for g in eng.manifest["gens"]:
            declared.update(g["versions"])
        ddict = os.path.join(eng.table_dir, "dict")
        on_disk = {f"dict/{n}" for n in os.listdir(ddict)}
        self.assertEqual(on_disk, declared)
        # 行组目录与清单一致。
        live = {rg["dir"] for rg in eng.manifest["row_groups"]}
        on_rg = {
            f"rg/{n}"
            for n in os.listdir(os.path.join(eng.table_dir, "rg"))
        }
        self.assertEqual(on_rg, live)
        # 无临时残留。
        for root, _d, names in os.walk(eng.table_dir):
            for n in names:
                self.assertFalse(
                    n.endswith(".tmp") or n.endswith(".compact"),
                    f"残留临时文件 {n}",
                )

    def test_clean_baseline(self):
        r = run_worker(self.table, "retain", "seed", None)
        self.assertEqual(r.returncode, 0, r.stderr)
        eng = make_engine(self.tmp, "retain")
        rows = {x["pk"]: x for x in eng.scan()}
        self.assertEqual(len(rows), 30)
        self.assert_no_orphans(eng)
        eng.close()

    def test_flush_crash_before_manifest(self):
        r = run_worker(self.table, "retain", "seed", None)
        self.assertEqual(r.returncode, 0, r.stderr)
        r = run_worker(self.table, "retain", "crash_flush", "flush_before_manifest")
        self.assertEqual(r.returncode, -signal.SIGKILL)
        # 重开：未提交行组被当孤儿清掉，WAL 重放恢复内存表。
        eng = make_engine(self.tmp, "retain")
        self.assert_no_orphans(eng)
        rows = {x["pk"]: x for x in eng.scan()}
        # seed 的 0..29 在行组里，崩溃批次 30..59 由 WAL 重放回内存表。
        self.assertEqual(set(rows), set(range(60)))
        self.assertEqual(rows[7], expected_rows(30)[7])
        # 再 flush 一次，数据应完整落盘，WAL 被裁。
        eng.flush()
        eng.close()
        eng2 = make_engine(self.tmp, "retain")
        rows2 = {x["pk"]: x for x in eng2.scan()}
        self.assertEqual(len(rows2), 60)
        self.assertEqual(os.path.getsize(os.path.join(self.table, "wal.log")), 0)
        eng2.close()

    def test_flush_crash_at_rename(self):
        r = run_worker(self.table, "retain", "seed", None)
        self.assertEqual(r.returncode, 0, r.stderr)
        r = run_worker(self.table, "retain", "crash_flush", "flush_manifest_rename")
        self.assertEqual(r.returncode, -signal.SIGKILL)
        eng = make_engine(self.tmp, "retain")
        self.assert_no_orphans(eng)
        self.assertEqual(len(list(eng.scan())), 60)
        eng.close()

    def test_gc_retain_crash_at_new_dict(self):
        # 先有一份已提交数据，再在 GC 写新字典后、切清单前崩溃。
        r = run_worker(self.table, "retain", "seed", None)
        self.assertEqual(r.returncode, 0, r.stderr)
        r = run_worker(self.table, "retain", "crash_gc", "gc_after_new_dict")
        self.assertEqual(r.returncode, -signal.SIGKILL)
        eng = make_engine(self.tmp, "retain")
        self.assert_no_orphans(eng)  # 新字典是孤儿，应被清掉
        # 旧世代完好，扫描结果正确。
        self.assertEqual(eng.manifest["current_gen"], 1)
        rows = {x["pk"]: x for x in eng.scan()}
        self.assertEqual(set(rows), set(range(4)))
        eng.close()

    def test_gc_retain_crash_at_manifest_rename(self):
        r = run_worker(self.table, "retain", "seed", None)
        self.assertEqual(r.returncode, 0, r.stderr)
        r = run_worker(self.table, "retain", "crash_gc", "gc_manifest_rename")
        self.assertEqual(r.returncode, -signal.SIGKILL)
        eng = make_engine(self.tmp, "retain")
        self.assert_no_orphans(eng)
        self.assertEqual(len(list(eng.scan())), 4)
        eng.close()

    def test_gc_rewrite_crash_before_manifest(self):
        r = run_worker(self.table, "rewrite", "seed", None)
        self.assertEqual(r.returncode, 0, r.stderr)
        r = run_worker(
            self.table, "rewrite", "crash_gc", "gc_rewrite_before_manifest"
        )
        self.assertEqual(r.returncode, -signal.SIGKILL)
        eng = make_engine(self.tmp, "rewrite")
        self.assert_no_orphans(eng)
        # 重写未提交：旧页全部还在，数据不丢。
        rows = {x["pk"]: x for x in eng.scan()}
        self.assertEqual(set(rows), set(range(4)))
        # 恢复后再做一次正式 GC 应成功且数据仍正确。
        eng.compact()
        rows2 = {x["pk"]: x for x in eng.scan()}
        self.assertEqual(set(rows2), set(range(4)))
        eng.close()

    def test_gc_rewrite_crash_after_rg_delete(self):
        r = run_worker(self.table, "rewrite", "seed", None)
        self.assertEqual(r.returncode, 0, r.stderr)
        r = run_worker(self.table, "rewrite", "crash_gc", "gc_after_rg_delete")
        # 清单已切到新行组、旧行组已删；崩溃在字典删除前后都可能。
        self.assertIn(r.returncode, (-signal.SIGKILL, 0))
        eng = make_engine(self.tmp, "rewrite")
        self.assert_no_orphans(eng)
        rows = {x["pk"]: x for x in eng.scan()}
        self.assertEqual(set(rows), set(range(4)))
        eng.close()

    def test_gc_rewrite_crash_after_dict_delete(self):
        r = run_worker(self.table, "rewrite", "seed", None)
        self.assertEqual(r.returncode, 0, r.stderr)
        r = run_worker(self.table, "rewrite", "crash_gc", "gc_after_dict_delete")
        self.assertIn(r.returncode, (-signal.SIGKILL, 0))
        eng = make_engine(self.tmp, "rewrite")
        self.assert_no_orphans(eng)
        self.assertEqual(len(list(eng.scan())), 4)
        eng.close()

    def test_wal_torn_frame(self):
        """模拟 WAL 最后一帧撕裂：恢复时只承认完整前缀。"""
        r = run_worker(self.table, "retain", "seed", None)
        self.assertEqual(r.returncode, 0, r.stderr)
        # 再写一批但不 flush，然后手动截断 WAL 尾部 7 个字节。
        r = run_worker(self.table, "retain", "write_unflushed", None)
        self.assertEqual(r.returncode, 0, r.stderr)
        wal = os.path.join(self.table, "wal.log")
        size = os.path.getsize(wal)
        with open(wal, "r+b") as f:
            f.truncate(size - 7)
        eng = make_engine(self.tmp, "retain")
        # 撕裂帧被忽略，已提交的 30 行仍在；未 flush 批次的完整前缀也保留。
        self.assertGreaterEqual(len(list(eng.scan())), 30)
        eng.close()

    def test_repeated_restarts(self):
        """多次重启累积写入，每次重开数据单调并集增长。"""
        r = run_worker(self.table, "retain", "seed", None)
        self.assertEqual(r.returncode, 0, r.stderr)
        total = set(range(30))
        for k in range(4):
            r = run_worker(self.table, "retain", f"add_batch:{k}", None)
            self.assertEqual(r.returncode, 0, r.stderr)
            eng = make_engine(self.tmp, "retain")
            pks = {x["pk"] for x in eng.scan()}
            total |= set(range(1000 + k * 10, 1000 + k * 10 + 10))
            self.assertEqual(pks, total)
            # 旧编号安全：每个行组绑定的字典文件都存在且可解码。
            for rg in eng.manifest["row_groups"]:
                self.assertTrue(
                    os.path.exists(os.path.join(eng.table_dir, rg["dict_file"]))
                )
            eng.close()

    def test_old_id_not_reinterpreted_across_restart(self):
        """跨重启的硬约束：旧行组的编号只能由它绑定的旧字典解释。

        构造同一数字 id 在不同世代对应不同字符串，重启后逐字节校验
        每个行组用自己的 dict_file 解码，绝不落到 current_gen。
        """
        from colengine.dictmgr import DictionaryGen
        from colengine.rowgroup import read_column

        eng = make_engine(self.tmp, "retain")
        eng.put({"pk": 1, "city": "alpha", "tag": "tag-0", "score": 1})
        eng.put({"pk": 2, "city": "bravo", "tag": "tag-1", "score": 2})
        eng.flush()
        old_rg = dict(eng.manifest["row_groups"][0])
        eng.delete(1)
        eng.delete(2)
        eng.flush()
        eng.compact()  # 新世代重新编号
        eng.put({"pk": 3, "city": "charlie", "tag": "tag-2", "score": 3})
        eng.flush()
        eng.close()

        # 重启：磁盘上的世代/快照关系必须原样恢复。
        eng2 = make_engine(self.tmp, "retain")
        rg = next(r for r in eng2.manifest["row_groups"] if r["rg_id"] == old_rg["rg_id"])
        self.assertEqual(rg["dict_file"], old_rg["dict_file"])
        old_g = DictionaryGen.load(
            rg["gen_id"], os.path.join(eng2.table_dir, rg["dict_file"]), eng2.stats
        )
        raw = read_column(
            os.path.join(eng2.table_dir, rg["dir"], "col_city.bin"),
            "str",
            eng2.stats,
        )
        self.assertEqual([old_g.get(i) for i in raw], ["alpha", "bravo"])
        # 当前世代即便含相同数字 id，含义也不同。
        cur = eng2.gens[eng2.manifest["current_gen"]]
        for i in raw:
            if i < cur.size():
                self.assertNotEqual(cur.get(i), "alpha")
        # 引擎自身结果正确，且无跨世代串味。
        rows = {x["pk"]: x for x in eng2.scan()}
        self.assertEqual(rows[3]["city"], "charlie")
        eng2.close()

    def test_group_commit_recovery(self):
        """wal_sync=False（group commit）下崩溃，重开后数据不串、不撕裂。"""
        from colengine import ColumnEngine

        # 直接在本进程用 group commit 建表写数据，手动制造一次非干净关闭。
        eng = ColumnEngine(self.table, SCHEMA, gc_mode="retain", wal_sync=False)
        for pk in range(40):
            eng.put(
                {
                    "pk": pk,
                    "city": CITIES[pk % len(CITIES)],
                    "tag": TAGS[pk % len(TAGS)],
                    "score": pk,
                }
            )
        eng.flush()  # 检查点边界统一 sync，已落盘
        for pk in range(40, 50):
            eng.put(
                {
                    "pk": pk,
                    "city": CITIES[pk % len(CITIES)],
                    "tag": TAGS[pk % len(TAGS)],
                    "score": pk,
                }
            )
        # 不 flush、不 close：模拟 group commit 缓冲帧可能未落盘的崩溃。
        del eng
        eng2 = ColumnEngine(self.table, SCHEMA, gc_mode="retain", wal_sync=False)
        rows = {x["pk"]: x for x in eng2.scan()}
        # 已提交的 40 行必然在；缓冲的 10 行要么完整恢复要么整体缺失，绝不半行。
        for pk in range(40):
            self.assertIn(pk, rows)
            self.assertEqual(rows[pk]["city"], CITIES[pk % len(CITIES)])
        for pk in range(40, 50):
            if pk in rows:
                self.assertEqual(rows[pk]["city"], CITIES[pk % len(CITIES)])
        eng2.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
