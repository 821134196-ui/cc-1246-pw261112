"""功能与不变量测试：更新、点查、跨多行组扫描、世代切换、旧编号安全。"""

import os
import sys
import threading
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from colengine import ColumnEngine, EngineError
from colengine.dictmgr import DictionaryGen

from util import CITIES, SCHEMA, TAGS, assert_snapshot_equal, expected_rows, fresh_tmp, make_engine, seed


class TestBasics(unittest.TestCase):
    def test_put_flush_scan_get(self):
        eng = make_engine(fresh_tmp())
        seed(eng, 50)
        # flush 前：内存表扫描
        assert_snapshot_equal(self, eng, expected_rows(50))
        eng.flush()
        # flush 后：行组扫描
        assert_snapshot_equal(self, eng, expected_rows(50))
        for i in range(50):
            self.assertEqual(eng.get(i), expected_rows(50)[i])
        self.assertIsNone(eng.get(999))
        eng.close()

    def test_multi_rowgroup_scan(self):
        eng = make_engine(fresh_tmp())
        total = {}
        for batch in range(5):
            seed(eng, 20, start=batch * 20)
            eng.flush()
            total.update(expected_rows(20, start=batch * 20))
        self.assertEqual(len(eng.row_groups()), 5)
        assert_snapshot_equal(self, eng, total)
        eng.close()

    def test_update_and_delete(self):
        eng = make_engine(fresh_tmp())
        seed(eng, 30)
        eng.flush()
        eng.update(10, {"city": "新城市", "score": 777})
        eng.delete(11)
        # 改动还在内存表时
        self.assertEqual(eng.get(10)["city"], "新城市")
        self.assertEqual(eng.get(10)["score"], 777)
        self.assertIsNone(eng.get(11))
        eng.flush()
        # 落盘后
        self.assertEqual(eng.get(10)["city"], "新城市")
        self.assertIsNone(eng.get(11))
        rows = {r["pk"]: r for r in eng.scan()}
        self.assertEqual(len(rows), 29)
        self.assertNotIn(11, rows)
        with self.assertRaises(EngineError):
            eng.update(999, {"city": "x"})
        eng.close()

    def test_upsert_replaces_row(self):
        eng = make_engine(fresh_tmp())
        seed(eng, 10)
        eng.flush()
        eng.put({"pk": 3, "city": "覆盖", "tag": "tag-0", "score": -1})
        eng.flush()
        rows = {r["pk"]: r for r in eng.scan()}
        self.assertEqual(rows[3]["city"], "覆盖")
        self.assertEqual(rows[3]["score"], -1)
        self.assertEqual(len(rows), 10)  # 主键不重复
        eng.close()

    def test_scan_predicate(self):
        eng = make_engine(fresh_tmp())
        seed(eng, 40)
        eng.flush()
        hit = list(eng.scan(lambda r: r["score"] >= 100))
        self.assertEqual({r["pk"] for r in hit}, {i for i in range(10, 40)})
        eng.close()


class TestDictionaryGenerations(unittest.TestCase):
    def test_gc_retain_keeps_old_pages(self):
        eng = make_engine(fresh_tmp(), "retain")
        seed(eng, 40)
        eng.flush()
        gens_before = eng.dict_generations()
        rgs_before = eng.row_groups()

        # 删掉大部分行，只留少量存活值，再 GC。
        for pk in range(4, 40):
            eng.delete(pk)
        eng.flush()
        result = eng.compact()
        self.assertEqual(result["mode"], "retain")
        self.assertGreater(result["new_gen"], result["old_gen"])

        # 旧行组、旧世代原封不动。
        self.assertEqual(
            [(r["rg_id"], r["gen_id"]) for r in eng.row_groups()],
            [(r["rg_id"], r["gen_id"]) for r in rgs_before],
        )
        old = {g["gen_id"]: g for g in gens_before}
        for g in eng.dict_generations():
            if g["gen_id"] in old:
                self.assertEqual(g["values"], old[g["gen_id"]]["values"])

        # 旧页扫描仍然正确（旧编号 + 旧字典）。
        rows = {r["pk"]: r for r in eng.scan()}
        self.assertEqual(set(rows), set(range(4)))
        for pk in range(4):
            self.assertEqual(rows[pk], expected_rows(40)[pk])
        eng.close()

    def test_gc_rewrite_renumbers_and_reclaims(self):
        eng = make_engine(fresh_tmp(), "rewrite")
        seed(eng, 40)
        eng.flush()
        for pk in range(4, 40):
            eng.delete(pk)
        eng.flush()
        before = eng.disk_usage()
        result = eng.compact()
        after = eng.disk_usage()

        self.assertEqual(result["mode"], "rewrite")
        self.assertGreater(result["rewritten_rows"], 0)
        # 只剩一个世代，且只含存活值。
        gens = eng.dict_generations()
        self.assertEqual(len(gens), 1)
        live_strings = set()
        for pk in range(4):
            row = expected_rows(40)[pk]
            live_strings.add(row["city"])
            live_strings.add(row["tag"])
        self.assertEqual(gens[0]["values"], len(live_strings) + 1)  # +哨兵
        self.assertLess(after["bytes"], before["bytes"])

        rows = {r["pk"]: r for r in eng.scan()}
        self.assertEqual(set(rows), set(range(4)))
        eng.close()

    def test_write_can_allocate_after_gc(self):
        """GC 后写入仍能给从未出现过的值申请新编号。"""
        for mode in ("retain", "rewrite"):
            with self.subTest(mode=mode):
                eng = make_engine(fresh_tmp(), mode)
                seed(eng, 20)
                eng.flush()
                for pk in range(2, 20):
                    eng.delete(pk)
                eng.flush()
                eng.compact()
                gid = eng.manifest["current_gen"]
                eng.put(
                    {"pk": 100, "city": "宇宙新区", "tag": "全新标签", "score": 1}
                )
                eng.flush()
                self.assertEqual(eng.get(100)["city"], "宇宙新区")
                self.assertEqual(eng.get(100)["tag"], "全新标签")
                # 新值确实进了当前世代。
                gen = eng.gens[gid]
                self.assertIn("宇宙新区", gen.value_to_id)
                eng.close()

    def test_rewrite_preserves_partial_update_across_gc(self):
        """rewrite 模式：未 flush 的部分列 UPDATE 在 GC 重写后不丢基值。"""
        path = os.path.join(fresh_tmp(), "table")
        eng = ColumnEngine(path, SCHEMA, gc_mode="rewrite")
        seed(eng, 30)
        eng.flush()
        # 制造垃圾值，确保 GC 真正工作。
        for pk in range(6, 30):
            eng.delete(pk)
        eng.flush()
        # 对存活行做部分列更新，但不 flush —— 内存里只有 {city}。
        eng.update(0, {"city": "改后城市"})
        eng.compact()  # 内部应先把部分 UPDATE 物化成完整行再重写
        eng.close()

        eng2 = ColumnEngine(path, SCHEMA, gc_mode="rewrite")
        row0 = eng2.get(0)
        self.assertIsNotNone(row0)
        self.assertEqual(row0["city"], "改后城市")      # 更新列生效
        self.assertEqual(row0["tag"], TAGS[0])           # 基值未丢
        self.assertEqual(row0["score"], 0)
        # 其余存活行完整。
        for pk in range(1, 6):
            self.assertEqual(eng2.get(pk), expected_rows(30)[pk])
        # 删除的行确实不在。
        for pk in range(6, 30):
            self.assertIsNone(eng2.get(pk))
        eng2.close()

    def test_tomb_files_match_manifest(self):
        """磁盘 tomb.bin 必须与清单里每个行组的 tombs 一致（防墓碑错位）。"""
        from colengine.rowgroup import read_tombs

        eng = make_engine(fresh_tmp(), "retain")
        seed(eng, 30)
        eng.flush()
        # 覆盖 + 删除混合，产生多个带墓碑的旧行组。
        eng.update(0, {"city": "覆盖城市"})
        eng.delete(5)
        eng.delete(6)
        eng.flush()
        eng.update(1, {"score": 1})
        eng.delete(7)
        eng.flush()
        for rg in eng.manifest["row_groups"]:
            on_disk = read_tombs(
                os.path.join(eng.table_dir, rg["dir"], "tomb.bin"), eng.stats
            )
            self.assertEqual(
                on_disk,
                set(rg.get("tombs", [])),
                f"行组 {rg['rg_id']} 的 tomb.bin 与清单不一致",
            )
            # 新行组自己绝不能带墓碑（新写入的行都是存活行）。
            if rg["rg_id"] == eng.manifest["next_rg_id"] - 1:
                self.assertEqual(rg.get("tombs", []), [])
        eng.close()

    def test_old_id_never_reinterpreted(self):
        """核心安全不变量：旧世代里的编号在新世代里绝不解释成别的字符串。

        构造两个世代，使同一个数字 id 在两个世代对应不同字符串；
        然后校验每个行组只能用它绑定的字典快照解码。
        """
        eng = make_engine(fresh_tmp(), "retain")
        # 世代 1：写入城市 A 系列，flush 后这些字符串占据小 id。
        eng.put({"pk": 1, "city": "alpha", "tag": "tag-0", "score": 1})
        eng.put({"pk": 2, "city": "bravo", "tag": "tag-1", "score": 2})
        eng.flush()
        rg1 = eng.row_groups()[0]
        g1_file = eng.manifest["row_groups"][0]["dict_file"]
        g1 = DictionaryGen.load(1, os.path.join(eng.table_dir, g1_file), eng.stats)
        alpha_id = g1.value_to_id["alpha"]

        # 删掉旧值并 GC：新世代重新编号，先放入不同的字符串。
        eng.delete(1)
        eng.delete(2)
        eng.flush()
        eng.compact()
        gid2 = eng.manifest["current_gen"]
        eng.put({"pk": 3, "city": "charlie", "tag": "tag-2", "score": 3})
        eng.flush()
        g2 = eng.gens[gid2]

        # 数字 id 相同但语义必须不同（或新世代根本没有该 id）。
        if alpha_id < g2.size():
            self.assertNotEqual(g2.get(alpha_id), "alpha")

        # 直接验证绑定关系：旧行组元数据仍指向世代 1 的快照。
        old_rg = next(r for r in eng.manifest["row_groups"] if r["rg_id"] == rg1["rg_id"])
        self.assertEqual(old_rg["gen_id"], 1)
        self.assertTrue(old_rg["dict_file"].startswith("dict/g000001."))

        # 用错误世代解码旧列块必须暴露问题：手动读旧列块，
        # 若用新世代字典解释，结果不等于原字符串。
        from colengine.rowgroup import read_column

        raw = read_column(
            os.path.join(eng.table_dir, old_rg["dir"], "col_city.bin"),
            "str",
            eng.stats,
        )
        correct = [g1.get(i) for i in raw]
        self.assertEqual(correct, ["alpha", "bravo"])
        wrong = [g2.get(i) if i < g2.size() else None for i in raw]
        self.assertNotEqual(wrong, correct)

        # 引擎自身扫描结果始终正确。
        rows = {r["pk"]: r for r in eng.scan()}
        self.assertEqual(set(rows), {3})
        self.assertEqual(rows[3]["city"], "charlie")
        eng.close()

    def test_repeated_gc_cycles(self):
        eng = make_engine(fresh_tmp(), "retain")
        seed(eng, 30)
        eng.flush()
        for cycle in range(3):
            for pk in range(cycle * 5, cycle * 5 + 5):
                eng.delete(pk)
            eng.flush()
            eng.compact()
            eng.put(
                {
                    "pk": 1000 + cycle,
                    "city": f"新城{cycle}",
                    "tag": TAGS[cycle],
                    "score": cycle,
                }
            )
            eng.flush()
        rows = {r["pk"]: r for r in eng.scan()}
        # 30 行删了 15（区间不重叠），加 3 新行。
        self.assertEqual(len(rows), 30 - 15 + 3)
        for cycle in range(3):
            self.assertEqual(rows[1000 + cycle]["city"], f"新城{cycle}")
        eng.close()


class TestConcurrentGC(unittest.TestCase):
    def test_writes_during_background_gc(self):
        for mode in ("retain", "rewrite"):
            with self.subTest(mode=mode):
                eng = make_engine(fresh_tmp(), mode)
                seed(eng, 50)
                eng.flush()
                eng.start_background_gc(interval=0.01)
                errors = []

                def worker(base):
                    try:
                        for i in range(200):
                            pk = 10000 + base * 1000 + i
                            eng.put(
                                {
                                    "pk": pk,
                                    "city": CITIES[i % len(CITIES)],
                                    "tag": f"动态-{i % 13}",
                                    "score": i,
                                }
                            )
                            if i % 17 == 0:
                                eng.flush()
                            if i % 23 == 0:
                                try:
                                    eng.delete(pk - 1)
                                except EngineError:
                                    pass
                    except Exception as e:  # noqa: BLE001
                        errors.append(e)

                threads = [threading.Thread(target=worker, args=(b,)) for b in range(4)]
                for t in threads:
                    t.start()
                for t in threads:
                    t.join()
                eng.stop_background_gc()
                eng.flush()
                self.assertFalse(errors, f"工作线程异常: {errors}")

                # 最终一致性：所有扫描值必须能在它绑定的字典里找到。
                rows = list(eng.scan())
                self.assertGreater(len(rows), 0)
                for r in rows:
                    self.assertIn(r["city"], CITIES)
                    self.assertTrue(r["tag"].startswith("动态-") or r["tag"].startswith("tag-"))
                # 点查与扫描一致。
                for r in rows[:20]:
                    self.assertEqual(eng.get(r["pk"]), r)
                eng.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
