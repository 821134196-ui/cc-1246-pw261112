"""小型列存引擎：版本化共享字典 + WAL + 后台回收。

锁模型（顺序固定，避免死锁）：
    _state_lock -> _dict_lock

* _state_lock 保护内存表、墓碑、行组索引与清单的结构性变更
  （flush、GC 的世代切换都在这把锁内完成临界区）；
* _dict_lock 只保护字典 intern 的哈希表；
* WAL fsync 在 _state_lock 内完成（教学引擎优先正确性，写串行化）；
* 扫描/点查在清单快照下释放锁做磁盘 I/O；行组文件与其字典快照不可变。

字典文件的版本化模型
--------------------
一个世代在可写期间会不断 intern 新值。每次 flush 把它的当前内容写成
一个「版本快照」 g<gen>.v<ver>.bin（新文件，绝不覆盖旧文件），行组
元数据 dict_file 绑定该快照路径。世代被 GC 封存后文件不再增长。
因此任何已提交行组引用的字典文件永远内容不变 —— 旧编号不可能在
另一个快照/世代里被解释成别的字符串。
"""

from __future__ import annotations

import os
import threading
from collections.abc import Iterator

from . import io as io_mod
from .dictmgr import DictionaryGen
from .manifest import ManifestStore, default_manifest
from .rowgroup import INT, STR, read_column, write_column, write_tombs
from .wal import DELETE, PUT, UPDATE, WAL


class EngineError(RuntimeError):
    pass


class ColumnEngine:
    # ------------------------------------------------------------------
    # 打开 / 创建 / 恢复
    # ------------------------------------------------------------------

    def __init__(
        self,
        table_dir: str,
        schema: dict[str, str] | None = None,
        gc_mode: str = "retain",
        wal_sync: bool = True,
    ) -> None:
        if gc_mode not in ("retain", "rewrite"):
            raise ValueError("gc_mode 只能是 retain 或 rewrite")
        self.table_dir = os.path.abspath(table_dir)
        self.gc_mode = gc_mode
        self.wal_sync = wal_sync
        self.stats = io_mod.IOStats()
        os.makedirs(os.path.join(self.table_dir, "dict"), exist_ok=True)
        os.makedirs(os.path.join(self.table_dir, "rg"), exist_ok=True)

        self._state_lock = threading.RLock()
        self._dict_lock = threading.RLock()
        self._gc_lock = threading.Lock()
        self._bg_thread: threading.Thread | None = None
        self._bg_stop = threading.Event()

        self.store = ManifestStore(self.table_dir, self.stats)
        self.wal = WAL(
            os.path.join(self.table_dir, "wal.log"),
            self.stats,
            sync_per_record=wal_sync,
        )

        if self.store.exists():
            self.manifest = self.store.read()
            self._open_existing()
        else:
            if schema is None:
                raise EngineError(f"{table_dir} 不是已存在的表且未提供 schema")
            self.manifest = default_manifest(dict(schema))
            self._open_new()

        self.wal.open_for_append()
        self._recover()
        self._sweep_orphans()

    # -- 路径 -------------------------------------------------------------

    def _snapshot_path(self, gen_id: int, version: int) -> str:
        return os.path.join(
            self.table_dir, "dict", f"g{gen_id:06d}.v{version:06d}.bin"
        )

    def _rg_path(self, rel: str, name: str) -> str:
        return os.path.join(self.table_dir, rel, name)

    def _rg_dir_name(self, rg_id: int) -> str:
        return f"rg/rg_{rg_id:06d}"

    def _gen_entry_locked(self, gen_id: int) -> dict:
        for g in self.manifest["gens"]:
            if g["gen_id"] == gen_id:
                return g
        raise EngineError(f"字典世代 {gen_id} 不在清单中")

    # -- 打开 -------------------------------------------------------------

    def _open_new(self) -> None:
        self.gens: dict[int, DictionaryGen] = {}
        gen = DictionaryGen(1)
        self.gens[1] = gen
        self._reset_mutable_state()
        self.seq = 0
        path = self._snapshot_path(1, 1)
        gen.write_snapshot(path, self.stats)  # 可写世代的第一个快照
        self.store.write(self.manifest)

    def _open_existing(self) -> None:
        self.gens = {}
        for g in self.manifest["gens"]:
            # 加载最新版本快照恢复内存哈希表。
            latest_rel = g["versions"][-1]
            gen = DictionaryGen.load(
                g["gen_id"],
                os.path.join(self.table_dir, latest_rel),
                self.stats,
            )
            if not g.get("sealed", True):
                gen.sealed = False  # 当前可写世代：恢复后继续接受 intern
            self.gens[g["gen_id"]] = gen
        self._reset_mutable_state()
        self.seq = int(self.manifest["commit_seq"])

    def _reset_mutable_state(self) -> None:
        self.mem: dict[int, dict] = {}
        self.mem_tombs: set[int] = set()
        self.pk_index: dict[int, tuple[int, int]] = {}
        for rg in self.manifest["row_groups"]:
            for pk, rid in rg["pk_index"].items():
                self.pk_index[int(pk)] = (rg["rg_id"], rid)

    def _recover(self) -> None:
        """重放 commit_seq 之后的 WAL；撕裂帧由 WAL 层自动忽略。"""
        committed = int(self.manifest["commit_seq"])
        for seq, rtype, pk, payload in self.wal.read_all():
            if seq <= committed:
                continue
            if rtype == PUT:
                # 整行替换：丢弃此前可能存在的部分列 UPDATE 覆盖。
                self.mem[pk] = dict(payload["row"])
                self.mem_tombs.discard(pk)
            elif rtype == UPDATE:
                self.mem.setdefault(pk, {}).update(payload["row"])
            else:  # DELETE
                self.mem.pop(pk, None)
                self.mem_tombs.add(pk)
            self.seq = max(self.seq, seq)

    def _sweep_orphans(self) -> None:
        """以清单为唯一真相，清理崩溃残留的临时文件与未提交行组。"""
        declared = set()
        for g in self.manifest["gens"]:
            declared.update(g["versions"])
        ddict = os.path.join(self.table_dir, "dict")
        for name in os.listdir(ddict):
            rel = f"dict/{name}"
            if name.endswith(".tmp") or rel not in declared:
                os.unlink(os.path.join(ddict, name))
        # 清单里 rg["dir"] 形如 "rg/rg_000001"，直接作为相对路径比较，
        # 不能再拼一次 "rg/" 前缀，否则会把已提交行组误判成孤儿删掉。
        live = {rg["dir"] for rg in self.manifest["row_groups"]}
        rg_root = os.path.join(self.table_dir, "rg")
        for name in os.listdir(rg_root):
            rel = f"rg/{name}"
            if rel in live:
                continue
            full = os.path.join(rg_root, name)
            for sub in os.listdir(full):
                os.unlink(os.path.join(full, sub))
            os.rmdir(full)
        for name in os.listdir(self.table_dir):
            if name.endswith(".tmp") or name.endswith(".compact"):
                os.unlink(os.path.join(self.table_dir, name))
        io_mod.fsync_dir(self.table_dir)

    # ------------------------------------------------------------------
    # 写入路径
    # ------------------------------------------------------------------

    def _next_seq(self) -> int:
        self.seq += 1
        return self.seq

    def put(self, row: dict) -> None:
        row = self._validate_row(row)
        with self._state_lock:
            seq = self._next_seq()
            self.wal.append(seq, PUT, row["pk"], row)
            self.mem[row["pk"]] = row
            self.mem_tombs.discard(row["pk"])

    def update(self, pk: int, changes: dict) -> None:
        pk = int(pk)
        changes = {k: self._validate_value(k, v) for k, v in changes.items()}
        with self._state_lock:
            if not self._exists_locked(pk):
                raise EngineError(f"主键 {pk} 不存在，无法更新")
            seq = self._next_seq()
            self.wal.append(seq, UPDATE, pk, changes)
            self.mem.setdefault(pk, {}).update(changes)

    def delete(self, pk: int) -> None:
        pk = int(pk)
        with self._state_lock:
            if not self._exists_locked(pk):
                return
            seq = self._next_seq()
            self.wal.append(seq, DELETE, pk, None)
            self.mem.pop(pk, None)
            self.mem_tombs.add(pk)

    def _exists_locked(self, pk: int) -> bool:
        if pk in self.mem_tombs:
            return False
        return pk in self.mem or pk in self.pk_index

    def _validate_row(self, row: dict) -> dict:
        if "pk" not in row:
            raise EngineError("行必须包含主键 pk")
        out = {"pk": int(row["pk"])}
        for col in self.manifest["schema"]:
            if col not in row:
                raise EngineError(f"缺少列 {col}")
            out[col] = self._validate_value(col, row[col])
        return out

    def _validate_value(self, col: str, value):
        ctype = self.manifest["schema"].get(col)
        if ctype is None:
            raise EngineError(f"未知列 {col}")
        return int(value) if ctype == INT else str(value)

    # ------------------------------------------------------------------
    # 检查点：内存表 -> 不可变行组
    # ------------------------------------------------------------------

    def flush(self) -> int | None:
        with self._state_lock:
            if not self.mem and not self.mem_tombs:
                return None
            schema = self.manifest["schema"]

            # 1) 先物化：纯 UPDATE 留下的是部分行，从基表读出完整行。
            #    必须在打墓碑之前做，否则覆盖行的旧位置已被标死就找不到基值。
            required = set(schema)
            for pk in list(self.mem):
                if required.issubset(self.mem[pk]):
                    continue
                base_row = self._read_base_row_locked(pk)
                if base_row is None:
                    # 基表行已死（删除后残留的 UPDATE）：丢弃该部分行。
                    self.mem.pop(pk)
                    continue
                merged = dict(base_row)
                merged.update(self.mem[pk])
                merged["pk"] = pk
                self.mem[pk] = merged

            # 2) 墓碑：删除的行 + 被本批新版本覆盖的旧行组副本。
            #    约定：pk_index 只指向存活位置。
            #      * 纯删除：给旧位置打墓碑，并从 pk_index 移除；
            #      * 覆盖（本批 mem 含该 pk）：给旧位置打墓碑，
            #        pk_index 稍后重指到新行组。
            per_rg: dict[int, list[int]] = {}

            def mark_tomb(pk: int) -> None:
                loc = self.pk_index.get(pk)
                if loc is None:
                    return
                per_rg.setdefault(loc[0], []).append(loc[1])

            for pk in self.mem_tombs:
                mark_tomb(pk)
                self.pk_index.pop(pk, None)
            for pk in self.mem:
                mark_tomb(pk)
            for old_rg_id, rids in per_rg.items():
                old_meta = self._rg_meta_locked(old_rg_id)
                merged = sorted(set(old_meta.get("tombs", [])) | set(rids))
                old_meta["tombs"] = merged
                write_tombs(
                    self._rg_path(old_meta["dir"], "tomb.bin"),
                    merged,
                    self.stats,
                )

            # 没有内存行（纯删除批次）：不创建空行组，只推进检查点。
            if not self.mem:
                self.wal.sync()  # group commit：检查点前统一落盘 WAL
                self.manifest["commit_seq"] = self.seq
                self.store.write(self.manifest)
                new_size = self.wal.prune(self.seq)
                self.manifest["wal_size"] = new_size
                self.store.write(self.manifest)
                self.mem_tombs.clear()
                return None

            rg_id = int(self.manifest["next_rg_id"])
            self.manifest["next_rg_id"] = rg_id + 1
            rel_dir = self._rg_dir_name(rg_id)
            os.makedirs(os.path.join(self.table_dir, rel_dir), exist_ok=True)
            pks = sorted(self.mem.keys())

            # 1) 在当前可写世代上申请全部字符串编号。GC 不会在本锁期间
            #    切换 current_gen，整批绑定同一世代。
            gen_id = int(self.manifest["current_gen"])
            gen = self.gens[gen_id]
            encoded: dict[str, list] = {}
            for col, ctype in schema.items():
                if ctype == STR:
                    with self._dict_lock:
                        encoded[col] = [
                            gen.intern(self.mem[pk][col]) for pk in pks
                        ]
                else:
                    encoded[col] = [self.mem[pk][col] for pk in pks]

            # 2) 写新版本快照并让行组绑定它（新文件，旧快照保持不动）。
            entry = self._gen_entry_locked(gen_id)
            version = len(entry["versions"]) + 1
            dict_rel = f"dict/g{gen_id:06d}.v{version:06d}.bin"
            gen.write_snapshot(
                os.path.join(self.table_dir, dict_rel), self.stats
            )
            entry["versions"].append(dict_rel)
            entry["value_count"] = gen.size()

            # 3) 写列块。
            write_column(self._rg_path(rel_dir, "pk.bin"), INT, pks, self.stats)
            for col, ctype in schema.items():
                write_column(
                    self._rg_path(rel_dir, f"col_{col}.bin"),
                    ctype,
                    encoded[col],
                    self.stats,
                )

            # group commit：检查点提交前，确保缓冲的 WAL 帧先落盘，
            # 否则崩溃后清单引用了行组、WAL 却没有对应记录可重放。
            self.wal.sync()
            io_mod.crash_point("flush_before_manifest")

            # 5) 清单原子提交；此前崩溃，新文件全是孤儿，恢复时清理。
            rg_meta = {
                "rg_id": rg_id,
                "dir": rel_dir,
                "row_count": len(pks),
                "gen_id": gen_id,
                "dict_file": dict_rel,
                # 新行组的行全部是新鲜存活行，自身不带墓碑；
                # 旧位置的墓碑已经分别写进各旧行组的 tomb.bin。
                "tombs": [],
                "pk_index": {str(pk): i for i, pk in enumerate(pks)},
                "columns": {
                    col: {"type": ctype, "file": f"col_{col}.bin"}
                    for col, ctype in schema.items()
                },
            }
            self.manifest["row_groups"].append(rg_meta)
            # pk_index 永远指向每个主键的最新物理位置；旧行组里的副本
            # 依靠 tomb.bin 屏蔽（保留旧页时不能改写旧列块）。
            for pk, i in rg_meta["pk_index"].items():
                self.pk_index[int(pk)] = (rg_id, i)
            self.manifest["commit_seq"] = self.seq
            self.store.write(self.manifest, "flush_manifest_rename")

            # 6) 检查点稳定后裁剪 WAL、清空内存表。
            new_size = self.wal.prune(self.seq)
            self.manifest["wal_size"] = new_size
            self.store.write(self.manifest)

            self.mem.clear()
            self.mem_tombs.clear()
            return rg_id

    def _rg_meta_locked(self, rg_id: int) -> dict:
        for rg in self.manifest["row_groups"]:
            if rg["rg_id"] == rg_id:
                return rg
        raise EngineError(f"行组 {rg_id} 不存在")

    def _read_base_row_locked(self, pk: int) -> dict | None:
        """从已落盘行组读取完整行；基表行已死（墓碑/覆盖）时返回 None。"""
        loc = self.pk_index.get(pk)
        if loc is None:
            return None
        rg_id, rid = loc
        rg = self._rg_meta_locked(rg_id)
        if rid in set(rg.get("tombs", [])):
            return None
        return self._read_row(rg, rid, self.manifest["schema"])

    # ------------------------------------------------------------------
    # 点查与扫描（快照语义，I/O 不持结构锁）
    # ------------------------------------------------------------------

    def get(self, pk: int) -> dict | None:
        pk = int(pk)
        with self._state_lock:
            if pk in self.mem_tombs:
                return None
            overlay = dict(self.mem.get(pk, {}))
            loc = self.pk_index.get(pk)
            snapshot = [dict(rg) for rg in self.manifest["row_groups"]]
            schema = dict(self.manifest["schema"])
        row = None
        if loc is not None:
            rg_id, rid = loc
            rg = next(r for r in snapshot if r["rg_id"] == rg_id)
            if rid not in set(rg.get("tombs", [])):
                row = self._read_row(rg, rid, schema)
        if overlay:
            if row is None:
                row = {"pk": pk}
            row.update(overlay)
        return row

    def _read_row(self, rg: dict, rid: int, schema: dict[str, str]) -> dict:
        # 用行组绑定的快照解码；绝不通过 current_gen 解释旧编号。
        gen = DictionaryGen.load(
            rg["gen_id"],
            os.path.join(self.table_dir, rg["dict_file"]),
            self.stats,
        )
        pks = read_column(self._rg_path(rg["dir"], "pk.bin"), INT, self.stats)
        out = {"pk": pks[rid]}
        for col, ctype in schema.items():
            vals = read_column(
                self._rg_path(rg["dir"], f"col_{col}.bin"), ctype, self.stats
            )
            out[col] = gen.get(vals[rid]) if ctype == STR else vals[rid]
        return out

    def scan(self, predicate=None) -> Iterator[dict]:
        with self._state_lock:
            snapshot = [dict(rg) for rg in self.manifest["row_groups"]]
            mem_snapshot = {pk: dict(v) for pk, v in self.mem.items()}
            mem_tombs = set(self.mem_tombs)
            schema = dict(self.manifest["schema"])

        seen: set[int] = set()
        for rg in snapshot:
            tombs = set(rg.get("tombs", []))
            pks = read_column(self._rg_path(rg["dir"], "pk.bin"), INT, self.stats)
            # 每个行组用自己绑定的字典快照解码。
            gen = DictionaryGen.load(
                rg["gen_id"],
                os.path.join(self.table_dir, rg["dict_file"]),
                self.stats,
            )
            col_data = {}
            for col, ctype in schema.items():
                raw = read_column(
                    self._rg_path(rg["dir"], f"col_{col}.bin"),
                    ctype,
                    self.stats,
                )
                col_data[col] = (
                    [gen.get(i) for i in raw] if ctype == STR else raw
                )
            for rid, pk in enumerate(pks):
                if rid in tombs or pk in mem_tombs or pk in seen:
                    continue
                if pk in mem_snapshot:
                    continue
                seen.add(pk)
                row = {"pk": pk}
                for col in schema:
                    row[col] = col_data[col][rid]
                if predicate is None or predicate(row):
                    yield row

        for pk in sorted(mem_snapshot):
            if pk in mem_tombs:
                continue
            row = {"pk": pk, **mem_snapshot[pk]}
            if predicate is None or predicate(row):
                yield row

    # ------------------------------------------------------------------
    # 字典回收（GC）
    # ------------------------------------------------------------------

    def _collect_live_locked(self) -> tuple[set[str], dict[int, set[int]]]:
        """调用方持有 _state_lock。返回存活字符串与每行组存活 row id。"""
        schema = self.manifest["schema"]
        str_cols = [c for c, t in schema.items() if t == STR]
        live_values: set[str] = set()
        live_rids: dict[int, set[int]] = {}

        for rg in self.manifest["row_groups"]:
            tombs = set(rg.get("tombs", []))
            pks = read_column(self._rg_path(rg["dir"], "pk.bin"), INT, self.stats)
            gen = DictionaryGen.load(
                rg["gen_id"],
                os.path.join(self.table_dir, rg["dict_file"]),
                self.stats,
            )
            alive: set[int] = set()
            col_cache = {}
            for col in str_cols:
                col_cache[col] = read_column(
                    self._rg_path(rg["dir"], f"col_{col}.bin"), STR, self.stats
                )
            for rid, pk in enumerate(pks):
                if rid in tombs or pk in self.mem_tombs or pk in self.mem:
                    continue
                alive.add(rid)
                for col in str_cols:
                    live_values.add(gen.get(col_cache[col][rid]))
            live_rids[rg["rg_id"]] = alive

        for pk, row in self.mem.items():
            if pk in self.mem_tombs:
                continue
            for col in str_cols:
                if col in row:
                    live_values.add(row[col])
        return live_values, live_rids

    def compact(self) -> dict:
        """字典回收：清理已不存在的值并重新编号。"""
        if not self._gc_lock.acquire(blocking=False):
            raise EngineError("另一次 GC 正在进行")
        try:
            with self._state_lock:
                return self._compact_locked()
        finally:
            self._gc_lock.release()

    def _compact_locked(self) -> dict:
        schema = dict(self.manifest["schema"])
        live_values, live_rids = self._collect_live_locked()
        old_gen_id = int(self.manifest["current_gen"])
        old_gen = self.gens[old_gen_id]

        # 无变化短路，避免后台线程高频空转制造空世代。
        #   retain  从不重写旧页，只有当前世代出现死值才需要新世代；
        #   rewrite 还要回收墓碑行，因此墓碑存在也构成一次有效 GC。
        tomb_rows = sum(
            len(rg.get("tombs", [])) for rg in self.manifest["row_groups"]
        )
        garbage = old_gen.size() - len(live_values) - 1  # 减去哨兵
        need_work = garbage > 0 or (
            self.gc_mode == "rewrite" and tomb_rows > 0
        )
        if not need_work:
            return {
                "mode": self.gc_mode,
                "old_gen": old_gen_id,
                "new_gen": old_gen_id,
                "old_dict_values": old_gen.size(),
                "live_values": len(live_values),
                "rewritten_rgs": 0,
                "rewritten_rows": 0,
                "bytes_rewritten": 0,
                "noop": True,
            }

        # rewrite 要把所有存活行物理重写。内存表里可能只有部分列 UPDATE
        # 覆盖（缺列），若直接排除会在重启后丢基值。先 flush 成完整磁盘行，
        # 让存活分析与重写面对统一的行集。retain 不重写旧页，无需此步。
        if self.gc_mode == "rewrite" and (self.mem or self.mem_tombs):
            self.flush()
            live_values, live_rids = self._collect_live_locked()
            old_gen_id = int(self.manifest["current_gen"])
            old_gen = self.gens[old_gen_id]

        new_gen_id = max(self.gens) + 1
        # 新世代从 0 开始稠密重新编号；保持「可写」，后续写入仍能申请新 id。
        new_gen = DictionaryGen.build_from_live(new_gen_id, sorted(live_values))
        new_gen.sealed = False
        new_dict_rel = f"dict/g{new_gen_id:06d}.v000001.bin"
        new_gen.write_snapshot(
            os.path.join(self.table_dir, new_dict_rel), self.stats
        )
        new_gen.sealed = False
        io_mod.crash_point("gc_after_new_dict")

        result = {
            "mode": self.gc_mode,
            "old_gen": old_gen_id,
            "new_gen": new_gen_id,
            "old_dict_values": old_gen.size(),
            "live_values": len(live_values),
            "rewritten_rgs": 0,
            "rewritten_rows": 0,
            "bytes_rewritten": 0,
        }

        new_entry = {
            "gen_id": new_gen_id,
            "sealed": False,
            "versions": [new_dict_rel],
            "value_count": new_gen.size(),
        }

        if self.gc_mode == "rewrite":
            # 新世代已包含全部存活值，重写翻译只会命中已有 id，不会增长。
            new_rgs, removed_dirs, removed_snaps = self._rewrite_rgs_locked(
                list(self.manifest["row_groups"]),
                live_rids,
                new_gen,
                new_gen_id,
                new_dict_rel,
                schema,
            )
            io_mod.crash_point("gc_rewrite_before_manifest")
            self.pk_index.clear()
            for rg in new_rgs:
                for pk, rid in rg["pk_index"].items():
                    self.pk_index[int(pk)] = (rg["rg_id"], rid)
            self.manifest["row_groups"] = new_rgs
            self.manifest["current_gen"] = new_gen_id
            self.manifest["gens"] = [new_entry]
            self.gens = {new_gen_id: new_gen}
            self.store.write(self.manifest, "gc_manifest_rename")
            # 清单切换成功后才物理删除旧页与旧字典；崩溃则由孤儿清理兜底。
            self._remove_dirs_locked(removed_dirs)
            self._unlink_snapshots_locked(removed_snaps)
            result["rewritten_rgs"] = len(new_rgs)
            result["rewritten_rows"] = sum(r["row_count"] for r in new_rgs)
            result["bytes_rewritten"] = self._rewrite_bytes(new_rgs, schema)
        else:
            # retain：旧行组与旧字典快照原样保留，扫描零改写，
            # 只有未来的写入进入新世代。
            self.gens[new_gen_id] = new_gen
            self.manifest["current_gen"] = new_gen_id
            self.manifest["gens"].append(new_entry)
            self.store.write(self.manifest, "gc_manifest_rename")
        return result

    def _rewrite_rgs_locked(
        self, rgs, live_rids, new_gen, new_gen_id, new_dict_rel, schema
    ) -> tuple[list[dict], list[str], list[str]]:
        new_rgs: list[dict] = []
        removed_dirs: list[str] = []
        removed_snaps: set[str] = set()
        for rg in rgs:
            removed_snaps.add(rg["dict_file"])
            alive = live_rids.get(rg["rg_id"], set())
            if not alive:
                removed_dirs.append(rg["dir"])
                continue
            keep = sorted(alive)
            pks = read_column(self._rg_path(rg["dir"], "pk.bin"), INT, self.stats)
            new_pks = [pks[i] for i in keep]
            old_g = DictionaryGen.load(
                rg["gen_id"],
                os.path.join(self.table_dir, rg["dict_file"]),
                self.stats,
            )
            new_cols = {}
            for col, ctype in schema.items():
                raw = read_column(
                    self._rg_path(rg["dir"], f"col_{col}.bin"),
                    ctype,
                    self.stats,
                )
                if ctype == STR:
                    with self._dict_lock:
                        new_cols[col] = [
                            new_gen.intern(old_g.get(raw[i])) for i in keep
                        ]
                else:
                    new_cols[col] = [raw[i] for i in keep]

            new_rg_id = int(self.manifest["next_rg_id"])
            self.manifest["next_rg_id"] = new_rg_id + 1
            rel_dir = self._rg_dir_name(new_rg_id)
            os.makedirs(os.path.join(self.table_dir, rel_dir), exist_ok=True)
            write_column(
                self._rg_path(rel_dir, "pk.bin"), INT, new_pks, self.stats
            )
            for col, ctype in schema.items():
                write_column(
                    self._rg_path(rel_dir, f"col_{col}.bin"),
                    ctype,
                    new_cols[col],
                    self.stats,
                )
            new_rgs.append(
                {
                    "rg_id": new_rg_id,
                    "dir": rel_dir,
                    "row_count": len(keep),
                    "gen_id": new_gen_id,
                    "dict_file": new_dict_rel,
                    "tombs": [],
                    "pk_index": {str(pk): i for i, pk in enumerate(new_pks)},
                    "columns": {
                        col: {"type": ctype, "file": f"col_{col}.bin"}
                        for col, ctype in schema.items()
                    },
                }
            )
            removed_dirs.append(rg["dir"])
        return new_rgs, removed_dirs, sorted(removed_snaps)

    def _remove_dirs_locked(self, dirs: list[str]) -> None:
        rg_root = os.path.join(self.table_dir, "rg")
        for rel in dirs:
            full = os.path.join(self.table_dir, rel)
            if not os.path.isdir(full):
                continue
            for name in os.listdir(full):
                os.unlink(os.path.join(full, name))
            os.rmdir(full)
        io_mod.crash_point("gc_after_rg_delete")
        io_mod.fsync_dir(rg_root)

    def _unlink_snapshots_locked(self, snaps: list[str]) -> None:
        d = os.path.join(self.table_dir, "dict")
        for rel in snaps:
            full = os.path.join(self.table_dir, rel)
            if os.path.exists(full):
                os.unlink(full)
        io_mod.crash_point("gc_after_dict_delete")
        io_mod.fsync_dir(d)

    def _rewrite_bytes(self, rgs, schema) -> int:
        total = 0
        for rg in rgs:
            total += 8 + 8 * rg["row_count"]
            for ctype in schema.values():
                width = 4 if ctype == STR else 8
                total += 8 + width * rg["row_count"]
        return total

    # ------------------------------------------------------------------
    # 后台 GC
    # ------------------------------------------------------------------

    def start_background_gc(self, interval: float = 0.05) -> None:
        if self._bg_thread is not None:
            return
        self._bg_stop.clear()

        def loop():
            while not self._bg_stop.wait(interval):
                try:
                    self.compact()
                except EngineError:
                    pass

        self._bg_thread = threading.Thread(target=loop, name="bg-gc", daemon=True)
        self._bg_thread.start()

    def stop_background_gc(self) -> None:
        self._bg_stop.set()
        if self._bg_thread is not None:
            self._bg_thread.join(timeout=5)
            self._bg_thread = None

    # ------------------------------------------------------------------
    # 观测 / 关闭
    # ------------------------------------------------------------------

    def dict_generations(self) -> list[dict]:
        with self._state_lock:
            out = []
            for g in self.manifest["gens"]:
                gen = self.gens[g["gen_id"]]
                refs = sum(
                    1
                    for rg in self.manifest["row_groups"]
                    if rg["gen_id"] == g["gen_id"]
                )
                out.append(
                    {
                        "gen_id": g["gen_id"],
                        "values": gen.size(),
                        "byte_size": gen.byte_size(),
                        "referencing_rgs": refs,
                        "snapshots": len(g["versions"]),
                        "current": g["gen_id"] == self.manifest["current_gen"],
                    }
                )
            return out

    def row_groups(self) -> list[dict]:
        with self._state_lock:
            return [
                {
                    "rg_id": rg["rg_id"],
                    "rows": rg["row_count"],
                    "gen_id": rg["gen_id"],
                    "tombs": len(rg.get("tombs", [])),
                }
                for rg in self.manifest["row_groups"]
            ]

    def memtable_size(self) -> int:
        with self._state_lock:
            return len(self.mem)

    def disk_usage(self) -> dict[str, int]:
        total = 0
        files = 0
        for root, _dirs, names in os.walk(self.table_dir):
            for n in names:
                if n.endswith(".tmp") or n.endswith(".compact"):
                    continue
                total += os.path.getsize(os.path.join(root, n))
                files += 1
        return {"bytes": total, "files": files}

    def io_stats(self) -> dict[str, int]:
        return self.stats.snapshot()

    def close(self) -> None:
        self.stop_background_gc()
        with self._state_lock:
            self.wal.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
