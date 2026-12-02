"""版本化字符串字典。

一个 DictionaryGen 是一个不可变（封存后）的 id -> 字符串 映射：
    dict/g000001.bin  （bytes-array 文件，下标即字典 id）

关键不变量：
  * id 的含义只在「分配它的那个世代」内有效；
  * 世代封存后文件永不改写、永不删除（rewrite 模式只删已经没有任何
    行组引用的世代）；
  * 新世代从 id=0 重新编号，因此不同世代的 id 可以相同，但行组元数据
    永远带着 gen_id，解码时只查对应世代 —— 旧编号不可能被解释成
    新字典里的另一个字符串。
"""

from __future__ import annotations

import os

from . import io as io_mod

SENTINEL = ""  # 每个世代的 0 号，保证有效 id 永远 >= 1


class DictionaryGen:
    def __init__(self, gen_id: int, values: list[str] | None = None) -> None:
        self.gen_id = gen_id
        self.values: list[str] = values if values is not None else [SENTINEL]
        self.value_to_id: dict[str, int] = {v: i for i, v in enumerate(self.values)}
        self.sealed = False

    # -- 可变世代上的分配 -------------------------------------------------

    def intern(self, value: str) -> int:
        idx = self.value_to_id.get(value)
        if idx is not None:
            return idx
        if self.sealed:
            raise RuntimeError(f"世代 {self.gen_id} 已封存，不能再分配 id")
        idx = len(self.values)
        self.values.append(value)
        self.value_to_id[value] = idx
        return idx

    def seal(self, path: str, stats: io_mod.IOStats) -> None:
        self.write_snapshot(path, stats)
        self.sealed = True

    def write_snapshot(self, path: str, stats: io_mod.IOStats) -> None:
        """把当前全部 id->值写成不可变快照文件（不改变可写状态）。

        可写世代每次 flush 都写一个版本号递增的新快照，绝不覆盖旧文件：
        已提交行组引用的旧快照在 rename 崩溃时依然完好。
        """
        blobs = [v.encode("utf-8") for v in self.values]
        io_mod.write_bytes_array(path, blobs)
        stats.on_write(sum(4 + len(b) for b in blobs) + 12 + 4 * len(blobs))

    # -- 读 ----------------------------------------------------------------

    def get(self, dict_id: int) -> str:
        return self.values[dict_id]

    def size(self) -> int:
        return len(self.values)

    def byte_size(self) -> int:
        return sum(len(v.encode("utf-8")) for v in self.values)

    # -- 持久化 -------------------------------------------------------------

    @classmethod
    def load(cls, gen_id: int, path: str, stats: io_mod.IOStats) -> "DictionaryGen":
        blobs = io_mod.read_bytes_array(path)
        stats.on_read(os.path.getsize(path))
        gen = cls(gen_id, [b.decode("utf-8") for b in blobs])
        gen.sealed = True
        return gen

    @classmethod
    def build_from_live(
        cls, gen_id: int, live_values: list[str]
    ) -> "DictionaryGen":
        """GC 用存活值构造全新的稠密世代（重新编号）。"""
        values = [SENTINEL]
        seen = {SENTINEL}
        for v in live_values:
            if v not in seen:
                seen.add(v)
                values.append(v)
        return cls(gen_id, values)
