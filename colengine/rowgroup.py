"""行组（row group）与列块（column chunk）。

磁盘布局：
    rg/rg_000007/
        pk.bin        int64 主键数组（行内位置即 row id）
        col_<名>.bin  字符串列 -> uint32 字典 id 数组
                      int 列    -> int64 值数组
        tomb.bin      uint32 被删除行的 row id 列表（可缺省）

行组级元数据（存在 manifest 里，不单独成文件）：
    rg_id, dir, row_count, gen_id, tombs, pk_index, columns
其中 gen_id 是这个行组所有字符串列编码时绑定的字典世代 —— 这是
"禁止旧编号被解释成其他字符串" 的物理保障。
"""

from __future__ import annotations

import os

from . import io as io_mod

STR = "str"
INT = "int"


def write_column(path: str, col_type: str, values, stats: io_mod.IOStats) -> None:
    if col_type == STR:
        io_mod.write_u32_array(path, values)
        stats.on_write(8 + 4 * len(values))
    else:
        io_mod.write_i64_array(path, values)
        stats.on_write(8 + 8 * len(values))


def read_column(path: str, col_type: str, stats: io_mod.IOStats):
    size = os.path.getsize(path)
    stats.on_read(size)
    if col_type == STR:
        return io_mod.read_u32_array(path)
    return io_mod.read_i64_array(path)


def write_tombs(path: str, row_ids, stats: io_mod.IOStats) -> None:
    io_mod.write_u32_array(path, row_ids)
    stats.on_write(8 + 4 * len(row_ids))


def read_tombs(path: str, stats: io_mod.IOStats) -> set[int]:
    if not os.path.exists(path):
        return set()
    stats.on_read(os.path.getsize(path))
    return set(io_mod.read_u32_array(path))
