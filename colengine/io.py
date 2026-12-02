"""低层磁盘工具：原子写、fsync、定长数组文件、崩溃注入。

所有数据文件只追加或整文件原子替换（同目录下 rename），保证崩溃后
要么看到完整旧文件，要么看到完整新文件，不会看到半成品。
"""

from __future__ import annotations

import os
import struct
from collections.abc import Callable
from typing import BinaryIO

# 崩溃注入点：测试把一个可调用对象挂到这里，被调用时立即以 SIGKILL 退出。
# 字典 -> 注入点名称 -> 钩子
_HOOKS: dict[str, Callable[[], None]] = {}


def set_crash_hook(point: str, hook: Callable[[], None] | None) -> None:
    if hook is None:
        _HOOKS.pop(point, None)
    else:
        _HOOKS[point] = hook


def crash_point(point: str) -> None:
    hook = _HOOKS.get(point)
    if hook is not None:
        hook()


def fsync_dir(path: str) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def fsync_file(f: BinaryIO) -> None:
    f.flush()
    os.fsync(f.fileno())


def write_file(path: str, data: bytes, sync: bool = True) -> None:
    """整文件写入：临时文件 + fsync + 同目录原子 rename + 目录 fsync。"""
    d = os.path.dirname(path) or "."
    tmp = path + ".tmp"
    with open(tmp, "wb") as f:
        f.write(data)
        if sync:
            fsync_file(f)
    os.replace(tmp, path)
    if sync:
        fsync_dir(d)


def read_file(path: str) -> bytes:
    with open(path, "rb") as f:
        return f.read()


# ---------------------------------------------------------------------------
# 定长数组文件
#
# 每个文件一个小头部 + 定长记录体，读取时整文件读入内存再解析
# （教学型引擎，数据规模小，避免 mmap 的额外复杂度）。
# ---------------------------------------------------------------------------

_U32 = struct.Struct("<I")
_I64 = struct.Struct("<q")


def write_u32_array(path: str, values) -> None:
    buf = bytearray()
    buf += struct.pack("<II", 0x55323341, len(values))  # 魔数 'A32U' + count
    buf += b"".join(_U32.pack(int(v)) for v in values)
    write_file(path, bytes(buf))


def read_u32_array(path: str) -> list[int]:
    data = read_file(path)
    magic, count = struct.unpack_from("<II", data, 0)
    if magic != 0x55323341:
        raise ValueError(f"坏的数组文件: {path}")
    base = 8
    return [_U32.unpack_from(data, base + 4 * i)[0] for i in range(count)]


def write_i64_array(path: str, values) -> None:
    buf = bytearray()
    buf += struct.pack("<II", 0x49363441, len(values))  # 'A46I'
    buf += b"".join(_I64.pack(int(v)) for v in values)
    write_file(path, bytes(buf))


def read_i64_array(path: str) -> list[int]:
    data = read_file(path)
    magic, count = struct.unpack_from("<II", data, 0)
    if magic != 0x49363441:
        raise ValueError(f"坏的数组文件: {path}")
    base = 8
    return [_I64.unpack_from(data, base + 8 * i)[0] for i in range(count)]


def write_bytes_array(path: str, blobs) -> None:
    """长度前缀字节串数组。

    布局：
        magic u32 ('BTSB') | count u32
        offsets: count 个 u32，每个 blob 的绝对文件偏移
        body:    对每个 blob 存 [length u32][bytes]
    """
    count = len(blobs)
    table_base = 8
    body_base = table_base + 4 * count
    offsets = []
    body = bytearray()
    cursor = body_base
    for b in blobs:
        offsets.append(cursor)
        body += _U32.pack(len(b))
        body += b
        cursor += 4 + len(b)
    header = bytearray()
    header += struct.pack("<II", 0x42535442, count)
    header += b"".join(_U32.pack(o) for o in offsets)
    write_file(path, bytes(header) + bytes(body))


def read_bytes_array(path: str) -> list[bytes]:
    data = read_file(path)
    magic, count = struct.unpack_from("<II", data, 0)
    if magic != 0x42535442:
        raise ValueError(f"坏的字节串数组文件: {path}")
    starts = [
        _U32.unpack_from(data, 8 + 4 * i)[0] for i in range(count)
    ]
    out = []
    for start in starts:
        (ln,) = _U32.unpack_from(data, start)
        out.append(bytes(data[start + 4 : start + 4 + ln]))
    return out


class IOStats:
    """进程级逻辑 I/O 统计（按字节、按次数），用于两种 GC 模式的成本对比。"""

    def __init__(self) -> None:
        self.bytes_written = 0
        self.bytes_read = 0
        self.write_calls = 0
        self.read_calls = 0

    def on_write(self, n: int) -> None:
        self.bytes_written += n
        self.write_calls += 1

    def on_read(self, n: int) -> None:
        self.bytes_read += n
        self.read_calls += 1

    def snapshot(self) -> dict[str, int]:
        return {
            "bytes_written": self.bytes_written,
            "bytes_read": self.bytes_read,
            "write_calls": self.write_calls,
            "read_calls": self.read_calls,
        }

    def delta(self, before: dict[str, int]) -> dict[str, int]:
        return {k: getattr(self, k) - before[k] for k in before}
