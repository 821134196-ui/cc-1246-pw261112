"""预写日志（WAL）。

帧格式（小端）：
    seq       int64    单调递增的日志序号
    rtype     uint8    1=PUT 2=UPDATE 3=DELETE
    length    uint32   payload 字节数
    crc       uint32   覆盖 seq/rtype/payload 的 CRC32
    payload   bytes    JSON：{"pk": int, "row": {列: 值}}

崩溃可能导致最后一帧只写了一半；读取时遇到不完整或 CRC 错误的帧即停止，
该帧之后不可能存在有效帧（WAL 只追加），因此前缀重放天然安全。
"""

from __future__ import annotations

import json
import os
import struct
import zlib
from typing import BinaryIO

from . import io as io_mod

_HEADER = struct.Struct("<qBII")  # seq, rtype, length, crc
PUT = 1
UPDATE = 2
DELETE = 3
_TYPE_NAME = {PUT: "PUT", UPDATE: "UPDATE", DELETE: "DELETE"}


class WAL:
    def __init__(self, path: str, stats: io_mod.IOStats, sync_per_record: bool = True) -> None:
        self.path = path
        self.stats = stats
        # True：每条记录 fsync（严格持久性，group commit 关闭）。
        # False：只写 page cache，由调用方在检查点边界统一 sync（高吞吐）。
        #   后者崩溃时可能丢失 WAL 尾部尚未落盘的帧 —— 撕裂帧逻辑保证
        #   恢复只承认完整前缀，不会读到半条。
        self.sync_per_record = sync_per_record
        self._f: BinaryIO | None = None

    def open_for_append(self) -> None:
        new = not os.path.exists(self.path)
        self._f = open(self.path, "ab")
        if new:
            io_mod.fsync_dir(os.path.dirname(self.path) or ".")

    def append(self, seq: int, rtype: int, pk: int, row: dict | None) -> None:
        assert self._f is not None
        payload = json.dumps({"pk": pk, "row": row}, ensure_ascii=False).encode("utf-8")
        crc = zlib.crc32(struct.pack("<qB", seq, rtype))
        crc = zlib.crc32(payload, crc)
        frame = _HEADER.pack(seq, rtype, len(payload), crc) + payload
        self._f.write(frame)
        if self.sync_per_record:
            io_mod.fsync_file(self._f)
        self.stats.on_write(len(frame))

    def sync(self) -> None:
        """检查点边界强制把缓冲的 WAL 帧落盘。"""
        if self._f is not None:
            io_mod.fsync_file(self._f)

    def close(self) -> None:
        if self._f is not None:
            self._f.close()
            self._f = None

    def prune(self, committed_seq: int) -> int:
        """删除 seq <= committed_seq 的帧，返回新文件的字节数。

        采用「写新文件 + 原子 rename」而不是原地截断，避免截断崩溃留下
        长度自相矛盾的文件。新文件 fsync、rename、目录 fsync 全部完成后，
        崩溃也只会多保留一些旧帧（重放时按 seq 跳过），不会丢数据。
        """
        kept: list[tuple[int, int, int, dict]] = []
        for rec in self.read_all():
            if rec[0] > committed_seq:
                kept.append(rec)
        tmp = self.path + ".compact"
        with open(tmp, "wb") as f:
            for seq, rtype, _pk, payload in kept:
                raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                crc = zlib.crc32(struct.pack("<qB", seq, rtype))
                crc = zlib.crc32(raw, crc)
                f.write(_HEADER.pack(seq, rtype, len(raw), crc) + raw)
            io_mod.fsync_file(f)
        size = os.path.getsize(tmp)
        os.replace(tmp, self.path)
        io_mod.fsync_dir(os.path.dirname(self.path) or ".")
        self.stats.on_write(size)
        return size

    def read_all(self) -> list[tuple[int, int, int, dict]]:
        if not os.path.exists(self.path):
            return []
        with open(self.path, "rb") as f:
            data = f.read()
        self.stats.on_read(len(data))
        out = []
        pos = 0
        n = len(data)
        while pos < n:
            # 头部不完整：崩溃留下的半截帧，停止。
            if n - pos < _HEADER.size:
                break
            seq, rtype, length, crc = _HEADER.unpack_from(data, pos)
            end = pos + _HEADER.size + length
            if end > n:
                break  # payload 不完整
            payload = data[pos + _HEADER.size : end]
            check = zlib.crc32(struct.pack("<qB", seq, rtype))
            check = zlib.crc32(payload, check)
            if check != crc:
                break  # 最后一帧撕裂，前缀仍然有效
            try:
                obj = json.loads(payload.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                break
            out.append((seq, rtype, obj["pk"], obj))
            pos = end
        return out
