"""表清单（manifest）：唯一的元数据真相源。

manifest 是整体原子替换的 JSON：
  schema          列定义（列名 -> 类型），主键固定为 int64 的 pk
  current_gen     当前接受新 id 分配的字典世代
  gens            所有仍被引用（或当前可写）的世代，每个世代带一组
                  不可变版本快照文件；行组绑定写入时的那个快照
  row_groups      全部行组的物理布局与字典绑定
  next_rg_id      下一个行组编号
  commit_seq      已包含进检查点的最大 WAL 序号（恢复时只重放更大的帧）
  wal_size        检查点时 WAL 文件的字节数
"""

from __future__ import annotations

import json
import os

from . import io as io_mod

MANIFEST_NAME = "manifest.json"


def default_manifest(schema: dict[str, str]) -> dict:
    return {
        "schema": schema,
        "current_gen": 1,
        "gens": [
            {
                "gen_id": 1,
                "sealed": False,
                "versions": ["dict/g000001.v000001.bin"],
                "value_count": 1,
            }
        ],
        "row_groups": [],
        "next_rg_id": 1,
        "commit_seq": 0,
        "wal_size": 0,
    }


class ManifestStore:
    def __init__(self, table_dir: str, stats: io_mod.IOStats) -> None:
        self.path = os.path.join(table_dir, MANIFEST_NAME)
        self.stats = stats

    def exists(self) -> bool:
        return os.path.exists(self.path)

    def write(self, manifest: dict, crash_point_name: str | None = None) -> None:
        data = json.dumps(manifest, ensure_ascii=False, indent=1).encode("utf-8")
        tmp = self.path + ".tmp"
        with open(tmp, "wb") as f:
            f.write(data)
            io_mod.fsync_file(f)
        self.stats.on_write(len(data))
        if crash_point_name is not None:
            # 新清单已落盘但尚未 rename：崩溃后看到的仍是旧清单。
            io_mod.crash_point(crash_point_name)
        os.replace(tmp, self.path)
        io_mod.fsync_dir(os.path.dirname(self.path))

    def read(self) -> dict:
        with open(self.path, "rb") as f:
            data = f.read()
        self.stats.on_read(len(data))
        return json.loads(data.decode("utf-8"))
