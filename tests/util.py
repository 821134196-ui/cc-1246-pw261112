"""测试公共工具。"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import tempfile

from colengine import ColumnEngine

SCHEMA = {"city": "str", "tag": "str", "score": "int"}
CITIES = ["北京", "上海", "广州", "深圳", "杭州", "成都"]
TAGS = [f"tag-{i}" for i in range(10)]


def make_engine(tmpdir: str, mode: str = "retain") -> ColumnEngine:
    return ColumnEngine(os.path.join(tmpdir, "table"), SCHEMA, gc_mode=mode)


def fresh_tmp() -> str:
    return tempfile.mkdtemp(prefix="coleng-")


def seed(eng: ColumnEngine, n: int, start: int = 0) -> None:
    for i in range(start, start + n):
        eng.put(
            {
                "pk": i,
                "city": CITIES[i % len(CITIES)],
                "tag": TAGS[i % len(TAGS)],
                "score": i * 10,
            }
        )


def expected_rows(n: int, start: int = 0) -> dict[int, dict]:
    out = {}
    for i in range(start, start + n):
        out[i] = {
            "pk": i,
            "city": CITIES[i % len(CITIES)],
            "tag": TAGS[i % len(TAGS)],
            "score": i * 10,
        }
    return out


def assert_snapshot_equal(test, eng: ColumnEngine, expected: dict[int, dict]):
    got = {r["pk"]: r for r in eng.scan()}
    test.assertEqual(set(got), set(expected))
    for pk, row in expected.items():
        test.assertEqual(got[pk], row, f"pk={pk} 行内容不一致")
