"""原子 JSON 写入工具测试。"""
import json

from storage_utils import atomic_write_json


def test_writes_valid_json(tmp_path):
    p = tmp_path / "data.json"
    atomic_write_json(p, {"a": 1, "b": ["x", "中文"]})
    loaded = json.loads(p.read_text(encoding="utf-8"))
    assert loaded == {"a": 1, "b": ["x", "中文"]}


def test_overwrites_existing(tmp_path):
    p = tmp_path / "data.json"
    atomic_write_json(p, {"v": 1})
    atomic_write_json(p, {"v": 2})
    assert json.loads(p.read_text(encoding="utf-8")) == {"v": 2}


def test_no_leftover_tmp_files(tmp_path):
    p = tmp_path / "data.json"
    atomic_write_json(p, {"v": 1})
    # 成功路径不应残留 .tmp 临时文件
    leftovers = [f.name for f in tmp_path.iterdir() if f.name.endswith(".tmp")]
    assert leftovers == []


def test_creates_parent_dirs(tmp_path):
    p = tmp_path / "nested" / "deep" / "data.json"
    atomic_write_json(p, {"ok": True})
    assert p.exists()
    assert json.loads(p.read_text(encoding="utf-8")) == {"ok": True}
