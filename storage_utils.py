#!/usr/bin/env python3
"""
持久化小工具：原子写 JSON。

直接 write_text 在写到一半被中断(进程被杀/掉电)时会留下半截损坏文件，
而 accounts.json / api_keys.json 损坏意味着全部账号 cookie 与密钥丢失。
做法：先写同目录临时文件并 fsync，再 os.replace 原子替换——读者要么看到
完整旧内容，要么看到完整新内容，绝不会读到半截。
"""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path
from typing import Any, Union


def atomic_write_json(path: Union[str, Path], data: Any, *, indent: int = 2) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=str(path.parent), prefix=path.name + ".", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=indent, ensure_ascii=False)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)   # 同目录(同卷)替换是原子操作，Windows/POSIX 均适用
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
