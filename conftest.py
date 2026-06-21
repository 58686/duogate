"""pytest 引导：把项目根目录加入 sys.path，便于 tests/ 下直接 import 项目模块。"""
import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
