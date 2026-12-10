# -*- coding: utf-8 -*-
"""CPU 回归测试：判分 + 图校验 + 缓存键 + LAS 判定语义（不依赖 GPU/网络）。

运行：
    PYTHONPATH=.:Kairos/serving python tests/cpu/test_scoring_graph.py
"""
import sys

sys.path.insert(0, ".")
sys.path.insert(0, "Kairos/serving")

from workflow.answers import correct          # noqa: E402
from workflow.engine import (                 # noqa: E402
    validate_workflow, las_equivalent, las_skip_siblings, las_can_exit_graph,
)
from cache_key import make_key                 # noqa: E402


def test_correct():
    cases = [
        ("1/2", "1/3", False),
        ("1/2", "2/4", True),
        ("0.5", "1/2", True),
        ("7", "7", True),
        ("7", "8", False),
        ("-3", "-3", True),
        ("1,000", "1000", True),
        ("12", "#### 12", True),
        ("12", "#### 72", False),
        ("abc", "abc", True),
    ]
    return [(p, g, correct(p, g), e) for p, g, e in cases if correct(p, g) != e]


def test_graph():
    def wf(steps):
        return {"steps": steps}

    cases = [
        ("chain", [{"sid": "s1", "deps": []}, {"sid": "s2", "deps": ["s1"]}], []),
        ("parallel", [{"sid": "s1", "deps": []}, {"sid": "s2", "deps": ["s1"]},
                      {"sid": "s3", "deps": ["s1"]}, {"sid": "s4", "deps": ["s2", "s3"]}], []),
        ("missing", [{"sid": "s1", "deps": []}, {"sid": "s2", "deps": ["nope"]}],
         ["missing dep s2->nope"]),
        ("cycle", [{"sid": "s1", "deps": ["s2"]}, {"sid": "s2", "deps": ["s1"]}], ["cycle"]),
        ("dup", [{"sid": "s1", "deps": []}, {"sid": "s1", "deps": []}], ["duplicate sid"]),
    ]
    return [(n, validate_workflow(wf(s)), e) for n, s, e in cases if validate_workflow(wf(s)) != e]


def test_cache_key():
    kw = dict(mode="struct", expert="", fmt="", kind="solve", step_id="s1", dep_answers=[])
    a = make_key(prompt="P", question="Compute 8+3", **kw)
    b = make_key(prompt="P", question="Compute 8-3", **kw)
    c = make_key(prompt="P", question="Compute 8+3", **kw)
    d = make_key(prompt="P2", question="Compute 8+3", **kw)
    bad = []
    if a == b:
        bad.append(("8+3/8-3 撞键", a, b))
    if a != c:
        bad.append(("同输入未命中", a, c))
    if a == d:
        bad.append(("不同指令撞键", a, d))
    return bad


def test_las():
    """LAS：只跳过等价兄弟；必需后继不得被整图提前交付跳过。"""
    bad = []
    wf = {
        "s1": {"sid": "s1", "kind": "plan", "deps": []},
        "s2a": {"sid": "s2a", "kind": "solve", "deps": ["s1"], "reuse_key": "rk1"},
        "s2b": {"sid": "s2b", "kind": "solve", "deps": ["s1"], "reuse_key": "rk1"},
        "s3": {"sid": "s3", "kind": "combine", "deps": ["s2a", "s2b"]},
    }
    if not las_equivalent(wf, "s2a", "s2b"):
        bad.append("等价兄弟未识别")
    if las_skip_siblings(wf, ["s2a", "s2b"], "s2a") != ["s2b"]:
        bad.append("跳过集合错误")
    if las_can_exit_graph(wf, "s2a", {"s1", "s2a"}):
        bad.append("s2a 不应整图提前交付（s3 必需）")

    serial = {
        "s1": {"sid": "s1", "kind": "solve", "deps": [], "suffix": "\nSolution:"},
        "s2": {"sid": "s2", "kind": "solve", "deps": ["s1"], "suffix": "\nFinal:"},
    }
    if las_can_exit_graph(serial, "s1", {"s1"}):
        bad.append("串行题不应整图提前交付")
    if las_equivalent(serial, "s1", "s2"):
        bad.append("串行两步不应等价")

    # 真正可提前交付的正例：剩余步全是等价兄弟
    ok = {
        "s1": {"sid": "s1", "kind": "solve", "deps": [], "reuse_key": "r"},
        "s2": {"sid": "s2", "kind": "solve", "deps": [], "reuse_key": "r"},
    }
    if not las_can_exit_graph(ok, "s1", {"s1"}):
        bad.append("等价兄弟场景应允许提前交付")
    return bad


if __name__ == "__main__":
    bad = test_correct() + test_graph() + test_cache_key() + test_las()
    if bad:
        print("FAIL:", bad)
        sys.exit(1)
    print("PASS: 判分 10 + 图校验 5 + 缓存键 3 + LAS 语义 6 共 24 个用例全部通过")
