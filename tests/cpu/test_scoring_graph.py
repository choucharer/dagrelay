# -*- coding: utf-8 -*-
"""CPU 回归测试：答案判分 + 工作流图校验 + 缓存键隔离（不依赖 GPU/网络）。

运行：
    PYTHONPATH=.:Kairos/serving python tests/cpu/test_scoring_graph.py
"""
import sys

sys.path.insert(0, ".")
sys.path.insert(0, "Kairos/serving")

from workflow.answers import correct          # noqa: E402
from workflow.engine import validate_workflow  # noqa: E402
from cache_key import make_key                 # noqa: E402


def test_correct():
    cases = [
        ("1/2", "1/3", False),   # 关键回归：曾因取首个数字被判对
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
    b = make_key(prompt="P", question="Compute 8-3", **kw)      # 运算符变化必须分开
    c = make_key(prompt="P", question="Compute 8+3", **kw)
    d = make_key(prompt="P2", question="Compute 8+3", **kw)     # 指令变化必须分开
    bad = []
    if a == b:
        bad.append(("8+3/8-3 撞键", a, b))
    if a != c:
        bad.append(("同输入未命中", a, c))
    if a == d:
        bad.append(("不同指令撞键", a, d))
    return bad


if __name__ == "__main__":
    bad = test_correct() + test_graph() + test_cache_key()
    if bad:
        print("FAIL:", bad)
        sys.exit(1)
    print("PASS: 判分 10 + 图校验 5 + 缓存键 3 共 18 个用例全部通过")
