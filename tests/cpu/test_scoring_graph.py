# -*- coding: utf-8 -*-
"""CPU 回归测试：答案判分 + 工作流图校验（不依赖 GPU/网络）。

运行：
    PYTHONPATH=. PYTHONPATH=$PWD:$PWD/Kairos/serving python tests/cpu/test_scoring_graph.py
"""
import sys

sys.path.insert(0, ".")
sys.path.insert(0, "Kairos/serving")

from workflow.answers import correct          # noqa: E402
from workflow.engine import validate_workflow  # noqa: E402


def test_correct():
    cases = [
        ("1/2", "1/3", False),   # 关键回归：曾因取首个数字被判对
        ("1/2", "2/4", True),    # 等值分数
        ("0.5", "1/2", True),
        ("7", "7", True),
        ("7", "8", False),
        ("-3", "-3", True),
        ("1,000", "1000", True),
        ("12", "#### 12", True),
        ("12", "#### 72", False),
        ("abc", "abc", True),
    ]
    bad = []
    for pred, gold, exp in cases:
        got = correct(pred, gold)
        if got != exp:
            bad.append((pred, gold, got, exp))
    return bad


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
    bad = []
    for name, steps, exp in cases:
        got = validate_workflow(wf(steps))
        if got != exp:
            bad.append((name, got, exp))
    return bad


if __name__ == "__main__":
    bad = test_correct() + test_graph()
    if bad:
        print("FAIL:", bad)
        sys.exit(1)
    print("PASS: answers.correct 与 validate_workflow 共 15 个用例全部通过")
