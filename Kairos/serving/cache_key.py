"""LTS 缓存键：把"整段 prompt 字符串"换成结构化键。

设计要点
--------
* L1（归一化）：折叠空白、统一大小写、去标点 —— 只消除"表面差异"，不改变语义。
* L2（结构化）：键里显式包含影响答案的上下文
    - expert / fmt：不同专家或不同作答格式，答案可能不同，必须区分；
    - step kind + step id：同一步骤位置才可复用；
    - 上游依赖的**最终答案**（而不是完整推理文本）：
      两次运行即使推理措辞不同，只要中间结论一致，就可以复用。
* 默认行为保持不变：mode="prompt" 时完全等价于原来的 `_WF_CACHE[prompt]`。
"""
import hashlib
import re

_WS = re.compile(r"[\s\u3000]+")
_PUNCT = re.compile(r"[^\w\u4e00-\u9fff ]")
_NUM = re.compile(r"-?\d+(?:\.\d+)?")


def norm_text(s):
    """L1：小写 → 标点视为分隔符 → 折叠空白（顺序不能换）。"""
    s = str(s or "").lower()
    s = _PUNCT.sub(" ", s)
    s = _WS.sub(" ", s)
    return s.strip()


def answer_norm(s):
    """把答案压成可比较形式：数字 / 选项字母 / 文本。"""
    raw = str(s or "").strip()
    if "####" in raw:
        raw = raw.split("####")[-1].strip()
    m = re.fullmatch(r"\(?([A-Da-d])\)?[\.\)]?", raw.strip())
    if m:
        return "choice:" + m.group(1).upper()
    nums = _NUM.findall(raw)
    if nums:
        try:
            v = float(nums[-1].replace(",", ""))
            return "num:" + (str(int(v)) if v == int(v) else str(v))
        except ValueError:
            pass
    return "text:" + norm_text(raw)[:60]


def make_key(mode="prompt", *, prompt="", question="", expert="", fmt="",
             kind="", step_id="", dep_answers=()):
    """返回缓存键。mode="prompt" 保持旧行为；"struct" 用结构化键。"""
    if mode != "struct":
        return prompt
    parts = [
        "k|v2",
        f"kind={kind}",
        f"sid={step_id}",
        f"exp={norm_text(expert)}",
        f"fmt={norm_text(fmt)}",
        f"q={norm_text(question)}",
        "deps=" + "|".join(answer_norm(x) for x in dep_answers),
        # P0：有效模型输入（含步骤指令/后缀、上游文本）必须进键，
        # 否则"同一题、不同步骤指令"会错误复用。
        "p=" + hashlib.sha1(str(prompt or "").encode("utf-8", "ignore")).hexdigest()[:20],
        # 原始题面指纹：norm_text 会去掉 +-*/ 等符号，必须另存原串哈希
        "qh=" + hashlib.sha1(str(question or "").encode("utf-8", "ignore")).hexdigest()[:12],
    ]
    blob = "\x1f".join(parts)
    # 长题面用哈希，避免键过长；保留简短前缀便于排查
    return hashlib.md5(blob.encode("utf-8")).hexdigest() + "|" + norm_text(question)[:60]
