# -*- coding: utf-8 -*-
"""运行时复用：计算签名（P0/P1）与语义候选检索 + 结构化验证（P2）。

设计要点
--------
* 运行时签名只依赖“实际会送给模型的东西”：
  kind、有效 prompt（own_prompt 或 base_q+依赖上下文+suffix）、
  实际用到的依赖输出摘要、模型/预算/停止方式/温度等配置。
  不依赖数据集是否预填 reuse_key，也不依赖 suffix 里是否出现 "again" 之类的关键词。
* 共享策略（P1）：显式 ``execution`` / ``shareable`` / ``independent`` 字段优先；
  未声明时，若某步骤的直接后继是 ``vote``（需要独立样本）则视为独立生成；
  其余重复计算默认可共享。
* 语义复用（P2，默认关闭）：只在 ready 步骤之间做候选检索
  （轻量词/字符 n-gram + 数字重叠相似度，不依赖额外模型），
  候选再经结构化验证器确认：
    - 可解析的简单算术任务：比较规范化后的算子/操作数（+、* 交换律归一）；
    - 其它任务：只接受去指令壳后规范化文本完全一致的格式差异；
    - 其余一律拒绝，绝不凭相似度直接复用完整答案。
  ``CERES_REUSE_SEMANTIC_MODE=candidate_only`` 仅用于误识别消融实验。
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import unicodedata

_INDEP_WORDS = {
    "independent", "independent_sampling", "sample", "sampling",
    "fresh", "private", "non_shareable", "nonshareable", "exclusive",
}
_SHARE_WORDS = {"shareable", "shared", "reuse", "reusable", "dedup", "cacheable"}


def compute_signature(kind, prompt, deps=(), model_cfg=None):
    """运行时计算签名（P1）。

    deps: [(dep_sid, output_sha256), ...]，只包含真正进入有效 prompt 的依赖。
    model_cfg: 影响生成结果的配置（模型指纹、预算、停止方式、温度等）。
    """
    payload = {
        "v": 2,
        "kind": str(kind or ""),
        "prompt_sha256": hashlib.sha256(str(prompt or "").encode("utf-8", "ignore")).hexdigest(),
        "prompt_len": len(str(prompt or "")),
        "deps": [[str(d), str(h)] for d, h in (deps or [])],
        "model_cfg": model_cfg or {},
    }
    blob = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def static_recipe_signature(sp):
    """无运行期上下文时的静态配方（仅兼容旧 API / 单元测试）。

    与运行期签名不同，这里不知道 base_q 与依赖输出，只能比较模板结构；
    刻意不读取数据集预填的 reuse_key（P0：去除对预标注键的依赖）。
    """
    sp = sp or {}
    own = sp.get("own_prompt")
    if own:
        basis = ["own", str(own)]
    else:
        basis = ["tpl", tuple(str(d) for d in (sp.get("deps") or [])),
                 str(sp.get("suffix") or "")]
    return json.dumps({"kind": str(sp.get("kind") or ""), "basis": basis},
                      ensure_ascii=False, sort_keys=True)


def _has_vote_consumer(sid, steps):
    for x in (steps or {}).values():
        if sid in (x.get("deps") or []) and str(x.get("kind") or "").lower() == "vote":
            return True
    return False


def classify_execution(sp, steps):
    """P1：返回 'shareable' 或 'independent'。

    优先读取步骤字段：execution / shareable / independent / sampling。
    未声明时：直接后继含 vote（多数票需要独立样本）→ independent；否则 shareable。
    """
    sp = sp or {}
    execution = str(sp.get("execution") or sp.get("sampling") or "").strip().lower()
    if sp.get("independent") is True or sp.get("shareable") is False:
        return "independent"
    if sp.get("shareable") is True:
        return "shareable"
    if execution in _INDEP_WORDS:
        return "independent"
    if execution in _SHARE_WORDS:
        return "shareable"
    sid = sp.get("sid")
    if sid and _has_vote_consumer(sid, steps):
        return "independent"
    return "shareable"


# ---------------------------------------------------------------------------
# P2：语义候选检索 + 结构化验证
# ---------------------------------------------------------------------------
_INSTR_SPLIT = re.compile(
    r"\n\s*(?:end with|solution:|answer:|give only|respond with|output only|"
    r"return only|format:|final answer:)", re.I)
_NUM = r"-?\d+(?:\.\d+)?"
_OP_CANON = {
    "*": "*", "times": "*", "multiplied by": "*", "multiply by": "*", "multiply": "*",
    "product of": "*",
    "+": "+", "plus": "+", "added to": "+", "add": "+", "sum of": "+",
    "-": "-", "minus": "-", "subtract": "-", "subtracted from": "-", "difference of": "-",
    "/": "/", "divided by": "/", "divide by": "/", "divide": "/", "quotient of": "/",
}
_OP_ALT = "|".join(re.escape(k) for k in sorted(_OP_CANON, key=len, reverse=True))
_OP_PAT = re.compile(
    r"(?P<a>" + _NUM + r")\s*(?P<op>" + _OP_ALT + r"|×|✕|÷|\+|-|\*|/)\s*(?P<b>" + _NUM + r")",
    re.I)
_WORD_OP_PAT = re.compile(
    r"\b(?:calculate\s+|compute\s+|evaluate\s+|what\s+is\s+|what's\s+)?"
    r"(?:(?P<kind>sum|product|difference|quotient)\s+of\s+(?P<a>" + _NUM + r")\s+and\s+(?P<b>" + _NUM + r")"
    r"|(?P<verb>add|multiply|divide|subtract)\s+(?P<va>" + _NUM + r")\s+"
    r"(?P<prep>and|to|by|from)\s+(?P<vb>" + _NUM + r"))", re.I)
_NUM_PAT = re.compile(_NUM)


def _strip_instructions(prompt):
    s = unicodedata.normalize("NFKC", str(prompt or ""))
    s = _INSTR_SPLIT.split(s)[0]
    return s.strip()


def _canon_num(tok):
    try:
        v = float(str(tok).replace(",", ""))
    except Exception:
        return str(tok)
    if v == int(v):
        return str(int(v))
    return ("%g" % v)


def _op_symbol(op, prefix=""):
    o = str(op or "").strip().lower()
    if o in ("×", "✕"):
        o = "*"
    if o == "÷":
        o = "/"
    if o in _OP_CANON:
        return _OP_CANON[o]
    if prefix == "subtract" and o in ("from",):
        return "-"
    return o


def _arith_core(prompt):
    """尝试把简单二元算术任务解析成规范结构；失败返回 None（保守）。"""
    s = _strip_instructions(prompt)
    if not s:
        return None
    s2 = unicodedata.normalize("NFKC", s)
    s2 = s2.replace("×", "*").replace("✕", "*").replace("÷", "/").replace("−", "-").replace("–", "-")
    spans = []
    found = []
    # 词序型：sum/product/difference/quotient of A and B；add/multiply/divide/subtract A prep B
    for m in _WORD_OP_PAT.finditer(s2):
        if m.group("kind"):
            k = m.group("kind").lower()
            op = {"sum": "+", "product": "*", "difference": "-", "quotient": "/"}[k]
            a, b = m.group("a"), m.group("b")
            spans.append((m.start("a"), m.end("a")))
            spans.append((m.start("b"), m.end("b")))
            found.append((op, a, b))
        else:
            v = m.group("verb").lower()
            prep = m.group("prep").lower()
            va, vb = m.group("va"), m.group("vb")
            spans.append((m.start("va"), m.end("va")))
            spans.append((m.start("vb"), m.end("vb")))
            if v == "add":
                found.append(("+", va, vb))
            elif v == "multiply":
                found.append(("*", va, vb))
            elif v == "divide":
                if prep == "by":
                    found.append(("/", va, vb))
            elif v == "subtract":
                if prep == "from":
                    found.append(("-", vb, va))
                else:
                    found.append(("-", va, vb))
    # 符号/词缀型：A times B、A plus B 等
    _tok_pat = re.compile(
        r"(?P<a>" + _NUM + r")\s*(?P<op>multiplied\s+by|divided\s+by|multiply\s+by|"
        r"subtracted\s+from|plus|minus|times|divide\s+by|add|\*|/|\+|-)\s*(?P<b>" + _NUM + r")",
        re.I)
    for m in _tok_pat.finditer(s2):
        a_span = (m.start("a"), m.end("a"))
        b_span = (m.start("b"), m.end("b"))
        if any(not (a_span[1] <= x0 or a_span[0] >= x1) for x0, x1 in spans):
            continue
        op_raw = re.sub(r"\s+", " ", m.group("op").lower())
        if op_raw == "subtracted from":
            spans.extend([a_span, b_span]); found.append(("-", m.group("b"), m.group("a")))
        else:
            op = _op_symbol(op_raw)
            if op not in ("+", "-", "*", "/"):
                continue
            spans.extend([a_span, b_span]); found.append((op, m.group("a"), m.group("b")))
    # 统一检查：文本里所有数字都必须属于匹配到的算式；多个不同算式则放弃
    all_nums = [(m.start(), m.end()) for m in _NUM_PAT.finditer(s2)]
    for start, end in all_nums:
        if any(start >= s0 and end <= s1 for s0, s1 in spans):
            continue
        # 说明文本里的数字（如 "one line" 无数字；若有孤立数字则保守放弃）
        return None
    uniq = []
    for op, a, b in found:
        na, nb = _canon_num(a), _canon_num(b)
        if op in ("+", "*") and float(na) > float(nb):
            na, nb = nb, na
        key = (op, na, nb)
        if key not in uniq:
            uniq.append(key)
    if len(uniq) == 1:
        return uniq[0]
    return None


def _norm_core(prompt):
    s = _strip_instructions(prompt).lower()
    s = re.sub(r"[\s\u3000]+", " ", s).strip()
    return s


def _tokens_for_sim(text):
    s = unicodedata.normalize("NFKC", str(text or "")).lower()
    s = s.replace("×", "*").replace("✕", "*").replace("÷", "/")
    words = re.findall(r"[a-z]+", s)
    nums = re.findall(_NUM, s)
    ops = re.findall(r"[*+/=-]", s)
    return words, nums, ops


def semantic_similarity(a, b):
    """轻量候选检索分数（0~1）：词集合 Jaccard + 字符 3-gram + 数字重叠。

    仅用于召回候选；是否可复用必须经 verify_structured_equivalence。
    """
    sa, sb = _strip_instructions(a), _strip_instructions(b)
    wa, na, oa = _tokens_for_sim(sa)
    wb, nb, ob = _tokens_for_sim(sb)
    if not (wa or na) or not (wb or nb):
        return 0.0
    sa_set, sb_set = set(wa), set(wb)
    word_j = len(sa_set & sb_set) / max(1, len(sa_set | sb_set))
    ca = re.sub(r"\s+", "", re.sub(r"[^0-9a-z]+", " ", sa.lower()))
    cb = re.sub(r"\s+", "", re.sub(r"[^0-9a-z]+", " ", sb.lower()))
    ga = {ca[i:i + 3] for i in range(max(0, len(ca) - 2))}
    gb = {cb[i:i + 3] for i in range(max(0, len(cb) - 2))}
    char_j = len(ga & gb) / max(1, len(ga | gb))
    nas, nbs = set(na), set(nb)
    num_j = len(nas & nbs) / max(1, len(nas | nbs)) if (nas or nbs) else 0.0
    ops = 0.0
    if oa or ob:
        ops = len(set(oa) & set(ob)) / max(1, len(set(oa) | set(ob)))
    score = 0.30 * word_j + 0.35 * char_j + 0.25 * num_j + 0.10 * ops
    # 算术结构相同（如 "25 × 4" 与 "What is 4 times 25?"）在改写间词面重合很低，
    # 但它们是明确的候选；候选分数给下限，最终仍由 verify_structured_equivalence 确认。
    ca, cb = _arith_core(a), _arith_core(b)
    if ca is not None and cb is not None and ca == cb:
        score = max(score, 0.5)
    return score


def verify_structured_equivalence(prompt_a, prompt_b):
    """P2 结构化验证：返回 (equivalent, reason, canonical)。"""
    ca, cb = _arith_core(prompt_a), _arith_core(prompt_b)
    if ca is not None or cb is not None:
        if ca is not None and cb is not None and ca == cb:
            return True, "arith", ca
        return False, "arith_mismatch", (ca, cb)
    na, nb = _norm_core(prompt_a), _norm_core(prompt_b)
    if na and na == nb:
        return True, "normalized_text", na
    return False, "unstructured_or_paraphrase", None


def group_ready_equivalents(ready, infos, semantic=False, mode="verify", threshold=0.35):
    """为一轮 ready 步骤设置 equiv_key 并统计复用决策。

    - 精确签名相同且全部 shareable 的组保留同键；
    - 同签名但含 independent 的组不合并，计入 indep_blocked；
    - semantic=True 时，对尚未同组、同 kind 且都 shareable 的步骤做候选检索 + 验证。
    """
    stats = {"exact_groups": 0, "dup_pairs": 0, "indep_blocked": 0,
             "sem_candidates": 0, "sem_verified": 0, "sem_rejected": 0}
    for sid in ready:
        infos[sid]["equiv_key"] = infos[sid].get("sig") or ""
    sig_groups = {}
    for sid in ready:
        sig_groups.setdefault(infos[sid]["equiv_key"], []).append(sid)
    for sig, members in sig_groups.items():
        if not sig or len(members) < 2:
            continue
        share = [x for x in members if infos[x].get("shareable")]
        indep = [x for x in members if not infos[x].get("shareable")]
        if indep:
            stats["indep_blocked"] += 1
        if len(share) >= 2:
            stats["exact_groups"] += 1
            stats["dup_pairs"] += len(share) - 1
    if not semantic:
        return stats
    n = len(ready)
    for i in range(n):
        for j in range(i + 1, n):
            a, b = ready[i], ready[j]
            ia, ib = infos[a], infos[b]
            if not (ia.get("shareable") and ib.get("shareable")):
                continue
            if ia.get("kind") != ib.get("kind"):
                continue
            if ia["equiv_key"] == ib["equiv_key"]:
                continue
            sim = semantic_similarity(ia["prompt"], ib["prompt"])
            if sim < threshold:
                continue
            stats["sem_candidates"] += 1
            if str(mode).lower() == "candidate_only":
                ok, reason, canon = True, "candidate_only", sim
            else:
                ok, reason, canon = verify_structured_equivalence(ia["prompt"], ib["prompt"])
            if ok:
                stats["sem_verified"] += 1
                old = ib["equiv_key"]
                tgt = ia["equiv_key"] or a
                for x in ready:
                    if infos[x]["equiv_key"] == old:
                        infos[x]["equiv_key"] = tgt
            else:
                stats["sem_rejected"] += 1
    return stats


__all__ = ["compute_signature", "static_recipe_signature", "classify_execution",
           "semantic_similarity", "verify_structured_equivalence",
           "group_ready_equivalents"]
