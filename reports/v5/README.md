# v5 实验数据（汇总，原始日志留在实验机）

## 运行配置

- 机器：2×H100 80GB，4 × vLLM 实例（Llama-3-8B-Instruct，FP8，max-num-seqs=8）
- 前端：HTTP 直连派发器（`CERES_TRANSPORT=direct`），静态 DAG（`CERES_WF_PLAN_MODE=static`），LAS 关闭（除 LAS 质量实验）
- 组别：
  - A 无答案缓存 + Least
  - B 整题精确缓存 + Least（`CERES_WHOLE_CACHE=1`）
  - C 步骤精确缓存 + Least
  - D 步骤精确缓存 + 同栈 Preble（`PREBLE_FEED_HITS=0`、`PREBLE_GUARD=0`）
  - E 步骤精确缓存 + 同栈 Preble（`PREBLE_FEED_HITS=1`、`PREBLE_GUARD=1`）
- 负载：
  - knob60：120 条 / 118 独立整题 / 360 步 / 208 种子问题 / **跨题共享子问题 57 个**
  - wf200：200 条 / 200 独立整题 / 0 跨题共享（混合 1/2/4 步 DAG 对照）
  - dup_g05：24 条 / 12 独立整题（整题重复 50%），参考答案为空，只用于延迟/调用数对比
- 速率：knob60/wf200 各 8 / 16 / 32 req/s；dup_g05 12 req/s
- 指标：`mean/p90/p99` 为请求端到端（计划到达→完成）；`calls/req` 为逻辑执行步数；
  `cache_hits` 为 L1 步骤命中；`attempts` 为真实模型请求数；`whole_hits` 为整题缓存命中；
  `attain` 为 SLO 达标率（分母=全部发出请求）

## 文件

- `matrix_knob_wf200.csv`：主矩阵 30 次运行（A–E × 2 负载 × 3 速率）
- `matrix_dup_g05.csv`：受控重复负载补充 5 次（A–E @12 req/s）
- `matrix_summary.md`：`tests/gpu/summarize_matrix.py` 生成的汇总与关键对比
- `las_quality.md`：LAS 关闭 / 旧语义 / 新语义的逐题配对结果
