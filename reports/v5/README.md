# v5 报告说明（v4 的原地修订）

## 版本

- 报告正文：`DAGRelay_评估报告_v5.docx`
- 基线：v4（已认可）。**章节、表格编号与 4 张图保持 v4 原样**；v5 不新增小节、不设附录，
  所有新证据与勘误都**写进原有段落和表格**。
- 代码版本：main @ a7258d3

## 融入位置（无“补充”字样）

| 原位置 | 融入内容 |
|---|---|
| 1.1 测试平台 | 补代码版本与已修复缺陷说明 |
| 1.3 负载表 | 并入 knob60、wf200、wf200+共享前缀三行 |
| 2.1 结果分析 | 并入 knob60 的 DAG 形状（3 步 / 3.00 调用）与跨题共享事实 |
| 3.1 结果分析 | 并入高前缀共享实验（Least / Preble 护栏关 / Preble+护栏 × 8-16-32 req/s）及表格 |
| 4.1 结果分析 | 并入“整题缓存 vs 步骤缓存”的直接证据（knob60 与 dup_g05） |
| 6.1 结果分析 | 改写准确率表述：旧语义 52.0% / 新语义 60.0%（=关闭 LAS）；给 50 题配对表 |
| 8 结论 | (4) 改写、(5) 补边界说明，新增 (6)(7) 两条 |

## 数据文件（复算用）

- `matrix_knob_wf200.csv`：A–E × knob60/wf200 × 8/16/32 req/s（30 次）
- `matrix_dup_g05.csv`：A–E × dup_g05 @12 req/s（5 次）
- `prefix_share.csv`：C/D/E × wf200+5KB 共享前缀 × 8/16/32 req/s（9 次）
- `matrix_summary.md`：主矩阵与 dup 负载汇总（`tests/gpu/summarize_matrix.py` 生成）
- `las_quality.md`：LAS 关闭 / 旧语义 / 新语义的 50 题配对

## 复现

```bash
bash tests/cpu/run_all.sh
bash tests/gpu/run_matrix.sh
bash tests/gpu/run_dup_matrix.sh
bash tests/gpu/run_prefix_matrix.sh
bash tests/gpu/run_las_quality.sh 50
python tests/gpu/summarize_matrix.py <csv...>
```

原始逐轮日志与 wf.json 保留在实验机（`e2e/`、`e2e_matrix/`、`e2e_lasq/`），未入库。
