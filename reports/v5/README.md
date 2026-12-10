# v5 报告说明（在 v4 基础上小幅修订）

## 版本

- 报告正文：`DAGRelay_评估报告_v5.docx`
- 基线版本：v4（已认可）。**v4 的章节、表格与图保持原样**；v5 仅追加 4 处经实测验证的内容，并在文末给出勘误附录。
- 代码版本：main @ a7258d3

## v5 新增内容

| 位置 | 内容 |
|---|---|
| 1.1 / 1.3 | 补充代码版本与 3 个 v5 负载（knob60、wf200、wf200+共享前缀） |
| 2 | 补充 knob60 的 DAG 形状（3 步 / 3.00 调用） |
| 3.2 | 高前缀共享负载下的派发兜底（C/D/E × 8/16/32 req/s） |
| 4.2 | 跨题共享子问题：整题缓存 vs 步骤缓存的独立贡献 |
| 6.2 | LAS 语义勘误与 50 题质量配对 |
| 8 | 追加结论（6)(7)(8) |
| 附录 A | v4 表格勘误（表 3/4/5/6） |

## 数据文件

- `matrix_knob_wf200.csv`：A–E × knob60/wf200 × 8/16/32 req/s（30 次运行）
- `matrix_dup_g05.csv`：A–E × dup_g05 @12 req/s（5 次，整题重复 50%）
- `prefix_share.csv`：C/D/E × wf200+5KB 共享前缀 × 8/16/32 req/s（9 次）
- `matrix_summary.md`：主矩阵与 dup 负载的汇总（脚本生成）
- `las_quality.md`：LAS 关闭 / 旧语义 / 新语义的 50 题配对
- `figs/`：报告新增图（fig5 前缀共享 p90、fig6 调用数对比）

## 复现

```bash
bash tests/cpu/run_all.sh                       # CPU 回归（全部通过）
bash tests/gpu/run_matrix.sh                    # 主矩阵
bash tests/gpu/run_dup_matrix.sh                # 受控重复
bash tests/gpu/run_prefix_matrix.sh             # 高前缀共享
bash tests/gpu/run_las_quality.sh 50            # LAS 质量配对
python tests/gpu/summarize_matrix.py <csv...>   # 汇总
```

原始逐轮日志与 wf.json 保留在实验机（`e2e/`、`e2e_matrix/`、`e2e_lasq/`），未入库。
