# DAGRelay

DAGRelay 面向共享大模型的智能体工作流。工作流执行器按依赖关系选择就绪步骤，并在冗余分支检测之前用运行时计算指纹识别重复求解分支。L1 步骤级答案缓存按同一计算指纹复用历史输出；显式要求独立采样的步骤不参与共享。其余调用进入 L2 前缀感知派发器。派发器根据各实例的历史输入估计可复用前缀，使用本地适配的 Preble 选择器进行初选，再根据在途请求数决定是否改派。取得步骤输出后，提前退出控制器结合工作流结构和输出判定结果，决定跳过哪些步骤以及能否直接交付。

方法与机制对外使用全称：工作流执行器（Workflow Executor）、结构感知提前退出（Structure-Aware Early Exit）、冗余分支检测（Redundant Branch Detection）、提前退出控制器（Early Exit Controller）、L1 步骤级答案缓存（L1 Step-level Answer Cache）、L2 前缀感知派发器（L2 Prefix-aware Dispatcher）、前缀匹配（Prefix Matching）、基于 Preble 的实例选择（Preble-based Selector）、负载感知改派（Load-aware Rerouting）。

运行环境：单机多引擎（2×H100 / 4 个 vLLM 实例），Python 3.12。

---

## 目录结构

```
.
├── run.sh                  唯一入口（自检 / 起引擎 / 冒烟 / 跑实验）
├── env.sh                  环境默认值（路径、端口、并发）
├── preflight.py            开跑前预检
│
├── workflow/               DAG 执行
│   ├── engine.py           工作流执行器：调度步骤、运行时复用判定、查 L1、调模型、写缓存
│   ├── reuse.py            运行时计算指纹、共享策略、语义候选检索与结构化验证
│   ├── inflight.py         在途请求表、步骤耗时估计、关键路径松弛与等待/重算决策
│   ├── structure.py        依赖图与关键路径
│   └── answers.py          答案解析与判分
│
├── dispatch/               请求派发
│   ├── preble_balancer.py  L2 前缀感知派发器（HTTP 服务，默认 :8280）
│   ├── balancer.py         另一套派发器（双哈希候选 + 优先级）
│   ├── orchestrator.py     另一条执行路径（/solve 编排服务）
│   └── preble_boot.py      导入 Preble 前替换 tokenizer
│
├── decide/gate.py          提前退出控制器（输出判定）
├── transport/client.py     到派发器的 HTTP 客户端（唯一出口）
├── memory/store.py         语义缓存（容量与淘汰）
├── core/constants.py       进程内全局状态
│
├── runtime/
│   ├── vllm_api_server.py  引擎 shim：转发 /generate、补指标名、拉起 vLLM
│   └── start_engines.sh    顺序启动 N 个引擎
│
├── Kairos/serving/
│   ├── run_trace.sh        实验驱动：按 trace 发请求并汇总指标
│   ├── frontend.py         前端壳（调用 workflow.engine.main）
│   └── cache_key.py        结构化缓存键
│
├── data/
│   ├── datasets/         实验数据集（JSONL，每题含 steps/deps/answer）
│   └── traces/           到达时间轨迹（CSV，每行一个时间戳）
└── vendor/preble_src/      上游 Preble（Apache-2.0，不改动）
```

---

## 各模块职责

| 模块 | 职责 | 对外接口 |
|---|---|---|
| `workflow.engine` | 工作流执行器：读 DAG、调度就绪步骤、运行时复用判定、查缓存、调模型、汇总结果 | `main()`（命令行入口）；`run_workflow()` |
| `workflow.reuse` | 运行时计算指纹、共享/独立采样策略、语义候选检索（P2）与结构化验证（P2） | `compute_signature()`、`classify_execution()`、`group_ready_equivalents()` |
| `workflow.inflight` | 在途请求共享（single-flight）、步骤耗时 EMA、关键路径松弛与等待/重算决策 | `InFlightTable`、`StepDurationEstimator`、`compute_wait_budget()`、`decide_wait()` |
| `workflow.answers` | 从模型输出抽答案；GSM8K / MBPP 判分 | `extract_answer()`、`correct()` |
| `dispatch.preble_balancer` | L2 前缀感知派发器：前缀匹配 → 基于 Preble 的实例选择 → 负载感知改派 | `POST /generate`、`GET /stats`、`GET /ledger`、`GET /health` |
| `decide.gate` | 提前退出控制器：判断当前步骤输出是否可通过门控、是否可提前交付 | `_passes_early_exit_gate()` |
| `transport.client` | 统一的模型调用出口，向上返回 `(text, dt, meta)` | `ask_direct()` |
| `memory.store` | L1 步骤级答案缓存的容量控制与淘汰 | `_lts_enforce_capacity()` |
| `runtime.vllm_api_server` | 每个引擎一个 shim，负责转发与统计 | `POST /generate`、`GET /metrics`、`GET /stats` |
| `Kairos/serving/run_trace` | 按时间戳发请求、采指标、写 `summary.txt` | `bash run_trace.sh` |

---

## 一次请求的流程

```
trace 到达
   │
   ▼
工作流执行器  ── 选出依赖已满足的步骤，拼 prompt
   │
   ├─ 冗余分支检测 ──▶ L1 步骤级答案缓存
   │     命中 ──▶ 直接返回步骤输出，请求根本不发给模型
   │
   └─ 未命中
         │
         ▼
   ┌───────────────────────────────────────────────────────────┐
   │ L2 前缀感知派发器（dispatch/preble_balancer.py）           │
   │                                                           │
   │   ① 前缀匹配：算新 prompt 在各引擎历史里的最长公共前缀      │
   │   ② 基于 Preble 的实例选择：领先第二名 ≥32 token 才粘滞     │
   │      （绝对阈值在真实估计下几乎不触发，故只用相对比较）      │
   │   ③ 负载感知改派：目标引擎在飞 ≥8 时改投最闲引擎，并搬账    │
   │                                                           │
   │   目的：让请求落到已持有该前缀 KV 的引擎上，省掉重复 prefill │
   │   （输出仍逐 token 生成，所以 L2 省的是 prefill，不是整条请求）│
   └───────────────────────────┬───────────────────────────────┘
                               │
                               ▼
                    runtime.vllm_api_server（shim: 8210..8213）
                               │
                               ▼
                    vLLM（:9210..9213）→ 生成
                               │
                               ▼
              回写 L1 与派发器的前缀历史
                               │
                               ▼
              汇总步骤结果；提前退出控制器结合结构与输出决定跳过/交付
```

---

## 运行

```bash
export CERES_MODEL=/path/to/Llama-3-8B-Instruct

./run.sh check        # 环境自检（不占 GPU）
./run.sh engines      # 起 4 个引擎（顺序启动）
./run.sh smoke        # 端到端冒烟：10 请求，期望 calls=23 ctok=1472
./run.sh stop         # 停引擎与派发器
```

单次实验：

```bash
PYTHONPATH="$PWD/vendor/preble_src/_stubs:$PWD/vendor/preble_src/preble:$PWD" \
PREBLE_POLICY=custom PREBLE_FEED_HITS=1 \
PREBLE_RUNTIMES="http://127.0.0.1:8210/generate,http://127.0.0.1:8211/generate" \
  python dispatch/preble_balancer.py --port 8280 &

env BASE=8210 N=4 SKIP_ENGINE_START=1 BAL_EXTERNAL=1 BAL_PORT=8280 \
    TAG=my_run MODE=wf DATASET=... TRACE=... REQS=50 CONC=8 \
    bash Kairos/serving/run_trace.sh
```

结果落在 `e2e/<TAG>_<HHMM>/`：`wf.json`（每请求一条）、`summary.txt`（汇总）、`frontend.log`。

---

## 运行时可视化

系统内置一个可选的运行时视图：执行过程中把每个请求的 DAG、每步的缓存命中、
结构感知提前退出、以及实际派发到的引擎写成事件流（JSONL），浏览器端实时渲染。

```
┌ 服务端（实验机）                       ┌ 浏览器（本机）
│ workflow/engine.py ──viz/emitter.py──▶ │ http://127.0.0.1:8899
│        事件流 /tmp/ceres_viz.ndjson     │   · DAG 逐节点着色
│                                        │   · 命中 / 跳过 / 引擎标签
└ 本机运行 viz/server.py ──────SSH轮询───┘   · 逐引擎派发分布
```

启用方式（默认关闭，不影响实验）：

一键启动（Windows，需在本机配置 `viz/.viz_env`：host / port / user / pw / cc / remote_root）：

```powershell
.\viz\start.ps1 -Demo     # 起视图 + 跑一轮演示负载（页面立即有数据流动）
.\viz\start.ps1 -Loop     # 循环跑演示（Ctrl+C 停止）
.\viz\start.ps1 -Stop     # 停本地视图服务
```

服务常驻（推荐）：把 `viz/start_viz.vbs` 放进「启动」文件夹，它会拉起
`viz/watchdog.ps1`——每 4 秒检查一次，页面打不开就自动重启服务。
页面右下角有**运行日志抽屉**：按钮动作、远端每一步、失败原因都会逐行显示。

页面上半部分是**系统数据流**（到达 → 工作流执行器 → L1 步骤级答案缓存 →
L2 前缀感知派发器 → 引擎 → 交付，旁路 提前退出控制器），
下半部分是**逐请求 DAG**（命中/引擎/跳过逐节点着色）。

手动方式：

```bash
# 1) 实验时加 CERES_VIZ=1
CERES_VIZ=1 CERES_VIZ_FILE=/tmp/ceres_viz.ndjson ... bash Kairos/serving/run_trace.sh

# 2) 在本地启动视图服务（连接参数全部由环境变量提供）
export CERES_VIZ_HOST=<实验机地址> CERES_VIZ_PORT=<SSH 端口>
export CERES_VIZ_USER=<用户名> CERES_VIZ_PW=<密码>
python viz/server.py
# 3) 浏览器打开 http://127.0.0.1:8899
```

事件类型：`req_start`（DAG 结构）、`step_start`、`dispatch`（引擎 + 耗时）、
`las_exit`（记录跳过的步骤）、`las_judge`（记录候选输出的门控结果）、
`req_end`（总耗时 / 调用数 / 命中数）。

---

## 运行时复用与共享策略（P0/P1/P2）

**P0 运行时复用前提前置、判定统一。** 每轮选出 `ready` 步骤后，执行器在冗余分支检测之前就为每个就绪步骤生成有效 prompt、配置指纹与运行时计算指纹（`workflow/reuse.py::compute_signature`）：
`kind` + 有效 prompt（`own_prompt`，或 `base_q + 依赖上下文 + suffix`）的 SHA-256 + 真正进入有效输入的依赖输出摘要 + 模型配置（模型指纹、生成预算、`max_tokens`、停止方式、温度）。
冗余分支检测、跳过集合与单步整图判定共用同一个等价函数 `are_steps_equivalent`（`equiv_key` + 共享策略），不再依赖数据集预填的 `reuse_key`，也不再依赖 suffix 中是否出现 `again` 之类的关键词。L1 命中与写回也使用同一运行时计算指纹；无预标注的数据集同样能自动发现并复用重复步骤。

**P1 自动计算指纹与独立采样区分。** 步骤可选声明共享策略（优先级从高到低）：
- `independent: true` / `shareable: false` / `execution: "independent"`（或 `sampling: "independent"`）→ 独立生成：不参与等价合并、不跳过、不读写 L1 全答案缓存；
- `shareable: true` / `execution: "shareable"` → 显式允许共享；
- 未声明时：若步骤的直接后继是 `vote`（多数票/投票需要独立候选），默认判为独立生成；其余相同计算指纹的重复步骤默认可共享。
运行时指纹把温度等模型配置纳入键；默认 `CERES_WF_TEMP=0.0`，独立采样实验可设 `CERES_WF_TEMP=0.7` 并用 `CERES_WF_VOTE=1` 做多数票汇总。

**P2 语义候选检索 + 结构化验证（默认关闭，`CERES_REUSE_SEMANTIC=1` 开启）。** 对尚不在同一指纹组、kind 相同且都可共享的 ready 步骤，先用轻量候选打分 `semantic_similarity`（词集合、字符 3-gram、数字与运算符重叠；不依赖额外模型）召回候选，再由 `verify_structured_equivalence` 做严格验证：
- 简单二元算术任务解析为规范化算式（`+`/`*` 按交换律排序操作数，`-`/`/` 保序），规范结构完全相同才通过；
- 其它任务只接受去指令壳后规范化文本完全一致的格式差异；
- 其余（包括措辞不同的一般自然语言、近似但操作数/算子不同的任务）一律拒绝，不凭相似度直接复用完整答案。
`CERES_REUSE_SEMANTIC_MODE=candidate_only` 仅用于误识别消融实验（跳过验证器），不是默认行为。

---

## 在途请求共享与关键路径松弛感知（默认关闭，`CERES_INFLIGHT=1` 开启）

L1 只复用已完成结果。并发到达、计算指纹相同的可共享步骤可进一步共享在途调用：

- **在途表**：`workflow/inflight.py::InFlightTable` 按运行时计算指纹索引，进程内线程安全。第一个登记并真正调用模型的步骤是 leader；之后同指纹、可共享的并发步骤是 follower。显式 `independent` 步骤既不注册也不加入。
- **负载感知耗时估计**：`ActiveCallTracker`/`REQUESTS` 分别维护本进程当前真实模型调用数与活跃工作流请求数；并发需求 `A = max(在飞模型调用数含本次, 活跃请求数)`。每个 `kind` 维护归一化基准耗时 EMA `base_ema`，预计服务时间 `R_est(kind, A) = base_ema(kind) × F(A)`，`F(A) = 1 + β·max(0, A−1)/cap`（默认 `β=2.0`、`cap=32`=4 引擎 × max-num-seqs 8）。每次实际调用的观测 `dt` 以发起时并发因子归一化后再更新 `base_ema`（`base_sample = dt / F(A_obs)`）；因此高并发时预计重算耗时随批处理/排队增大，低负载时退回单请求估计。支持 `CERES_INFLIGHT_LOAD_BETA`、`CERES_INFLIGHT_BATCH_CAP`、`CERES_INFLIGHT_EMA_ALPHA`、`CERES_INFLIGHT_EST_<KIND>` 调整/覆盖基准。
- **等待/重算决策**：
  对 follower：`W = estimate_remaining(leader)`（未超期按 `est_dur - elapsed`；已超期按 `elapsed` 保守估计），`R = R_est(kind, A)` 为当前并发条件下本步骤重算预期耗时。
  由 DAG 计算关键路径松弛：`slack = max(0, M - (R + D))`，其中 `D` 是本步骤下游关键路径，`M` 是其余未完成且不依赖本步骤的分支最长路径。等待预算 `B = R + slack`：
  - `W <= R`：等待更快或持平，等待并共享；
  - `R < W <= B`：等待会多花时间，但被其他并行分支的松弛吸收，不影响预测的工作流完成时间；等待并共享以省一次调用；
  - `W > B`：立即重算，不拖长关键路径。
- **超时与失败回退**：follower 等待有硬超时 `B`；leader 抛错、返回空文本时唤醒等待者并回退为自行重算，不会无限等待或返回坏结果。leader 发起调用后不等待其他条目，等待图无环。
- **可观测与消融**：结果行 `reuse` 计数包含 `inflight_leader`、`inflight_joined`、`inflight_shared`、`inflight_avoided_calls`、`inflight_shared_by_slack`、`inflight_recompute_decision`、`inflight_wait_timeout`、`inflight_recompute_fallback`、`inflight_wait_ms` 等。`CERES_INFLIGHT_POLICY=always_wait` 用于“盲目等待”消融对照，`slack` 为默认决策策略。默认 `CERES_INFLIGHT=0`，不改变既有行为。

---

## 主要配置项

| 变量 | 默认 | 作用 |
|---|---|---|
| `CERES_MODEL` | — | 模型权重目录 |
| `PREBLE_POLICY` | `custom` | 派发策略：`custom`/`least`/`round_robin`/`fcfs`/`topo` |
| `PREBLE_ROUTE` | `rank` | 选机判据：`rank`（序数）/ `abs`（绝对阈值） |
| `PREBLE_RANK_MARGIN` | `32` | 序数判据的领先幅度（token） |
| `PREBLE_GUARD_CAP` | `8` | 单引擎在飞上限，超过则负载感知改派 |
| `CERES_WF_CACHE` | `1` | L1 步骤级答案缓存开关 |
| `CERES_WF_PLAN_MODE` | `basic` | 工作流规划模式：`basic` 用数据集 DAG；`dynamic` 允许模型重写 DAG |
| `CERES_LAS_EXIT` | `1` | 结构感知提前退出开关；`0` 关闭 |
| `CERES_LAS_THETA` | `0.0` | 提前退出阈值 |
| `CERES_REUSE_SIG` | `1` | 运行时计算指纹驱动的自动冗余检测与 L1 键（`0` 为旧键/显式键兼容路径） |
| `CERES_INFLIGHT` | `0` | 在途请求共享开关（`1` 开启；默认关闭以保留原行为） |
| `CERES_INFLIGHT_POLICY` | `slack` | 等待/重算策略：`slack` 关键路径松弛感知；`always_wait` 仅供消融 |
| `CERES_INFLIGHT_EST_<KIND>` | — | 覆盖某类步骤的耗时估计（如 `CERES_INFLIGHT_EST_SOLVE=0.75`）；未设置时由在线 EMA/默认值给出 |
| `CERES_INFLIGHT_EMA_ALPHA` | `0.3` | 步骤耗时 EMA 的更新系数（对归一化后的基准耗时更新） |
| `CERES_INFLIGHT_LOAD_BETA` | `2.0` | 并发负载因子斜率：`F(A)=1+β·max(0,A−1)/cap` |
| `CERES_INFLIGHT_BATCH_CAP` | `32` | 批处理容量上限（默认 4 引擎 × max-num-seqs 8） |
| `CERES_INFLIGHT_MAX_WAIT` | `30` | `always_wait` 消融模式的最长等待秒数 |
| `CERES_REUSE_SEMANTIC` | `0` | P2 语义候选检索 + 结构化验证开关 |
| `CERES_REUSE_SEMANTIC_MODE` | `verify` | `verify` 执行结构化验证；`candidate_only` 仅供消融 |
| `CERES_REUSE_SIM_THRESHOLD` | `0.35` | P2 候选召回相似度阈值 |
| `CERES_WF_TEMP` | `0.0` | 工作流步骤生成温度（计入运行时计算指纹；独立采样实验用） |
| `CERES_TRANSPORT` | `direct` | 到派发器的通路 |

完整清单见 `env.sh` 与各模块源码。

---

## 实现来源

- **Preble**：前缀匹配、实例选择与派发接口来自 [Preble 论文](https://arxiv.org/abs/2407.00023)
  与[上游代码](https://github.com/WukLab/preble)。本仓库在 `dispatch/preble_balancer.py`
  中做本地适配：历史前缀估计、基于 Preble 的实例选择、负载感知改派分列实现；
  `vendor/preble_src/` 为冻结上游，未改动。
- **DyFlow**：工作流执行器的设计参考 DyFlow 的工作流拆解与执行器结构；
  本仓库的 `workflow/` 为本地实现，DyFlow 的原始模板、记号与算子出处保留原名。
- **LAS**：结构感知提前退出参考 LAS 的阶段路由设计；本仓库的
  `decide/gate.py` 与 `workflow/engine.py` 在此基础上实现冗余分支检测与提前退出控制器。
  调度语境中出现的 `LAS_ATTAINED` 等是 Least Attained Service 术语，与此处的提前退出机制无关。
