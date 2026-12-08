# DAGRelay

面向智能体工作流的 LLM 服务系统。一次请求执行成一张 DAG，在两级上做复用：
**L1 答案级**（子问题算过就直接返回，不发请求）与 **L2 前缀级**（把请求送到前缀 KV 更可能命中的引擎）。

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
│   ├── engine.py           主循环：调度步骤、查 L1、调模型、写缓存
│   ├── structure.py        依赖图与关键路径
│   └── answers.py          答案解析与判分
│
├── dispatch/               请求派发
│   ├── preble_balancer.py  前缀感知派发器（HTTP 服务，默认 :8280）
│   ├── balancer.py         另一套派发器（双哈希候选 + 优先级）
│   ├── orchestrator.py     另一条执行路径（/solve 编排服务）
│   ├── signature.py        结构签名 s/b/m
│   └── preble_boot.py      导入 Preble 前替换 tokenizer
│
├── decide/gate.py          提前退出判定（LAS）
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
│   ├── cache_key.py        结构化缓存键
│   └── sig.py              签名构造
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
| `workflow.engine` | 读 DAG、调度就绪步骤、查缓存、调模型、汇总结果 | `main()`（命令行入口）；`run_workflow()` |
| `workflow.answers` | 从模型输出抽答案；GSM8K / MBPP 判分 | `extract_answer()`、`correct()` |
| `dispatch.preble_balancer` | 维护每引擎前缀历史，按"前缀覆盖率 + 负载"选引擎，转发到 shim | `POST /generate`、`GET /stats`、`GET /ledger`、`GET /health` |
| `decide.gate` | 判断当前步骤的结果是否可提前交付 | `_las_gate()` |
| `transport.client` | 统一的模型调用出口，向上返回 `(text, dt, meta)` | `ask_direct()` |
| `memory.store` | 语义答案缓存的容量控制与淘汰 | `_lts_enforce_capacity()` |
| `runtime.vllm_api_server` | 每个引擎一个 shim，负责转发与统计 | `POST /generate`、`GET /metrics`、`GET /stats` |
| `Kairos/serving/run_trace` | 按时间戳发请求、采指标、写 `summary.txt` | `bash run_trace.sh` |

---

## 一次请求的流程

```
trace 到达
   │
   ▼
workflow.engine  ── 选出依赖已满足的步骤，拼 prompt
   │
   ├─ L1 答案复用（memory/store.py + workflow/engine.py）
   │     命中 ──▶ 直接返回答案，请求根本不发给模型
   │
   └─ 未命中
         │
         ▼
   ┌───────────────────────────────────────────────────────────┐
   │ L2 前缀感知派发（dispatch/preble_balancer.py）             │
   │                                                           │
   │   ① 前缀覆盖率：算新 prompt 在各引擎历史里的最长公共前缀    │
   │   ② 序数判据：领先第二名 ≥32 token 才粘滞到该引擎           │
   │      （绝对阈值在真实估计下几乎不触发，故只用相对比较）      │
   │   ③ 排队兜底：目标引擎在飞 ≥8 时改投最闲引擎，并搬账        │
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
              汇总步骤结果；满足条件时可提前交付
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
LAS 提前退出、以及实际派发到的引擎写成事件流（JSONL），浏览器端实时渲染。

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

页面上半部分是**系统数据流**（到达 → DyFlow → L1 → L2 → 引擎 → 交付，旁路 LAS 判定），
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
`las_exit`（跳过哪些步骤）、`req_end`（总耗时 / 调用数 / 命中数）。

## 主要配置项

| 变量 | 默认 | 作用 |
|---|---|---|
| `CERES_MODEL` | — | 模型权重目录 |
| `PREBLE_POLICY` | `custom` | 派发策略：`custom`/`least`/`round_robin`/`fcfs`/`topo` |
| `PREBLE_ROUTE` | `rank` | 选机判据：`rank`（序数）/ `abs`（绝对阈值） |
| `PREBLE_RANK_MARGIN` | `32` | 序数判据的领先幅度（token） |
| `PREBLE_GUARD_CAP` | `8` | 单引擎在飞上限，超过则改派 |
| `CERES_WF_CACHE` | `1` | L1 答案缓存开关 |
| `CERES_WF_PLAN_MODE` | `basic` | `basic` 用数据集 DAG；`dynamic` 允许模型重写 DAG |
| `CERES_LAS_EXIT` | `1` | 提前退出开关；`0` 关闭 |
| `CERES_LAS_THETA` | `0.0` | 退出阈值 |
| `CERES_TRANSPORT` | `direct` | 到派发器的通路 |

完整清单见 `env.sh` 与各模块源码。
