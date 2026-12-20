<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="./assets/banner-dark.jpg" />
  <source media="(prefers-color-scheme: light)" srcset="./assets/banner-light.jpg" />
  <img src="./assets/banner-light.jpg" alt="EvoHelix — 高并发分布式 Agent 确定性流量回放与在线自进化平台" width="100%" />
</picture>

# EvoHelix

**高并发分布式 Agent 确定性流量回放与在线自进化平台**

[![Go Version](https://img.shields.io/badge/Go-1.23+-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![License](https://img.shields.io/badge/License-MIT-blue.svg)](./LICENSE)
[![Kubernetes](https://img.shields.io/badge/Kubernetes-K3s%20%2B%20KEDA-326CE5?logo=kubernetes&logoColor=white)](./docs/getting-started/installation.md)
[![Benchmarks](https://img.shields.io/badge/Benchmarks-M0--M8%20Verified-brightgreen)](./docs/benchmarks/overview.md)

[English](./README.md) | **简体中文**

</div>

---

**EvoHelix** 是一个基于 Go 构建的**纯平台型分布式 AgentOps 与评测基础设施**，覆盖**高并发线上流量采集与隐式反馈**、**有状态确定性工具回放**、**双标准 HTTP SPI（`TargetAgent` 与 `RSIOptimizer`）**、**防篡改 K8s 代码沙箱**、**两阶段 L3 密封防过拟合门禁**以及**支持在线语义熔断的双路径灰度发布**。仓库内**零内置 Agent Loop**、**零内置优化/变异算法**，外部任意 Agent 与 RSI 优化策略均通过标准 HTTP SPI 无侵入插拔。

## 核心架构总览

```mermaid
flowchart LR
    Client["线上请求 (SSE / HTTP)"] --> GW["在线网关 Gateway (x2+)<br/>纯边缘代理 + X-Config-Ref<br/>Vyukov 无锁环 + 并发卸载 + WAL"]
    GW -->|"透传 + X-Config-*"| ExtAgent["外部 TargetAgent<br/>(TargetAgent SPI: /v1/invoke)"]
    GW -->|非阻塞异步采集| Kafka[("Kafka<br/>prod.traces / llm.req.* / llm.reply.events / llm.dlq")]
    GW -.->|"Watch + 6s 租约 + 快照"| Etcd[("etcd<br/>路由、ConfigEnvelope 与活跃网关")]
    GW -.->|1s 全量快路径上报| Rel["发布控制器 Release Controller<br/>五维 Pareto 与两阶段 L3 密封门禁"]

    Kafka --> Ingester["Trace Ingester (纯 ETL)"] --> CK[("ClickHouse<br/>traces + trace_evaluations")]
    Kafka -.->|"独立消费组 (稳态5%/灰度20%)"| Bmk["Benchmark Service (无PG/无etcd)<br/>挖掘 / 诊断 / 分诊 / 实验账本 / 在线语义评估"]
    GW -.->|">64 KiB 8并发卸载"| MinIO[("MinIO<br/>严格单写者前缀隔离")]

    Bmk -->|"RSIOptimizer SPI: /v1/optimize"| ExtOpt["外部 RSIOptimizer<br/>(GEPA / DSPy / 自研策略)"]
    ExtOpt <-->|"Config / Job / AB-Compare"| Sched["调度器 Scheduler (x2 选主)<br/>Funnel 早停 & Outbox"]
    ExtOpt <-->|"可见诊断 / 实验账本 / Pareto"| Bmk
    ExtOpt -->|"配对候选发布"| Rel
    Rel -->|可见与密封回归任务| PG[("PostgreSQL<br/>状态机 & 发件箱")]
    Rel -.->|"独占 datasets/sealed/*"| MinIO

    Sched <--> PG
    Sched -->|OutboxBridge| Kafka
    Worker["评测 Worker (KEDA 0->N->0)"] <--> PG
    Worker -->|"POST /v1/invoke + 10s 续租"| ExtAgent
    ExtAgent -->|"OpenAI /v1/chat/completions & /v1/embeddings"| IProxy["Inference Proxy (:8089)<br/>聊天走Kafka / 向量直连配额"]
    ExtAgent -->|"L1/L2/L3 + Redis Lua 共享态"| Proxy["回放代理 Replay Proxy (无状态)<br/>4分片 LRU + Redis 共享 Overlay/审计"]
    ExtAgent -.->|"POST /v2/sandbox/sessions/{id}/exec"| Worker
    Worker -->|"探索 Pod -> 干净终审验收 Pod"| Sandbox["K8s 预热沙箱池<br/>双 Pod 隔离 + gVisor/多 Profile"]

    IProxy <-->|"SubmitSync [0,1]"| Consumer["模型消费池 Model Consumer<br/>非阻塞退避 + 9:1 公平调度 + DLQ"]
    Kafka --> Consumer
    Consumer <--> Redis[("Redis<br/>Lua 双桶 + 用量计量 + Pub/Sub复用")]
    Consumer --> LLM["上游大模型 / Testbed Mock LLM"]
    Consumer -->|回包| Kafka

    Bmk -.->|"evohelix_online_eval_* Counter"| Prom[("Prometheus + Grafana + OTLP")]
    GW -.->|"全量指标 + OTLP"| Prom
    Rel -.->|30s 慢路径+语义滑窗| Prom
    Rel -->|Generation CAS| Etcd
```

## 3 分钟快速上手

### 环境要求

- Docker 与 Docker Compose v2
- Go `1.23+`（本地运行 Go 单元测试与微基准时需安装）
- Python `3.10+`（运行 `bench/run.py` 自动化基准与混沌套件时需安装）

### 1. 启动平台栈

```bash
git clone https://github.com/Tsubaki-01/EvoHelix.git
cd EvoHelix

# 本地烟测 / 压测（通过 --profile testbed 启动内置协议替身，默认映射 8080-8090）
docker compose --profile testbed -p evohelix -f deploy/docker-compose.yml -f deploy/apps.yml up -d --build

# 接入真实外部 Agent 与真实 LLM（不启动任何 Mock 容器；先按需修改 deploy/.env 与 deploy/config/*.json）
cp deploy/.env.example deploy/.env
docker compose --env-file deploy/.env -p evohelix \
  -f deploy/docker-compose.yml -f deploy/apps.yml -f deploy/agent.example.yml up -d --build
```

> **Windows 用户提示：** Hyper-V / WinNAT 常占用 `8080–8090` 端口段。建议追加 `-f deploy/compose.windows.yml` 将宿主机端口映射到安全端口段 `28080–28090`（网关位于 `:28080`，推理代理位于 `:28089`），容器内部网络端口保持不变：
>
> ```powershell
> docker compose --profile testbed -p evohelix -f deploy/docker-compose.yml -f deploy/apps.yml -f deploy/compose.windows.yml up -d --build
> ```

### 2. 验证计量推理代理与 `TargetAgent` SPI

```bash
# 若使用 deploy/compose.windows.yml，请将 8089 替换为 28089
# 1) 通过独立计量推理代理（Kafka SubmitSync）发起 OpenAI 兼容推理请求
curl -s -X POST http://localhost:8089/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "X-EvoHelix-Lane: eval" \
  -H "X-EvoHelix-Execution-ID: demo-task/1" \
  -d '{"model":"gpt4o","messages":[{"role":"user","content":"Check order #42 status"}]}'

# 2) 查询 Redis 权威 Token 与微美元用量账单
curl -s http://localhost:8089/internal/executions/demo-task/1/usage
```

*（线上流式流量接入 `gateway` 的 `POST :8080/v1/agent` 时，将 `UPSTREAM_URL` 指向你的外部线上 Agent 服务；离线回放评测时，`cmd/worker` 通过 `POST /v1/invoke` 调用任意外部 Agent，本地默认连接到最小协议替身 `testbed mock-agent`。）*

### 3. 查看监控面板与运行单元测试

- **实时控制平面控制台（`cmd/console` + `web/`）：** `http://localhost:8095`（使用 `deploy/compose.windows.yml` 时位于 `http://localhost:28095`）
- **Grafana（预置 15 面板 `EvoHelix` 看板）：** `http://localhost:3000`（账号密码：`admin` / `admin`）
- **Prometheus（1s 采集粒度，8 个核心目标）：** `http://localhost:9090`
- **MinIO 控制台：** `http://localhost:9001`（`evohelix` / `evohelix-local`）
- **Go 单元测试与双 SPI 集成测试：** `go test -count=1 ./...`

完整端到端演练（录制 → 封板 → 双 SPI 确定性回放评测 → 五维门禁灰度发布）请查看 [快速上手教程](./docs/getting-started/quickstart.md)。

## 核心特性与实测指标

以下全部指标均来自独立 `benchmark` 分支中 `python bench/run.py --suite m0..m8` 的全规模实测产物（详见 [基准与混沌验证总览](./docs/benchmarks/overview.md)；原始审计报告位于 `benchmark` 分支 `bench/results/REPORT.md`）：

| 核心子系统 | 关键工程设计 | 实测表现 |
| :--- | :--- | :--- |
| **高并发在线网关与采集** | 瘦身纯边缘代理（`X-Config-Ref`、参数校验隐式反馈、非阻塞 `input`+流式 `output` 双采集、零推理总线依赖）、双通道 Vyukov 无锁环、高/普通独立 Flusher + `errgroup.SetLimit(8)` 并发卸载、`256 MiB` 预算、定长 WAL（`quarantine/` 隔离 + `fsync`） | **`17,434 QPS`** 吞吐上限（`ΔP99 = +0.258 ms`）；`1,000` 并发 SSE 零错误；8 并发卸载加速 **`7.93×`**（高优 `100%` 捕获）；损坏 WAL 隔离后 **`100%`** 恢复 |
| **有状态确定性回放代理** | 4 分片有界 LRU（`32` 封板集 + 独立超时 `singleflight`）、$O(1)$ `exact`/`biz` 预建索引、L1/L2/L3 匹配、窄作用域 PG 咨询锁（外部 HTTP 脱离事务）、无状态 Redis 共享 `SessionOverlay` 与 `WriteAudit`（`EVALSHA` 原子 Lua + `HMGET` 零退化热路径 + `/readyz` Redis Ping） | **`35,048 QPS`**（L1 P50 `0.075 ms`）；**`366.6×`** 回归加速（净加速 `22.46×`）；空 `Execution` **`0 B/op`** 分配增量；零实写副作用 |
| **双 SPI 评测与交互沙箱** | `TargetAgent` SPI（`POST /v1/invoke`，`full`/`prefix_fork`，10s `RunWithLease` 续租）、交互式探索沙箱 SPI（`worker` `:8092` 排空有序停机令牌路由、持久 `/tmp/workspace`、探索 `RLIMIT_AS` 保护、防符号链接逃逸导出并保留 `deleted_files`）→ 独立干净终审验收 Pod（`ProtectedPaths` + 只读 `overlay_files` + cgroup OOM `exit 137`）、Layer 0 统一 Rubric Prompt（JSON 模式 + Markdown 围栏容错）、Write-Intent 断言、零依赖 Python SDK（`sdk/python/`）与参考示例（`examples/`） | 切主 **`6.38 s`**；死 Worker 回收 **`5.01 s`**；僵尸拦截 **`100%`**；孤儿清理 **`0.203 s`**；KEDA `0→N→0` 唤醒 `4.63–4.98 s` |
| **独立计量推理总线** | 独立 `cmd/inference-proxy`（`/v1/chat/completions` 走 Kafka `SubmitSync` + `/v1/embeddings` 直连配额绕开 Kafka + Redis 权威 `cost_micros`/`llm_turns` + `429` 预算封顶）、可配置同步/评测回包分区、按模型 Kafka 隔离、有上限抖动指数退避、Redis Lua 双桶与 `9:1` 公平槽位、`llm.dlq` | **`0 / 84,652`** 上游 429（`100.00%` RPM）；跨模型衰减 **`0.000%`**；eval 退避期间 online 等待骤降 **`443×`**；**`2,000 → 1`** Redis `SUBSCRIBE` |
| **基准诊断、校准与优化 SPI** | AST 编译期禁 `pgx`/`etcd` 的 `cmd/benchmark-service`：ClickHouse 坏例与失败 `rubric_results` 挖掘（过滤正向反馈、自动消费已审批 HITL 分诊、经 `GET /route` 动态跟踪当前稳定父版本）、PII 脱敏、`/v1/embeddings` 跨窗口防泄漏家族表与 Greedy Centroid 语义聚类（失败平滑降级）、不可变 Judge 校准（Cohen's $\kappa$、`veto_fnr`、`length_bias_rate`）、可见 ASI 诊断、实验账本（`POST`/`PATCH`）与四维 `ParetoFrontier`、`RSIOptimizer` SPI、稳态 `5%`/灰度 `20%` 非对称在线语义评估 | 真实 `deepseek-chat` Judge 校准 **`16/16`（$\kappa=1.000$）**；多轮反思 **`+41.67 pp`（`p=0.000977`）**；`internal/arch_test.go` 编译期守卫；CI 真实 PG+Redis 集成测试 |
| **统计显著性与密封门禁** | 默认开启（`α = 0.05`）的 Exact McNemar + 配对符号翻转置换检验 + 2,000 次 Paired Cluster Bootstrap 显著性门禁、`cost_micros` 优先 ROI 校验、模型绑定 HTTP `CalibrationClient`（可见与密封双门禁校验）、`InputRef` 白名单 + 密封日志脱敏、独占只写 `datasets/sealed/*` 两阶段门禁、etcd 6s 动态网关 Quorum、`5→25→50→100%` 灰度、`3.5s` 快路径 + `30s` 慢路径与在线 Veto 零容忍熔断 | 致命故障 **`3.469 s`** 端到端回滚（2s 毛刺 `0%` 误触发）；真实 L3 拦截 **`64.58 pp`** 过拟合缺口及可见 `100%` 候选的潜伏安全违规 |

## 文档导航

> 说明：深度技术文档、SPI 与 API 参考、ADR 与协作规范统一采用英文编写以方便全球社区检索与维护，以下链接可直接跳转对应文档。

| 分类 | 文档 | 内容简介 |
| :--- | :--- | :--- |
| **入门教程 (Getting Started)** | [Quickstart](./docs/getting-started/quickstart.md) | 本地 Docker Compose 启动及完整回放评测链路演练 |
| | [Kubernetes & KEDA Installation](./docs/getting-started/installation.md) | 在 K3s / Kubernetes 中部署加固代码沙箱池与 KEDA 弹性伸缩 |
| **操作指南 (Guides)** | [Configuration & Tuning](./docs/guides/configuration.md) | 全服务环境变量、大模型定价与配额（`MODELS_CONFIG`）、工具策略配置与调优参数 |
| | [Troubleshooting](./docs/guides/troubleshooting.md) | Windows 端口冲突、etcd 压缩重建、WAL 积压、Fencing 拒绝、429 与沙箱排查手册 |
| **架构原理 (Architecture)** | [System Architecture Overview](./docs/architecture/overview.md) | 四层架构、9 大核心进程、单写者 MinIO 前缀、状态机与端到端 Trace 串联 |
| | [Architecture Decision Records (ADRs)](./docs/architecture/adr/README.md) | 10 篇关键架构决策记录：无锁采集、三级回放、Fencing 状态机、推理总线、沙箱池、双路径灰度、云原生加固、双 SPI 密封隔离、统计门禁/校准/交互沙箱扩展及在线闭环/非对称抽样/运行时可靠性加固 |
| **精确参考 (Reference)** | [Double-SPI Integration Reference](./docs/reference/spi.md) | 完整的 `TargetAgent`（`/v1/invoke`）、交互沙箱 SPI、`RSIOptimizer`（`/v1/optimize`）规范及零依赖 Python SDK（`sdk/python/`）与示例（`examples/`） |
| | [HTTP API Reference](./docs/reference/api.md) | 全平台核心 HTTP 服务的接口路径、请求头、JSON 结构与状态码 |
| | [CLI & Binaries Reference](./docs/reference/cli.md) | 11 个 Go 服务二进制（含 `console` 控制台网关）、Docker 构建参数与 `deploy/k8s/apply.py` 命令行参考 |
| | [Metrics & Observability](./docs/reference/metrics.md) | 全量 Prometheus 指标（9 个采集任务）、在线语义 Counter 指标与 Grafana 15 面板说明 |
| **性能背书 (Benchmarks)** | [Benchmark & Chaos Verification](./docs/benchmarks/overview.md) | `M0–M8` 评测方法论、六维实测结果、真实瓶颈复盘、CI 真实存储集成与 `benchmark` 分支复现指引 |
| | [Real-LLM RSI Empirical Benchmark](./docs/benchmarks/rsi-real-llm.md) | 基于 `datasets/retail-ops/` 的真实 `deepseek-chat` 多轮 RSI 实测（校准、安全拦截、L3 过拟合捕获与零实写；数据集与实验脚本位于 `benchmark` 分支） |
| **控制台与演示** | [实时控制平面控制台（`web/` + `cmd/console`）](./web/package.json) | 中英双语实时 AgentOps 控制台（`:8095`）：实时拓扑、SSE 演练场与 ClickHouse 链路、评测/A-B 实验室、RSI 分诊/Pareto/校准、灰度审批与人工回滚及 Prometheus 遥测 |
| | [静态架构与压测展示页](./demo/README.md) | 零后端中英双语静态拓扑推演、`M0–M8` 审计下钻与 W3C 链路瀑布流 |

## 参与贡献与安全披露

- 贡献流程、本地测试与 PR 规范请参阅 [CONTRIBUTING.md](./CONTRIBUTING.md)。
- 版本变更历史请参阅 [CHANGELOG.md](./CHANGELOG.md)。
- 若发现安全漏洞（含沙箱逃逸或敏感信息泄露风险），请按 [SECURITY.md](./SECURITY.md) 私下披露。

## 开源协议

本项目基于 [MIT License](./LICENSE) 开源。
