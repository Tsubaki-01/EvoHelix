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

**EvoHelix** 是一个基于 Go 构建的分布式 AgentOps 平台，打通了从**高并发线上流量采集**、**外部工具确定性录制与三级回放**、**分布式评测调度**、**K8s 隔离代码沙箱验证**到**离线准入门禁与双路径秒级熔断灰度发布**的完整自进化闭环，让 Prompt、Few-shot 记忆与模型策略能够持续、安全、可复现地演进。

## 核心架构总览

```mermaid
flowchart LR
    Client["线上请求 (SSE / HTTP)"] --> GW["在线网关 Gateway (x2+)<br/>纯 SSE/HTTP 透传网关<br/>Vyukov 无锁环 + 并发卸载 + WAL"]
    GW -->|"透传 + X-Config-*"| Agent["Target Agent / Testbed Mock Agent"]
    GW -->|非阻塞异步采集| Kafka[("Kafka<br/>prod.traces / llm.req.* / llm.reply.events / llm.dlq")]
    GW -.->|"Watch + 6s 租约 + 快照"| Etcd[("etcd<br/>路由、ConfigEnvelope 与活跃网关")]
    GW -.->|1s 全量快路径上报| Rel["发布控制器 Release Controller<br/>纯 Infra 门禁与动态 Quorum 熔断"]

    Kafka --> Ingester["Trace Ingester"] --> CK[("ClickHouse<br/>traces MergeTree 30天 TTL")]
    GW -.->|">64 KiB 8并发卸载"| MinIO[("MinIO<br/>大对象 / 数据集 / 录制集")]

    CK -->|"Badcase 挖掘 + PII 脱敏"| Evo["进化工作器 Evolution Worker<br/>独立 RSI 插件 (纯 HTTP)"]
    Evo -->|"HTTP API"| Rel
    Rel -->|配对离线回归任务| PG[("PostgreSQL<br/>通用工作流状态机 & 发件箱")]

    Sched["调度器 Scheduler (x2 选主)"] <--> PG
    Sched -->|OutboxBridge| Kafka
    Worker["评测 Worker (KEDA 0->N->0)"] <--> PG
    Worker -->|"L1/L2/L3 + 写意图审计"| Proxy["回放代理 Replay Proxy<br/>4分片 LRU + O(1) 索引 + PG 锁"]
    Worker -->|代码安全断言| Sandbox["K8s 预热沙箱池<br/>随机抢占 + gVisor/多 Profile"]

    Kafka --> Consumer["模型消费池 Model Consumer<br/>非阻塞退避 + 9:1 公平调度 + DLQ"]
    Consumer <--> Redis[("Redis<br/>Lua 双桶 + 单连接 Pub/Sub 复用")]
    Consumer --> LLM["上游大模型 / Testbed Mock LLM"]
    Consumer -->|异步回包| Kafka

    GW -.->|"全量指标 + OTLP"| Prom[("Prometheus + Grafana + OTLP")]
    Rel -.->|30s 慢路径滑窗| Prom
    Rel -->|Generation CAS| Etcd
```

## 3 分钟快速上手

### 环境要求

- Docker 与 Docker Compose v2
- Go `1.23+`（本地运行 Go 单元测试与微基准时需安装）
- Python `3.10+`（运行 `bench/run.py` 自动化基准与混沌套件时需安装）

### 1. 一键启动完整本地栈

```bash
git clone https://github.com/Tsubaki-01/EvoHelix.git
cd EvoHelix

# Linux / macOS（默认映射宿主机 8080-8089 端口）
docker compose -p evohelix -f deploy/docker-compose.yml -f deploy/apps.yml up -d --build
```

> **Windows 用户提示：** Hyper-V / WinNAT 常占用 `8080–8089` 端口段。建议追加 `-f deploy/compose.windows.yml` 将宿主机端口映射到安全端口段 `28080–28089`（网关位于 `:28080`），容器内部网络端口保持不变：
>
> ```powershell
> docker compose -p evohelix -f deploy/docker-compose.yml -f deploy/apps.yml -f deploy/compose.windows.yml up -d --build
> ```

### 2. 发起一条带工具调用的 SSE 请求

```bash
# 若使用 deploy/compose.windows.yml，请将 8080 替换为 28080
curl -N -X POST http://localhost:8080/v1/agent \
  -H "Content-Type: application/json" \
  -d '{
    "session_id": "demo-session-1",
    "input": "Check order #42 status",
    "stream": true,
    "tools": [{"name": "read", "args": {"id": "order-42"}}]
  }'
```

### 3. 查看监控面板与运行单元测试

- **Grafana（预置 15 面板 `EvoHelix` 看板）：** `http://localhost:3000`（账号密码：`admin` / `admin`）
- **Prometheus（1s 采集粒度）：** `http://localhost:9090`
- **MinIO 控制台：** `http://localhost:9001`（`evohelix` / `evohelix-local`）
- **Go 单元测试：** `go test ./...`

完整端到端演练（录制 → 封板 → 回放 → 评测 → 灰度发布）请查看 [快速上手教程](./docs/getting-started/quickstart.md)。

## 核心特性与实测指标

以下全部指标均来自 `python bench/run.py --suite m0..m8` 的全规模实测产物（详见 [基准与混沌验证总览](./docs/benchmarks/overview.md) 与 [原始审计报告](./bench/results/REPORT.md)）：

| 核心子系统 | 关键工程设计 | 实测表现 |
| :--- | :--- | :--- |
| **高并发在线网关与采集** | 纯 SSE/HTTP 透传网关、双通道 Vyukov 无锁环、高/普通双独立 Flusher + `errgroup.SetLimit(8)` 并发卸载 MinIO、`256 MiB` 预算、定长 WAL（坏段自动 `quarantine/` 隔离 + `fsync`）、统一 `/healthz` `/readyz` 与 `4 MiB` `MaxBytesReader` | **`17,031 QPS`** 吞吐上限（`ΔP99 = +0.330 ms`）；8 并发卸载加速 **`7.93×`**（`1,204 → 152 ms`，高优异常 `100%` 隔离）；损坏队头隔离后健康段 **`100%`** 恢复 |
| **确定性工具回放代理** | 4 分片有界 LRU（`32` 封板集 + `singleflight`）、$O(1)$ `exact`/`biz` 预建索引、L1/L2/L3 匹配、PG 咨询锁、`GET /v2/executions/{id}/writes` 写意图审计与 `OverlayStore` 钩子 | **`21,305 QPS`**（L1 P50 `0.077 ms`）；**`249.4×`** 回归加速；8 集合并发抖动从 **`120 → 1`** 次拉取；100 次工具轨迹下 L1 降 **`28.7%`** / L2_biz 降 **`31.7%`** |
| **分布式工作流与评测** | PostgreSQL 步进状态机（`internal/workflow`：`idx_eval_tasks_pending`、`SKIP LOCKED`、`attempt_id` Fencing CAS、`OutboxBridge`、`6s/30s` 双层租约）与评测引擎（`internal/eval`） | 切主 **`5.14 s`**；死 Worker 回收 **`4.50 s`**；僵尸写入拦截 **`100%`**；`SIGTERM` 与 Outbox 恢复 **`0`** 丢失 |
| **异步拉取推理总线** | 按模型物理隔离 Topic、非阻塞按车道配额退避、Gateway 单连接 Redis Pub/Sub 多路复用、Kafka `llm.dlq` 毒丸隔离、Redis Lua 双桶与 `9:1` 公平槽位（`5.01 ns/op, 0 allocs`） | **`0 / 83,495`** 上游 429；eval 退避期间 online 等待骤降 **`443×`**（`239.8 → 0.54 ms`）；**`2,000 → 1`** 条 Redis `SUBSCRIBE`；毒丸 **`100%`** 隔离进 DLQ |
| **云原生 K8s 沙箱与 OTLP** | 随机起始偏移 CAS 抢占、可插拔 `RuntimeClassName`（`gvisor`）与多镜像 `SANDBOX_PROFILES`、35 资源全栈 Kustomize（Distroless 无 Shell 镜像、2 副本反亲和 `scheduler`、PDB/HPA、KEDA `0→N→0`）、零依赖 OTLP/HTTP 导出 | 沙箱获取 P50 加速 **`4.37×`**；并发 409 CAS 冲突下降 **`61.1%`**（`6,000 → 2,332`）；`kubectl kustomize` 基础包与 gVisor 覆写层全量通过 |
| **发布控制与独立进化** | 独立 `release-controller` 基于 etcd 6s 租约动态感知活跃网关（`GatewayWatcher`）、四维离线门禁、`5→25→50→100%` 灰度、24h `gateway_seconds` 自动 GC；`evolution-worker` 仅经 HTTP API 协作 | 致命故障 **`3.735 s`** 端到端回滚（2s 毛刺 `0%` 误触发）；网关弹性扩缩/宕机动态收敛；etcd 暂停及 `ErrCompacted` 期间 **`100%`** 可用 |

## 文档导航

> 说明：深度技术文档、API 参考、ADR 与协作规范统一采用英文编写以方便全球社区检索与维护，以下链接可直接跳转对应文档。

| 分类 | 文档 | 内容简介 |
| :--- | :--- | :--- |
| **入门教程 (Getting Started)** | [Quickstart](./docs/getting-started/quickstart.md) | 本地 Docker Compose 启动及完整回放评测链路演练 |
| | [Kubernetes & KEDA Installation](./docs/getting-started/installation.md) | 在 K3s / Kubernetes 中部署加固代码沙箱池与 KEDA 弹性伸缩 |
| **操作指南 (Guides)** | [Configuration & Tuning](./docs/guides/configuration.md) | 全服务环境变量、真实大模型接入（`MODELS_CONFIG`）、工具策略配置与调优参数 |
| | [Troubleshooting](./docs/guides/troubleshooting.md) | Windows 端口冲突、etcd 压缩重建、WAL 积压、Fencing 拒绝、429 与沙箱排查手册 |
| **架构原理 (Architecture)** | [System Architecture Overview](./docs/architecture/overview.md) | 六大核心子系统原理、数据流图、状态机、存储边界与端到端 Trace 串联 |
| | [Architecture Decision Records (ADRs)](./docs/architecture/adr/README.md) | 7 篇关键架构决策记录：无锁采集、三级回放、Fencing 状态机、推理总线、沙箱池、双路径灰度与高并发云原生加固 |
| **精确参考 (Reference)** | [HTTP API Reference](./docs/reference/api.md) | 全平台 7 个 HTTP 服务的接口路径、请求头、JSON 结构与状态码 |
| | [CLI & Binaries Reference](./docs/reference/cli.md) | 9 个 Go 服务二进制、Docker 构建参数、`bench/run.py` 与 `bench/loadgen` 命令行参考 |
| | [Metrics & Observability](./docs/reference/metrics.md) | 全量 Prometheus 指标、标签、PromQL 查询与 Grafana 15 面板说明 |
| **性能背书 (Benchmarks)** | [Benchmark & Chaos Verification](./docs/benchmarks/overview.md) | `M0–M8` 评测方法论、六维实测结果、4 个已修复瓶颈复盘与复现命令 |
| **交互式演示 (Showcase)** | [Interactive Architecture & Benchmark Showcase](./demo/README.md) | 零后端中英双语架构推演、16 节点拓扑、`M0–M8` 审计下钻与 W3C 链路瀑布流 |

## 参与贡献与安全披露

- 贡献流程、本地测试与 PR 规范请参阅 [CONTRIBUTING.md](./CONTRIBUTING.md)。
- 版本变更历史请参阅 [CHANGELOG.md](./CHANGELOG.md)。
- 若发现安全漏洞（含沙箱逃逸或敏感信息泄露风险），请按 [SECURITY.md](./SECURITY.md) 私下披露。

## 开源协议

本项目基于 [MIT License](./LICENSE) 开源。
