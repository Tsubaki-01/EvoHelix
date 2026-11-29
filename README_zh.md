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
    Client["线上请求 (SSE / HTTP)"] --> GW["在线网关 Gateway (x2)<br/>会话粘性路由<br/>Vyukov 无锁环形缓冲 + WAL"]
    GW -->|非阻塞异步采集| Kafka[("Kafka<br/>prod.traces / llm.req.* / llm.reply.events")]
    GW -.->|Watch 热更新 + 本地快照| Etcd[("etcd<br/>路由与配置版本")]
    GW -.->|1s 全量快路径上报| Canary["灰度控制器 Canary Controller<br/>离线准入门禁 + Badcase 自进化"]

    Kafka --> Ingester["Trace Ingester"] --> CK[("ClickHouse<br/>OLAP 轨迹存储")]
    GW -.->|>64 KiB 大载荷卸载| MinIO[("MinIO<br/>大对象 / 数据集 / 录制集")]

    CK -->|Badcase 挖掘 + PII 脱敏| Canary
    Canary -->|配对离线回归任务| PG[("PostgreSQL<br/>任务状态机 & 事务发件箱")]

    Sched["调度器 Scheduler (Leader)"] <--> PG
    Sched -->|Outbox 补投| Kafka
    Worker["评测 Worker (KEDA 0->N->0)"] <--> PG
    Worker -->|L1/L2/L3 确定性回放| Proxy["回放代理 Replay Proxy<br/>Redis + MinIO + PG 咨询锁"]
    Worker -->|代码安全断言| Sandbox["K8s 预热沙箱池<br/>一次性加固 Pod"]

    Kafka --> Consumer["模型消费池 Model Consumer<br/>按模型物理隔离 + 9:1 公平调度"]
    Consumer <--> Redis[("Redis<br/>Lua 连续 RPM/TPM 双令牌桶")]
    Consumer --> LLM["上游大模型 / Mock LLM"]
    Consumer -->|异步回包| Kafka

    GW -.->|全量指标| Prom[("Prometheus + Grafana")]
    Canary -.->|30s 慢路径滑窗| Prom
    Canary -->|Generation CAS| Etcd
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
| **高并发在线网关与采集** | 双通道 Vyukov 无锁 MPMC 环形队列、原子级 `256 MiB` 字节预算（`10%` 异常独占）、自适应尾采样、`>64 KiB` MinIO 流式卸载、定长帧本地 WAL | **`17,031 QPS`** 闭环吞吐上限（`0` 错误）；1,235 QPS 下配对 `ΔP99 = +0.330 ms`；1,000 并发 5s SSE 与 Kafka 断网 10s 压测下异常捕获率 **`100%`（1,029/1,029）** |
| **确定性工具回放代理** | L1 规范化精确命中、L2 业务主键 + Jaccard 相似度匹配、L3 读写分离降级（写操作 `0` 副作用）、PG 咨询锁保障录制/封板一致性、封板内存 `sync.Map` | `c=128` 下 **`21,305 QPS`**（温热服务端 L1 P50 **`0.077 ms`**）；Prompt 参数漂移恢复率 **`100%`**；2,000 用例回归从 `1,048 s` 压缩至 **`4.20 s`（`249.4×` 加速）** |
| **分布式评测调度与状态机** | etcd 选主、PostgreSQL 步进状态机（`FOR UPDATE SKIP LOCKED`）、单调递增 `attempt_id` Fencing Token CAS、事务发件箱、etcd `6s` / PG `30s` 双层租约 | 调度器主节点切主 **`5.14 s`**；死 Worker 回收 **`4.50 s`**；僵尸写入拦截率 **`100%`**；`SIGTERM` 优雅排空与 Outbox 断连恢复 **`0` 丢失** |
| **异步拉取推理总线** | 按模型物理隔离 Kafka Topic、Redis Lua 连续 RPM/TPM 双令牌桶（预留 1s 抖动余量）、`9:1` 保底公平槽位调度器（空闲时 `100%` 弹性借用） | **`0 / 83,495`（`0.000%`）** 上游 429 报错，稳态 RPM 利用率 `99.98%`；邻居模型限流 90% 时跨模型衰减 **`-0.011%`**；调度器微基准 `5.01 ns/op, 0 allocs/op` |
| **K8s 安全沙箱池与 KEDA** | `SharedInformer` 一次性预热 Pod 池（`resourceVersion` CAS 抢占）、非 root UID `1000` + 只读根文件系统 + 禁出网 `NetworkPolicy`、KEDA PG+Kafka 双触发缩容至零 | 沙箱获取 P50 加速 **`4.37×`（`1,967.7 → 450.0 ms`**）；孤儿 Pod 清理 **`0.67 s`**；KEDA 从零冷唤醒 **`3.1–4.9 s`** |
| **自进化与双路径灰度发布** | ClickHouse Badcase 挖掘与 PII 脱敏、配对四维离线门禁（通过率/工具错误率/Agent Token `< +10%`/P99）、`5→25→50→100%` 会话粘性灰度、快慢双路径自动回滚 | 致命故障端到端回滚 **`3.735 s`**（2s 短毛刺 `0%` 误触发）；慢路径收敛 **`0.38–0.44 s`**；etcd 暂停及 `ErrCompacted` 压缩重建期间 **`100%`** 可用 |

## 文档导航

> 说明：深度技术文档、API 参考、ADR 与协作规范统一采用英文编写以方便全球社区检索与维护，以下链接可直接跳转对应文档。

| 分类 | 文档 | 内容简介 |
| :--- | :--- | :--- |
| **入门教程 (Getting Started)** | [Quickstart](./docs/getting-started/quickstart.md) | 本地 Docker Compose 启动及完整回放评测链路演练 |
| | [Kubernetes & KEDA Installation](./docs/getting-started/installation.md) | 在 K3s / Kubernetes 中部署加固代码沙箱池与 KEDA 弹性伸缩 |
| **操作指南 (Guides)** | [Configuration & Tuning](./docs/guides/configuration.md) | 全服务环境变量、真实大模型接入（`MODELS_CONFIG`）、工具策略配置与调优参数 |
| | [Troubleshooting](./docs/guides/troubleshooting.md) | Windows 端口冲突、etcd 压缩重建、WAL 积压、Fencing 拒绝、429 与沙箱排查手册 |
| **架构原理 (Architecture)** | [System Architecture Overview](./docs/architecture/overview.md) | 六大核心子系统原理、数据流图、状态机、存储边界与端到端 Trace 串联 |
| | [Architecture Decision Records (ADRs)](./docs/architecture/adr/README.md) | 6 篇关键架构决策记录：无锁采集、三级回放、Fencing 状态机、推理总线、沙箱池、双路径灰度 |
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
