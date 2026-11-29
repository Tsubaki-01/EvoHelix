import { data, number as n, ratio, speedup } from './measurements';

const { m1, m2, m3, m4, m5, m6, m7, m8 } = data;
const b = m2.profiles[0],
  fatal = m7.rollback.fatal,
  d = m3.drift;
const elapsed = (v) => `${n(v, 3)} s`;
const wal = `${n(b.wal / 1e6, 2)} MB`;
const steps = m7.stages.map((v) => v + '%').join(' → ');
const token = `${m5.from} → ${m5.to}`;
const reading = (zh, en, value) => ({ label: [zh, en], value });
const r = {
  ceiling: reading('网关吞吐', 'Gateway ceiling', `${n(m1.peak)} QPS`),
  http: reading('HTTP 错误', 'HTTP errors', n(m1.errors)),
  conc: reading('闭环并发', 'Concurrency', n(m1.concurrency)),
  streams: reading('SSE 并发', 'SSE streams', n(m2.streams)),
  requests: reading('流式请求', 'Stream requests', n(m2.requests)),
  streamErrors: reading('HTTP 错误', 'HTTP errors', n(m2.errors)),
  capture: reading('异常捕获', 'Anomalies saved', ratio(b.captured, b.expected)),
  drops: reading('队列丢弃', 'Queue drops', n(b.drops)),
  buffer: reading(
    '缓冲峰值 / 预算',
    'Peak / budget',
    `${n(b.peak / 2 ** 20, 2)} / ${n(b.budget / 2 ** 20)} MiB`
  ),
  wal: reading('WAL 峰值', 'Peak WAL', wal),
  drain: reading('WAL 变化', 'WAL transition', `${wal} → ${b.remaining} B`),
  replayed: reading('回灌记录', 'Records replayed', n(b.replayed)),
  refs: reading('卸载对象', 'Offloaded objects', n(m2.refs.length)),
  pause: reading('实测暂停', 'Observed pause', elapsed(m2.pause)),
  bytes: reading('输入对象', 'Input object', `${n(m8.bytes)} B`),
  targets: reading('抓取目标', 'Scrape targets', n(m8.targets.length)),
  trace: reading('工具错误', 'Tool error', JSON.parse(m8.trace.tools)[0].status),
  cases: reading('回归用例', 'Regression cases', n(m3.cases)),
  replay: reading('回放中位数', 'Replay median', `${n(m3.replay, 2)} s`),
  speed: reading('相对串行估算', 'Vs serial estimate', `${n(speedup, 1)}×`),
  l1: reading('服务端 L1 P50', 'Server L1 P50', `${n(m3.l1, 3)} ms`),
  qps: reading('代理吞吐', 'Proxy throughput', `${n(m3.load[1].qps)} QPS`),
  writes: reading('后端写入', 'Live writes', n(m3.writes)),
  strict: reading('原始哈希命中', 'Raw hash hits', `${n(d.strict_hash_hit_rate * 100)}%`),
  drift: reading('漂移恢复', 'Drift recovery', `${n(d.normalized_hit_rate * 100)}%`),
  biz: reading('业务键命中', 'Business-key hits', n(d.tiers.L2_biz)),
  sim: reading('Jaccard 命中', 'Jaccard hits', n(d.tiers.L2_sim)),
  mock: reading('未录制写操作', 'Unrecorded write', 'L3_write_mock'),
  live: reading('未录制读操作', 'Unrecorded read', 'L3_live_read'),
  check: reading('门禁指标', 'Gate metrics', n(m7.gateMetrics.length)),
  roi: reading('ROI 边界检查', 'ROI checks', ratio(...m7.roi)),
  agent: reading('Agent token', 'Agent tokens', n(m7.gates.token_usage)),
  judge: reading('Judge token', 'Judge tokens', n(m7.gates.judge_tokens)),
  stages: reading('灰度阶段', 'Canary stages', steps),
  sample: reading('最少样本', 'Min samples', n(m7.opts.min_samples)),
  manual: reading('人工确认', 'Manual gate', `${m7.opts.manual_at}%`),
  claim: reading('初始令牌', 'Claim token', `attempt_id = ${m5.from}`),
  outbox: reading('发布后恢复', 'Outbox recovered', ratio(m5.recovered, m5.durable)),
  durable: reading('待发布记录', 'Durable rows', n(m5.durable)),
  wait: reading('步骤状态', 'Step state', 'WAITING_LLM'),
  reclaim: reading('节点接管', 'Node reclaim', elapsed(m5.reclaim)),
  stuck: reading('步骤回收', 'Step reclaim', elapsed(m5.stuck)),
  token: reading('所有权令牌', 'Ownership token', token),
  sibling: reading('同伴完成', 'Sibling finished', elapsed(m5.sibling)),
  affected: reading('受影响行', 'Rows affected', n(m5.affected)),
  fenced: reading('拒绝迟到写入', 'Fenced advances', n(m5.fenced)),
  leader: reading('主节点切换', 'Leader failover', elapsed(m5.leader)),
  spike: reading('尖峰错误率', 'Spike errors', `${n(m7.spikeRate * 100)}%`),
  falseTrips: reading('误回滚', 'False trips', n(m7.spikeTrips)),
  ratio: reading('灰度流量', 'Canary traffic', `${m7.stagesFatal[0]}%`),
  detection: reading('故障检测', 'Detection', elapsed(fatal.detection_s)),
  trip: reading('决策至 etcd', 'Decision to etcd', `${n(fatal.decision_to_etcd_s * 1000, 1)} ms`),
  converge: reading('网关收敛', 'Gateway convergence', `${n(fatal.trip_to_last_gateway_s * 1000)} ms`),
  rollback: reading('端到端回滚', 'End-to-end rollback', elapsed(fatal.injection_to_last_gateway_s)),
  generation: reading('配置代次', 'Generation', m7.generation.join(' → ')),
  route: reading('灰度流量', 'Canary traffic', m7.stagesFatal.map((s) => s + '%').join(' → ')),
  quota: reading('HTTP 429', 'HTTP 429', ratio(m4.after.rejected, m4.after.requests)),
  fair: reading('在线 / 评测', 'Online / eval', `${m4.fair.online_admitted} : ${m4.fair.eval_admitted}`),
  rpm: reading('RPM 利用率', 'RPM utilization', `${n(m4.rpm[0], 2)}%`),
  borrow: reading('空闲借用', 'Idle borrowing', `${n(m4.fair.max_idle_borrowing_percent)}%`),
  warm: reading('热池获取 P50', 'Warm acquire P50', `${n(m6.warm.p50, 1)} ms`),
  orphan: reading('孤儿回收', 'Orphan reap', elapsed(m6.orphan)),
  cas: reading('CAS 冲突', 'CAS conflicts', n(m6.conflicts)),
};
function node(id, x, y, name, kind, summary, boundary, keys, source, run) {
  return { id, x, y, name, kind, summary, boundary, readings: keys.map((k) => r[k]), source, run };
}
export const nodes = [
  node(
    'gateway',
    128,
    95,
    ['网关 ×' + m7.gateways.length, 'Gateway ×' + m7.gateways.length],
    ['在线服务', 'Online service'],
    [
      '接收 Agent 请求，逐块转发 SSE，并把请求结果交给采集器。',
      'Receives agent requests, streams SSE chunks and hands the completed event to the collector.',
    ],
    [
      '网关从本地快照选择会话版本。请求线程只负责响应与捕获，不等待 Kafka 确认。',
      'Each gateway chooses a session version from its local snapshot. Capture hands Kafka publication to a background writer.',
    ],
    ['ceiling', 'conc', 'http'],
    'gateway',
    'ceiling'
  ),
  node(
    'collector',
    342,
    95,
    ['采集器', 'Collector'],
    ['双环缓冲', 'Dual ring buffer'],
    [
      '按正常流量与异常流量分配独立队列，在峰值负载下保留异常事件。',
      'Separate normal and anomaly queues preserve exceptional events under load.',
    ],
    [
      '按字节计费并复用捕获对象。生产者竞争槽位时重试 CAS。',
      'A byte budget accounts for buffered data. Producers retry CAS on contention and reuse capture objects.',
    ],
    ['capture', 'buffer', 'drops'],
    'ring',
    'capture'
  ),
  node(
    'minio',
    128,
    173,
    ['MinIO', 'MinIO'],
    ['对象存储', 'Object storage'],
    [
      '保存大载荷、冻结录制索引与不可变响应。',
      'Stores large payloads, sealed recording indexes and immutable responses.',
    ],
    [
      'ClickHouse 与评测用例保存对象键。对象内容按需读取。',
      'ClickHouse rows and evaluation cases hold references. Consumers fetch the body by its object key.',
    ],
    ['bytes', 'refs', 'writes'],
    'minio',
    'lineage'
  ),
  node(
    'kafka',
    342,
    173,
    ['Kafka', 'Kafka'],
    ['持久化日志', 'Durable log'],
    [
      '接收采集事件，并为各模型提供独立的请求与回复流。',
      'Carries capture events and isolates model request and reply streams.',
    ],
    [
      '采集写入失败时转入本地 WAL。推理消费者独立拉取各自的主题。',
      'A failed capture append spills to the local WAL. Model consumers pull from dedicated topics.',
    ],
    ['wal', 'replayed', 'pause'],
    'sink',
    'capture'
  ),
  node(
    'etcd',
    562,
    95,
    ['etcd', 'etcd'],
    ['配置与租约', 'Config & leases'],
    [
      '保存路由代次、主节点选举和 Worker 注册租约。',
      'Holds routing generations, scheduler election state and worker registration leases.',
    ],
    [
      '控制器通过 CAS 更新代次，网关监视变更。压缩后会重新读取快照。',
      'The controller updates the generation with CAS. Gateways watch revisions and reload a snapshot after compaction.',
    ],
    ['generation', 'trip', 'converge'],
    'cas',
    'canary'
  ),
  node(
    'canary',
    776,
    95,
    ['灰度控制器', 'Canary Controller'],
    ['发布控制', 'Release control'],
    [
      '比较配对评测并控制分阶段发布。致命故障触发快速回滚。',
      'Compares paired evaluations and advances staged releases. Fatal failures trigger fast rollback.',
    ],
    [
      '短窗口处理连续错误，Prometheus 慢窗口跟踪回归。发布历史保存在 PostgreSQL。',
      'Consecutive fatal buckets and a slower Prometheus window drive rollback. PostgreSQL retains release decisions.',
    ],
    ['rollback', 'trip', 'falseTrips'],
    'breaker',
    'canary'
  ),
  node(
    'clickhouse',
    562,
    173,
    ['ClickHouse', 'ClickHouse'],
    ['分析存储', 'Analytical store'],
    [
      '接收批量事件，用异常类型、延迟和用户反馈筛选回归用例。',
      'Ingests event batches and finds regression cases by errors, latency and feedback.',
    ],
    [
      'trace_id 把分析行关联到对象引用、录制集和评测数据集。',
      'The trace ID links an analytical row to object references, recording sets and evaluation cases.',
    ],
    ['bytes', 'trace', 'capture'],
    'miner',
    'lineage'
  ),
  node(
    'postgres',
    776,
    173,
    ['PostgreSQL', 'PostgreSQL'],
    ['事务状态', 'Transactional state'],
    [
      '保存任务所有权、评测结果、待发布请求与发布历史。',
      'Persists task ownership, evaluation results, pending publications and release history.',
    ],
    [
      '状态转换验证 attempt_id 与步骤，事务发件箱在 Kafka 发布前持久化请求。',
      'Transitions check attempt and step ownership. The outbox commits a request before its Kafka publication.',
    ],
    ['outbox', 'affected', 'token'],
    'outbox',
    'scheduler'
  ),
  node(
    'scheduler',
    128,
    326,
    ['调度器', 'Scheduler'],
    ['主节点选举', 'Leader election'],
    [
      '主调度器回收失效租约并发布待处理的推理请求。',
      'The elected scheduler recovers expired leases and publishes pending inference requests.',
    ],
    [
      'Worker 在 PostgreSQL 中独立抢占任务。调度器处理所有权恢复。',
      'Workers claim tasks independently in PostgreSQL. The scheduler coordinates ownership recovery.',
    ],
    ['leader', 'reclaim', 'stuck'],
    'claim',
    'scheduler'
  ),
  node(
    'worker',
    342,
    326,
    ['评测 Worker', 'Eval Workers'],
    ['KEDA 弹性伸缩', 'KEDA scaled'],
    [
      '执行用例步骤，调用冻结回放，并把来源与 Token 用量写入结果。',
      'Executes case steps, calls frozen tools and persists replay sources and token usage.',
    ],
    [
      '每次提交都受所有权令牌保护。等待模型期间可释放执行槽位。',
      'Each commit checks the ownership token. A task awaiting a model reply releases its execution slot.',
    ],
    ['reclaim', 'fenced', 'outbox'],
    'worker',
    'scheduler'
  ),
  node(
    'sandbox',
    128,
    404,
    ['K8s 沙箱池', 'K8s Sandbox Pool'],
    ['一次性热 Pod', 'One-shot warm pods'],
    [
      '为代码执行分配一次性沙箱，热池提前准备好可领取的 Pod。',
      'Assigns one-shot execution sandboxes from a pool of ready pods.',
    ],
    [
      'SharedInformer 观察 Pod，resourceVersion 保护领取操作。过期沙箱由回收器删除。',
      'A SharedInformer observes pods. Resource-version checks protect claims and the reaper removes expired sandboxes.',
    ],
    ['warm', 'cas', 'orphan'],
    'pool',
    'sandbox'
  ),
  node(
    'proxy',
    342,
    404,
    ['回放代理', 'Replay Proxy'],
    ['确定性工具调用', 'Deterministic tools'],
    [
      '按精确键、业务键与读写策略依次匹配冻结响应。',
      'Matches sealed responses by exact key, business identity and read/write policy.',
    ],
    [
      '冻结清单可驻留内存，未录制的写调用返回安全模拟响应。',
      'Sealed manifests can stay in memory. An unrecorded write returns a safe mock response.',
    ],
    ['l1', 'qps', 'writes'],
    'replay',
    'proxy'
  ),
  node(
    'topics',
    562,
    326,
    ['模型主题', 'Model Topics'],
    ['Kafka · 按模型', 'Kafka · per model'],
    [
      '将在线与评测请求送至各个模型的 Kafka 主题。',
      'Routes online and evaluation requests to per-model Kafka topics.',
    ],
    [
      '一个上游模型限流时，其他模型由自己的拉取消费循环继续处理。',
      'Each model has its own pull loop, so a throttled upstream has a separate backlog.',
    ],
    ['quota', 'fair', 'borrow'],
    'bus',
    'quota'
  ),
  node(
    'consumer',
    776,
    326,
    ['模型消费者', 'Model Consumer'],
    ['在线与评测调度', 'Online / eval lanes'],
    [
      '在模型配额内按权重选择在线或评测请求。',
      'Selects online or evaluation work within each model’s quota.',
    ],
    [
      '公平调度器保留评测份额。在线队列空闲时评测可借用全部槽位。',
      'The fair scheduler guarantees an evaluation floor. Evaluation can borrow all slots while online traffic is idle.',
    ],
    ['fair', 'borrow', 'rpm'],
    'fair',
    'quota'
  ),
  node(
    'redis',
    562,
    404,
    ['Redis', 'Redis'],
    ['RPM / TPM 配额', 'RPM / TPM quota'],
    [
      '用服务端时钟为每个模型原子地预留请求与 Token 配额。',
      'Uses the server clock to reserve request and token capacity atomically per model.',
    ],
    [
      'Lua 脚本同时检查两个桶，在稳态补充速率之外为突发传输预留余量。',
      'A Lua script checks both buckets and reserves burst headroom while preserving steady refill rates.',
    ],
    ['quota', 'rpm', 'borrow'],
    'quota',
    'quota'
  ),
  node(
    'llm',
    776,
    404,
    ['上游 LLM', 'Upstream LLM'],
    ['受控模型端点', 'Controlled endpoint'],
    [
      '审计使用 OpenAI 兼容的 Mock LLM，提供可控的延迟、错误与配额。',
      'The audit uses an OpenAI-compatible mock with controlled latency, faults and limits.',
    ],
    [
      'Mock 端点测量平台调度与流控。真实 GPU 的 KV-cache 排队属于其他测试范围。',
      'The mock exercises platform scheduling and flow control. GPU KV-cache queueing needs a separate workload.',
    ],
    ['rpm', 'quota', 'spike'],
    'llm',
    'quota'
  ),
];
function step(title, summary, mechanism, source, run, keys, nodes, edges, tone = 'primary') {
  return { title, summary, mechanism, source, run, readings: keys.map((k) => r[k]), nodes, edges, tone };
}
export const scenarios = [
  {
    id: 'S1',
    name: ['正常闭环', 'Full loop'],
    title: ['自演进闭环', 'Full self-evolution loop'],
    steps: [
      step(
        ['在线请求进入网关', 'Online request enters the gateway'],
        [
          '网关接收一次 Agent 请求，按会话选定版本，向客户端逐块返回模型输出。',
          'The gateway selects a version for the session and streams the model response back to the client.',
        ],
        [
          '路由快照驻留内存。SSE 转发与后台采集独立运行，响应线程无需等待事件落库。',
          'A local routing snapshot keeps version selection in memory. SSE forwarding runs independently of background event storage.',
        ],
        'stream',
        'ceiling',
        ['ceiling', 'conc', 'http'],
        ['gateway', 'etcd'],
        ['ingress', 'route']
      ),
      step(
        ['无锁采集请求事件', 'Capture without blocking'],
        [
          '请求结束时，采集器将事件放入对应优先级的环形队列。',
          'At request completion the collector enqueues the event in its priority lane.',
        ],
        [
          '每个槽位以序号发布数据。竞争线程重读尾指针，消费者批量写入 Kafka。',
          'A per-slot sequence publishes data. Contending producers retry the tail pointer and a consumer writes batches to Kafka.',
        ],
        'ring',
        'capture',
        ['capture', 'streams', 'drops'],
        ['gateway', 'collector', 'kafka'],
        ['capture', 'publish']
      ),
      step(
        ['从异常事件提取用例', 'Mine regression cases'],
        [
          '入库器将 Kafka 事件写入 ClickHouse。挖掘任务保留异常请求的来源与对象引用。',
          'The ingester writes Kafka events to ClickHouse. The miner retains the source trace and object references of exceptional requests.',
        ],
        [
          '按时间窗口扫描工具错误、慢请求与反馈，让线上失败可以进入固定数据集。',
          'A windowed query finds tool errors, slow calls and feedback to build a repeatable dataset.',
        ],
        'miner',
        'lineage',
        ['bytes', 'trace', 'capture'],
        ['kafka', 'clickhouse'],
        ['ingest']
      ),
      step(
        ['执行冻结回放', 'Evaluate frozen recordings'],
        [
          '评测 Worker 使用冻结录制集重放工具调用，同一用例可重复比较。',
          'Evaluation workers replay tools from a sealed set so a case can be compared across runs.',
        ],
        [
          '精确与语义匹配共用不可变索引。写调用由录制结果或安全模拟响应结束。',
          'Exact and semantic matching share an immutable index. Writes terminate with a recorded result or a safe mock.',
        ],
        'replay',
        'regression',
        ['cases', 'replay', 'writes'],
        ['clickhouse', 'scheduler', 'worker', 'proxy'],
        ['dataset', 'dispatch', 'tool']
      ),
      step(
        ['比较离线门禁', 'Apply the offline gate'],
        [
          '控制器成对比较基线与候选版本的通过率、工具错误率、Agent Token 和 P99。',
          'The controller compares paired pass rate, tool error rate, agent tokens and P99 latency.',
        ],
        [
          '评判模型 Token 单独计量。成本边界采用严格小于，恰好增长 10% 会拒绝发布。',
          'Judge tokens are counted separately. The strict cost bound rejects a candidate at exactly 10% growth.',
        ],
        'gate',
        'canary',
        ['check', 'agent', 'judge'],
        ['postgres', 'canary'],
        ['gate']
      ),
      step(
        ['按会话分级放量', 'Roll out by session'],
        [
          '通过门禁后逐级增加候选流量，每个会话持续映射到相同分组。',
          'After the gate passes, rollout advances in stages while each session maintains its cohort.',
        ],
        [
          'CRC32 会话分桶读取 etcd 下发的路由快照。样本不足或人工门禁会暂停晋级。',
          'CRC32 session buckets use the routing snapshot from etcd. Insufficient samples or a manual gate hold promotion.',
        ],
        'route',
        'canary',
        ['stages', 'sample', 'manual'],
        ['canary', 'etcd', 'gateway'],
        ['config', 'route']
      ),
    ],
  },
  {
    id: 'S2',
    name: [`Kafka 断网 ${n(m2.pause)} s`, `Kafka outage · ${n(m2.pause)} s`],
    title: ['Kafka 断网与 WAL 恢复', 'Kafka outage & WAL resilience'],
    steps: [
      step(
        ['建立长连接负载', 'Open the streaming workload'],
        [
          '持续五秒的 SSE 流同时占用网关连接。',
          'Five-second SSE streams keep gateway connections open concurrently.',
        ],
        [
          '基线与两个内存预算使用同一负载形状，审计统计仅含测量轮次。',
          'The baseline and both memory budgets use the same workload shape. Totals exclude warmup.',
        ],
        'stream',
        'capture',
        ['streams', 'requests', 'streamErrors'],
        ['gateway'],
        ['ingress']
      ),
      step(
        ['暂停 Kafka 十秒', 'Pause Kafka for ten seconds'],
        [
          '代理仍然返回 SSE，事件投递暂时中断。',
          'SSE responses continue while publication to Kafka is interrupted.',
        ],
        [
          '采集器异步接收事件。暂停与恢复事件的单调时钟给出实际中断长度。',
          'The collector accepts events asynchronously. Monotonic pause and resume events bound the measured outage.',
        ],
        'sink',
        'capture',
        ['pause', 'streams', 'requests'],
        ['collector', 'kafka'],
        ['publish'],
        'warn'
      ),
      step(
        ['预留异常缓冲空间', 'Protect the anomaly lane'],
        [
          '正常事件与高优先级事件进入独立的 Vyukov 队列。',
          'Normal and high-priority events enter separate Vyukov queues.',
        ],
        [
          '最高 10% 的字节预算只供异常事件使用，槽位序号区分队列满与 CAS 竞争。',
          'The top 10% of the byte budget is reserved for anomalies. Slot sequences distinguish a full queue from a CAS race.',
        ],
        'ring',
        'capture',
        ['buffer', 'drops', 'capture'],
        ['gateway', 'collector'],
        ['capture'],
        'warn'
      ),
      step(
        ['将积压写入本地 WAL', 'Spill the backlog to WAL'],
        [
          '未能投递的记录写入带帧本地日志。大于 64 KiB 的载荷使用 MinIO 对象引用。',
          'Undelivered records spill to a framed local log. Payloads above 64 KiB are offloaded to MinIO.',
        ],
        [
          '日志帧同时保存键、traceparent 和数据。大对象引用降低事件队列的驻留开销。',
          'Each frame preserves its key, traceparent and payload. References keep large bodies out of the event queue.',
        ],
        'wal',
        'capture',
        ['wal', 'refs', 'buffer'],
        ['collector', 'minio'],
        ['offload'],
        'warn'
      ),
      step(
        ['恢复投递并回灌', 'Resume and replay'],
        [
          'Kafka 恢复后，采集器按段重新投递积压记录。',
          'After Kafka resumes, the collector republishes queued WAL segments.',
        ],
        [
          '完成投递后删除日志段。在大预算运行中，回放计数与剩余字节均由审计快照记录。',
          'Acknowledged segments are removed. The large-budget run records replayed frames and remaining bytes.',
        ],
        'wal',
        'capture',
        ['drain', 'replayed', 'drops'],
        ['collector', 'kafka'],
        ['publish']
      ),
      step(
        ['核对全部异常记录', 'Reconcile captured anomalies'],
        [
          '将压测器发送的异常 trace ID 与 ClickHouse 中的记录逐一对照。',
          'Injected anomaly trace IDs are reconciled against the ClickHouse rows.',
        ],
        [
          '两个预算分别检查捕获集合、WAL 清空和异常丢弃计数。',
          'Each budget independently checks the captured set, empty WAL and high-priority drops.',
        ],
        'ingester',
        'capture',
        ['capture', 'drops', 'drain'],
        ['kafka', 'clickhouse'],
        ['ingest']
      ),
    ],
  },
  {
    id: 'S3',
    name: ['参数漂移', 'Replay drift'],
    title: ['三级回放与零写副作用', 'Three-tier replay & zero live writes'],
    steps: [
      step(
        ['Worker 发起工具回放', 'Dispatch a replay call'],
        [
          'Worker 携带用例、录制集与调用序号访问代理。',
          'The worker sends the case, recording set and occurrence to the replay proxy.',
        ],
        [
          '封存操作用 PostgreSQL advisory lock 与并发录制协调，读者看到完整清单。',
          'A PostgreSQL advisory lock coordinates sealing with concurrent recording so readers receive a complete manifest.',
        ],
        'replay',
        'proxy',
        ['cases', 'qps', 'writes'],
        ['worker', 'proxy'],
        ['tool']
      ),
      step(
        ['命中 L1 精确指纹', 'Hit the exact L1 fingerprint'],
        [
          '归一化参数的 SHA-256 与已录制调用匹配。',
          'The SHA-256 fingerprint of normalized arguments matches a recorded call.',
        ],
        [
          '冻结清单用 sync.Map 缓存已解码的索引与响应。服务端 P50 从冻结轮次的直方图插值得出。',
          'The sealed manifest caches decoded entries and responses in sync.Map. Server P50 is interpolated from the frozen-round histogram.',
        ],
        'sealed',
        'proxy',
        ['l1', 'qps', 'writes'],
        ['proxy', 'worker'],
        ['tool']
      ),
      step(
        ['参数漂移导致精确键变化', 'Drift changes the exact key'],
        [
          '提示词变动后，原始参数哈希无法复用，代理继续检查只读工具的业务身份。',
          'Changed prompt arguments break the raw hash match. For read-only tools the proxy checks business identity next.',
        ],
        [
          '易变字段先归一化，再区分业务键和语义相似度。',
          'Volatile fields are normalized before business-key and similarity matching.',
        ],
        'replay',
        'proxy',
        ['strict', 'biz', 'sim'],
        ['proxy'],
        ['tool'],
        'warn'
      ),
      step(
        ['用业务键与 Jaccard 恢复', 'Recover with business keys and Jaccard'],
        [
          '业务标识仍然有效时走 L2 业务键，缺失时比较词元集合。',
          'When identity survives the drift, L2 uses the business key. Otherwise it compares token sets.',
        ],
        [
          '有歧义的候选族不能直接复用。三组漂移用例联合检验归一化命中率。',
          'Ambiguous candidate families are excluded. Three drift variants jointly measure normalized recovery.',
        ],
        'replay',
        'proxy',
        ['biz', 'sim', 'drift'],
        ['proxy', 'worker'],
        ['tool']
      ),
      step(
        ['在 L3 分离读与写', 'Split reads and writes at L3'],
        [
          '未录制读操作可访问真实后端并回填 live-cache，未录制写操作直接返回安全模拟结果。',
          'An unrecorded read can call the backend and fill live-cache. An unrecorded write returns a safe mock.',
        ],
        [
          '策略只对只读工具开放实时回退。压测同时核对工具后端的写入计数。',
          'Only read-only tools may fall back to the live backend. The audit compares the backend write counter before and after replay.',
        ],
        'replay',
        'proxy',
        ['live', 'mock', 'writes'],
        ['proxy', 'minio'],
        ['record']
      ),
    ],
  },
  {
    id: 'S4',
    name: ['Worker 宕机', 'Worker failure'],
    title: ['故障接管与所有权令牌', 'Failover & fencing token CAS'],
    steps: [
      step(
        ['领取任务并获得令牌', 'Claim a fenced task'],
        ['Worker 从 PostgreSQL 中领取一个待执行步骤。', 'A worker claims a pending task from PostgreSQL.'],
        [
          'FOR UPDATE SKIP LOCKED 允许并发领取。数据库递增 attempt_id 并设置步骤租约。',
          'FOR UPDATE SKIP LOCKED permits concurrent claims. The database increments attempt_id and grants a step lease.',
        ],
        'claim',
        'scheduler',
        ['claim', 'leader', 'reclaim'],
        ['scheduler', 'worker', 'postgres'],
        ['dispatch', 'state']
      ),
      step(
        ['持久化待发布请求', 'Persist a pending model request'],
        [
          '发件箱故障试验中，任务转入 WAITING_LLM 的同时写入模型请求。',
          'In the outbox drill, entering WAITING_LLM also persists the model request.',
        ],
        [
          '步骤与 published=false 在一次事务更新中提交。Kafka 恢复后发布器可重试。',
          'Step state and published=false commit together. The publisher retries after Kafka resumes.',
        ],
        'outbox',
        'scheduler',
        ['wait', 'durable', 'outbox'],
        ['postgres', 'topics'],
        ['outbox']
      ),
      step(
        ['注入进程退出与步骤卡死', 'Inject worker loss and a stalled step'],
        [
          '两次独立试验分别终止 Worker 进程、阻塞一个运行中的工具步骤 35 秒。',
          'Separate drills kill a worker and stall a running tool step for 35 seconds.',
        ],
        [
          '节点退出由 etcd 的六秒租约发现。仍存活的 Worker 上，由 PostgreSQL 的三十秒任务租约处理超时。',
          'The six-second etcd lease detects node loss. On a live worker, a thirty-second PostgreSQL task lease detects a stalled step.',
        ],
        'worker',
        'scheduler',
        ['claim', 'reclaim', 'stuck'],
        ['worker', 'etcd'],
        ['lease'],
        'fail'
      ),
      step(
        ['回收并重新领取任务', 'Reclaim and fence the old owner'],
        [
          '任务重新进入待执行队列，健康 Worker 领取更新后的所有权。',
          'The task returns to the pending queue and a healthy worker obtains the new ownership token.',
        ],
        [
          '回收和再次领取各递增一次令牌。审计记录了退出时与重新领取时的实际值。',
          'Recovery and the new claim each increment the token. The audit records both the killed and reclaimed attempts.',
        ],
        'claim',
        'scheduler',
        ['token', 'stuck', 'reclaim'],
        ['postgres', 'scheduler', 'worker'],
        ['state', 'dispatch']
      ),
      step(
        ['健康步骤继续完成', 'Let the healthy sibling finish'],
        [
          '并行的健康步骤在卡死步骤租约到期之前完成。',
          'A healthy sibling completes while the stalled step still holds its lease.',
        ],
        [
          'Worker 的并行槽位分别推进任务。结果以任务和用例身份保持唯一。',
          'Worker slots progress independently. Result identity prevents a second result for the same job and case.',
        ],
        'worker',
        'scheduler',
        ['sibling', 'token', 'stuck'],
        ['worker', 'postgres'],
        ['commit']
      ),
      step(
        ['拦截迟到的写入', 'Reject the stale write'],
        [
          '旧 Worker 返回时，数据库拒绝它推进步骤。',
          'When the old worker returns, the database rejects its step advance.',
        ],
        [
          'ownerGuard 同时校验任务、令牌、步骤和持有者。RowsAffected 为零时增加 fencing_rejected 计数。',
          'ownerGuard checks task, attempt, step and owner. Zero affected rows increment the fencing-rejection counter.',
        ],
        'guard',
        'scheduler',
        ['affected', 'fenced', 'token'],
        ['worker', 'postgres'],
        ['commit'],
        'warn'
      ),
    ],
  },
  {
    id: 'S5',
    name: ['灰度回滚', 'Canary rollback'],
    title: ['快速回滚与尖峰免疫', 'Fast rollback & spike immunity'],
    steps: [
      step(
        ['从首个灰度阶段开始', 'Start the first canary stage'],
        ['候选版本接收第一阶段的会话流量。', 'The candidate receives the first stage of session traffic.'],
        [
          '网关按照稳定的会话分桶选择版本，并将分组、阶段和版本带入观测。',
          'Gateways use stable session buckets and attach cohort, stage and version to observations.',
        ],
        'route',
        'canary',
        ['ratio', 'sample', 'manual'],
        ['etcd', 'gateway'],
        ['route']
      ),
      step(
        ['过滤短时错误尖峰', 'Ignore a brief error spike'],
        [
          '持续两秒的错误尖峰结束后，候选版本保持在线。',
          'The two-second error spike ends with the canary still serving traffic.',
        ],
        [
          '短脉冲未填满三个完整的一秒桶。试验在安静观察窗内检查是否误回滚。',
          'The short pulse does not fill three complete one-second buckets. The drill checks for a false trip during the quiet window.',
        ],
        'breaker',
        'canary',
        ['spike', 'falseTrips', 'ratio'],
        ['gateway', 'canary'],
        ['buckets'],
        'warn'
      ),
      step(
        ['连续致命桶触发熔断', 'Trip on consecutive fatal buckets'],
        [
          '持续故障覆盖三个完整的采样桶，控制器触发快速回滚。',
          'A sustained fault fills three complete buckets and triggers the fast rollback path.',
        ],
        [
          '每个一秒桶至少 50 个样本，错误率严格高于 20%。慢路径另外检查 Prometheus 的三十秒窗口。',
          'Each one-second bucket needs at least 50 samples and an error rate above 20%. A separate slow path examines a thirty-second Prometheus window.',
        ],
        'breaker',
        'canary',
        ['detection', 'ratio', 'falseTrips'],
        ['canary', 'gateway'],
        ['buckets'],
        'fail'
      ),
      step(
        ['以 CAS 提交回滚代次', 'Commit the rollback generation'],
        [
          '控制器将目标灰度比例置零，并提交新一代路由。',
          'The controller sets the candidate share to zero and commits the next routing generation.',
        ],
        [
          'etcd 事务对比代次，避免过期发布覆盖新的路由决策。',
          'The etcd transaction compares the generation to prevent a stale release from overwriting the decision.',
        ],
        'cas',
        'canary',
        ['trip', 'generation', 'route'],
        ['canary', 'etcd'],
        ['config'],
        'warn'
      ),
      step(
        ['所有网关收敛', 'Converge across gateways'],
        ['参与灰度的网关全部确认恢复稳定版本。', 'All participating gateways confirm the stable route.'],
        [
          '分别记录注入、决策、etcd 提交和最后一个网关生效的时间。端到端值包含检测耗时。',
          'The audit timestamps injection, decision, etcd commit and the last gateway acknowledgement. End-to-end time includes detection.',
        ],
        'route',
        'canary',
        ['converge', 'rollback', 'route'],
        ['canary', 'etcd', 'gateway'],
        ['config', 'route']
      ),
    ],
  },
];
