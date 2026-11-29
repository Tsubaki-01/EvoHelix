import { useState } from 'react';
import {
  BookOpenCheck,
  Boxes,
  ChevronDown,
  ChevronLeft,
  ChevronRight,
  Cpu,
  FileJson2,
  ListChecks,
  Search,
  SlidersHorizontal,
  Table2,
} from 'lucide-react';
import { data, dimensions, metrics, number as n, suiteNames, suiteRuns } from '../data/measurements';
import { ArtifactLink, IconButton, Inline, PageHead, PanelHead, Status, useUI } from '../ui';
import { Charts } from './Charts';

function Filters({ suite }) {
  const { t } = useUI();
  return (
    <nav className="suite-filter" aria-label={t('压测套件', 'Benchmark suites')}>
      <a className={suite === 'all' ? 'on' : ''} href="#benchmarks">
        <Boxes />
        {t('总览', 'All')}
      </a>
      {Object.entries(suiteNames).map(([key, name]) => {
        const ok = suiteRuns[key].every((run) => data.reports[run].passed);
        return (
          <a
            key={key}
            className={suite === key ? 'on' : ''}
            href={'#benchmarks/' + key}
            title={
              ok
                ? t('全部断言通过', 'All assertions passed')
                : t('含未通过断言', 'Includes failed assertions')
            }
          >
            <i className={'dot ' + (ok ? 'pass' : 'warn')} />
            <b>{key}</b>
            {t(...name)}
          </a>
        );
      })}
    </nav>
  );
}
function MeasuresTable({ suite }) {
  const { t } = useUI(),
    [query, setQuery] = useState(''),
    [dim, setDim] = useState('all'),
    [page, setPage] = useState(0);
  const all = metrics.filter((m) => suite === 'all' || m.suite === suite);
  const rows = all.filter((m) => {
    const tokens = [
      m.suite,
      ...m.label,
      m.value,
      ...[m.target].flat(),
      ...dimensions[m.dimension],
      data.runs[m.run].id,
      m.status,
      ...m.checks,
    ];
    return (
      (dim === 'all' || m.dimension === Number(dim)) &&
      tokens.join(' ').toLowerCase().includes(query.trim().toLowerCase())
    );
  });
  const pageSize = 8,
    pages = Math.max(1, Math.ceil(rows.length / pageSize)),
    shown = rows.slice(page * pageSize, (page + 1) * pageSize);
  return (
    <section className="panel audit-table">
      <PanelHead icon={Table2} title={t('六维审计指标', 'Six-dimension verification')}>
        <span className="panel-meta num">
          {rows.length} / {all.length}
        </span>
      </PanelHead>
      <div className="table-tools">
        <label className="search">
          <Search />
          <input
            aria-label={t('搜索审计指标', 'Search audited metrics')}
            placeholder={t('搜索指标、套件或运行 ID', 'Search metric, suite or run ID')}
            value={query}
            onChange={(e) => {
              setQuery(e.target.value);
              setPage(0);
            }}
          />
        </label>
        <label className="select-wrap">
          <SlidersHorizontal />
          <select
            aria-label={t('筛选维度', 'Filter dimension')}
            value={dim}
            onChange={(e) => {
              setDim(e.target.value);
              setPage(0);
            }}
          >
            <option value="all">{t('全部维度', 'All dimensions')}</option>
            {dimensions.map((d, i) => (
              <option value={i} key={i}>
                {t(...d)}
              </option>
            ))}
          </select>
          <ChevronDown />
        </label>
      </div>
      <div className="table-scroll">
        <table>
          <thead>
            <tr>
              {[
                ['指标', 'Metric'],
                ['测量值', 'Measured'],
                ['目标 / 基线', 'Target / baseline'],
                ['核验', 'Verification'],
                ['审计文件', 'Artifact'],
              ].map((v) => (
                <th key={v[1]}>{t(...v)}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {shown.map((m) => (
              <tr key={m.suite + m.label[1] + m.value + m.target}>
                <td>
                  <div className="table-metric">
                    <a className="suite-code" href={'#benchmarks/' + m.suite}>
                      {m.suite}
                    </a>
                    <span>
                      <Inline>{t(...m.label)}</Inline>
                      <small>{t(...dimensions[m.dimension])}</small>
                    </span>
                  </div>
                </td>
                <td className="measured-cell">{m.value}</td>
                <td>{Array.isArray(m.target) ? t(...m.target) : m.target}</td>
                <td title={m.checks.join(', ')}>
                  <Status value={m.status} />
                </td>
                <td>
                  <ArtifactLink run={m.run} file={m.file} />
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {!rows.length && (
        <div className="empty">
          <Search />
          <p>{t('没有匹配的审计指标', 'No matching audit metrics')}</p>
          <button
            className="text-btn"
            onClick={() => {
              setQuery('');
              setDim('all');
              setPage(0);
            }}
          >
            {t('清除筛选', 'Clear filters')}
          </button>
        </div>
      )}
      <div className="table-foot">
        <span className="num">
          {rows.length ? `${page * pageSize + 1}–${Math.min((page + 1) * pageSize, rows.length)}` : '0'} /{' '}
          {rows.length}
        </span>
        <div>
          <IconButton
            icon={ChevronLeft}
            disabled={page === 0}
            label={t('上一页', 'Previous page')}
            onClick={() => setPage(page - 1)}
          />
          <span className="num">
            {page + 1} / {pages}
          </span>
          <IconButton
            icon={ChevronRight}
            disabled={page + 1 >= pages}
            label={t('下一页', 'Next page')}
            onClick={() => setPage(page + 1)}
          />
        </div>
      </div>
    </section>
  );
}
function Boundaries() {
  const { t } = useUI(),
    { testbed: v, m1, m3, m4, m5 } = data;
  const notes = [
    [
      'WSL2',
      t(
        `单机共享 CPU。在 ${n(m1.trials[0].qps)} QPS 下漏发 ${m1.trials[0].dropped} 次到达，严格的无抖动检查未通过。`,
        `Shared-host scheduling missed ${m1.trials[0].dropped} arrivals at ${n(m1.trials[0].qps)} QPS, failing the strict arrival check.`
      ),
    ],
    [
      'TCP',
      t(
        `闭环客户端 P99 含冷连接（${n(m3.load[1].p99, 2)} ms）。Little’s Law 将平均在途时间与并发及吞吐关联。`,
        `Closed-loop client P99 includes cold dials (${n(m3.load[1].p99, 2)} ms). Little’s Law links mean in-flight time to concurrency and throughput.`
      ),
    ],
    [
      'RPM',
      t(
        `突发令牌进入复测观测窗，跨模型衰减读数为 ${n(m4.spillover, 2)}%。相邻模型稳态为 ${n(m4.neighbor, 3)} QPS。`,
        `Burst spillover inflated the retest attenuation to ${n(m4.spillover, 2)}%. Steady neighbor throughput was ${n(m4.neighbor, 3)} QPS.`
      ),
    ],
    [
      'KAFKA',
      t(
        `Worker 扩容后恰逢分区再平衡，两副本仅加速 ${n(m5.scaling[1], 3)}×。`,
        `A partition rebalance overlapped worker scale-up. Two replicas delivered a ${n(m5.scaling[1], 3)}× speedup.`
      ),
    ],
    [
      'GPU',
      t(
        'Mock LLM 隔离了平台开销。真实 GPU 的 KV-cache 排队需要在实际推理负载上测量。',
        'The mock LLM isolates platform overhead. GPU KV-cache queueing requires measurement on an inference workload.'
      ),
    ],
  ];
  return (
    <section className="panel calibration">
      <PanelHead icon={Cpu} title={t('测试环境与工程边界', 'Testbed & engineering boundaries')} />
      <div className="calibration-body">
        <div>
          <h4>{t('校准环境', 'Calibration')}</h4>
          <dl className="definition-list">
            {[
              ['CPU', v.cpu],
              ['Docker', v.docker],
              ['K3s', v.k3s],
              ['KEDA', 'v' + v.keda],
            ].map(([k, val]) => (
              <div key={k}>
                <dt>{k}</dt>
                <dd>{val}</dd>
              </div>
            ))}
          </dl>
        </div>
        <div>
          <h4>{t('审计报告 §4', 'Audit report §4')}</h4>
          {notes.map(([key, text]) => (
            <p className="boundary" key={key}>
              <b>{key}</b>
              <span>
                <Inline>{text}</Inline>
              </span>
            </p>
          ))}
        </div>
      </div>
    </section>
  );
}
function DrillDown({ suite }) {
  const { t } = useUI(),
    [key, setKey] = useState(suiteRuns[suite][0]),
    report = data.reports[key];
  const checks = Object.entries(report.checks),
    passed = checks.filter(([, c]) => c.passed).length;
  const all = metrics.filter((m) => m.run === key);
  const summary = all.length ? all.slice(0, 4) : metrics.filter((m) => m.suite === suite).slice(0, 4);
  return (
    <>
      <section className="panel drill">
        <PanelHead icon={BookOpenCheck} title={suite + ' · ' + t(...suiteNames[suite])}>
          <Status value={report.passed ? 'pass' : 'fail'} />
        </PanelHead>
        <div className="drill-inside">
          <div className="run-select">
            {suiteRuns[suite].map((k) => (
              <button
                key={k}
                aria-pressed={k === key}
                className={key === k ? 'on' : ''}
                onClick={() => setKey(k)}
              >
                {data.runs[k].id}
              </button>
            ))}
          </div>
          <div className="drill-metrics">
            {summary.map((m) => (
              <div key={m.label[1] + m.value}>
                <small>
                  <Inline>{t(...m.label)}</Inline>
                </small>
                <strong>{m.value}</strong>
              </div>
            ))}
          </div>
          <div className="assert-head">
            <h3>
              <ListChecks />
              {t('原始断言', 'Recorded assertions')}
            </h3>
            <span className="num">
              {passed} / {checks.length} {t('通过', 'pass')}
            </span>
          </div>
          <ul className="assertions">
            {[...checks]
              .sort((a, b) => Number(a[1].passed) - Number(b[1].passed))
              .map(([k, c]) => (
                <li key={k}>
                  <Status value={c.passed ? 'pass' : 'fail'} />
                  <code>{k}</code>
                </li>
              ))}
          </ul>
          <details className="raw-artifact" key={key}>
            <summary>
              <FileJson2 />
              {t('原始审计 JSON', 'Raw audited JSON')}
              <code>report.json</code>
              <ChevronDown />
            </summary>
            <div className="raw-name">
              <ArtifactLink run={key} full />
            </div>
            <pre tabIndex="0">{JSON.stringify(report, null, 2)}</pre>
          </details>
        </div>
      </section>
      <MeasuresTable suite={suite} />
    </>
  );
}
export default function Benchmarks({ suite }) {
  const { t } = useUI();
  return (
    <>
      <PageHead
        title={['压测审计', 'Benchmarks']}
        description={[
          '在九组全量基准与混沌试验中，核对测量值、断言和原始运行记录。',
          'Inspect measured values, assertions and source artifacts across nine full-scale benchmark and chaos suites.',
        ]}
      />
      <Filters suite={suite} />
      {suite === 'all' ? (
        <>
          <Charts />
          <MeasuresTable suite={suite} />
          <Boundaries />
        </>
      ) : (
        <DrillDown key={suite} suite={suite} />
      )}
    </>
  );
}
