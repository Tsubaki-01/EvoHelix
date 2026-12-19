import { useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { ListTree, RefreshCw, Search } from 'lucide-react';
import { listTraces } from '../api/benchmark';
import { parseText } from '../api/client';
import { getUsage, getWrites } from '../api/gateway';
import { ErrorBanner, Fields, IconButton, Overlay, PanelHead, useUI } from '../ui';
import { number } from './Charts';

function Block({ label, value }) {
  const data =
    ['tools', 'rubric_results'].includes(label) && typeof value === 'string' ? parseText(value) : value;
  return (
    <div>
      <h3>{label}</h3>
      <pre>{typeof data === 'string' ? data || '—' : (JSON.stringify(data, null, 2) ?? '—')}</pre>
    </div>
  );
}

function TraceDetail({ trace }) {
  const { t } = useUI();
  return (
    <>
      <Fields
        items={[
          'session_id',
          'occurred_at',
          'config_version',
          'release_id',
          'cohort',
          'stage',
          'status',
          'error_type',
          'latency_ms',
          'ttft_ms',
          'recording_set_id',
          'semantic_score',
          'semantic_fail',
          'signal_type',
          'signal_value',
          'loop_detected',
        ].map((key) => [key, trace[key]])}
      />
      <small>
        {t(
          '接口返回的脱敏文本，每个字段最多 2048 字符。',
          'Masked text from the trace API, up to 2,048 characters per field.',
        )}
      </small>
      {['input', 'input_ref', 'output', 'output_ref', 'tools', 'rubric_results', 'correction_text'].map(
        (key) => (
          <Block key={key} label={key} value={trace[key]} />
        ),
      )}
    </>
  );
}

function TraceDrawer({ id }) {
  const { t, navigate, connected } = useUI();
  const [tab, setTab] = useState('trace');
  const [execution, setExecution] = useState('');
  const details = useQuery({
    queryKey: ['traces', 'detail', id],
    enabled: connected,
    queryFn: ({ signal }) => listTraces({ trace_id: id, window_seconds: 2592000, limit: 1 }, signal),
  });
  const trace = details.data?.[0];
  const executionId = execution || trace?.execution_id || id;
  const extra = useQuery({
    queryKey: ['execution', tab, executionId],
    enabled: connected && tab !== 'trace',
    queryFn: ({ signal }) => (tab === 'writes' ? getWrites : getUsage)(executionId, signal),
  });
  return (
    <Overlay drawer title={t('追踪详情', 'Trace detail')} close={() => navigate('#/playground')}>
      <code>{id}</code>
      <div className="segments">
        {[
          ['trace', t('详情', 'Trace')],
          ['writes', t('写入记录', 'Writes')],
          ['usage', t('推理用量', 'Usage')],
        ].map(([key, label]) => (
          <button key={key} aria-pressed={key === tab} onClick={() => setTab(key)}>
            {label}
          </button>
        ))}
      </div>
      {tab === 'trace' ? (
        <>
          <ErrorBanner error={details.error} />
          {trace ? (
            <TraceDetail trace={trace} />
          ) : (
            !details.error && (
              <div className="between">
                <p>
                  {details.isFetching
                    ? t('查询中…', 'Loading…')
                    : t('最近 30 天未找到追踪', 'No trace found in the last 30 days')}
                </p>
                <button disabled={!connected} onClick={() => details.refetch()}>
                  <RefreshCw />
                  {t('刷新', 'Refresh')}
                </button>
              </div>
            )
          )}
        </>
      ) : (
        <>
          <form
            className="row"
            onSubmit={(e) => {
              e.preventDefault();
              setExecution(e.currentTarget.elements.execution.value.trim());
            }}
          >
            <input name="execution" aria-label="execution_id" defaultValue={executionId} />
            <button disabled={!connected}>{t('查询执行 ID', 'Lookup execution')}</button>
          </form>
          <ErrorBanner error={extra.error} label={tab} />
          {extra.isFetching && <p>{t('查询中…', 'Loading…')}</p>}
          {extra.data != null && <Block label={tab} value={extra.data} />}
        </>
      )}
    </Overlay>
  );
}

function Score({ trace }) {
  const { t } = useUI();
  return (
    <span className={Number(trace.semantic_fail) ? 'bad' : ''}>
      {number(trace.semantic_score, 3)}
      {Number(trace.semantic_fail) === 1 && t(' · 失败', ' · Fail')}
    </span>
  );
}

export default function TraceExplorer({ traceId }) {
  const { t, connected, navigate } = useUI();
  const [filters, setFilters] = useState({ window_seconds: 86400 });
  const query = useQuery({
    queryKey: ['traces', filters],
    queryFn: ({ signal }) => listTraces(filters, signal),
    enabled: connected,
    refetchInterval: 5000,
  });
  const change = (patch) => setFilters((prev) => ({ ...prev, ...patch }));
  function search(e) {
    e.preventDefault();
    change(Object.fromEntries(new FormData(e.currentTarget)));
  }
  return (
    <section className="panel">
      <PanelHead icon={ListTree} title={t('实时追踪', 'Live traces')}>
        <div className="row muted">
          {t('每 5 秒刷新', 'Refresh every 5s')}
          <IconButton
            icon={RefreshCw}
            label={t('刷新', 'Refresh')}
            disabled={!connected}
            onClick={() => query.refetch()}
          />
        </div>
      </PanelHead>
      <form className="filters pad" onSubmit={search}>
        <label className="check">
          <input type="checkbox" onChange={(e) => change({ only_bad: e.target.checked })} />
          {t('仅异常', 'Only bad')}
        </label>
        <select aria-label="cohort" onChange={(e) => change({ cohort: e.target.value })}>
          <option value="">{t('全部分组', 'All cohorts')}</option>
          <option>control</option>
          <option>candidate</option>
        </select>
        {['release_id', 'config_version', 'trace_id'].map((key) => (
          <input key={key} aria-label={key} name={key} placeholder={key} />
        ))}
        <select
          aria-label="window_seconds"
          value={filters.window_seconds}
          onChange={(e) => change({ window_seconds: Number(e.target.value) })}
        >
          <option value="3600">1h</option>
          <option value="86400">24h</option>
          <option value="604800">7d</option>
        </select>
        <button>
          <Search />
          {t('搜索', 'Search')}
        </button>
      </form>
      <ErrorBanner error={query.error} label="GET /v2/traces" />
      <div className="table-wrap">
        <table>
          <thead>
            <tr>
              {[
                t('时间', 'Occurred at'),
                'Trace ID',
                t('配置', 'Config'),
                t('分组 / 阶段', 'Cohort / stage'),
                t('状态', 'Status'),
                t('延迟', 'Latency'),
                t('语义分', 'Semantic'),
                t('反馈', 'Signal'),
                t('输入', 'Input'),
              ].map((h) => (
                <th key={h}>{h}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {query.data?.map((trace) => {
              const link = '#/traces/' + encodeURIComponent(trace.trace_id);
              return (
                <tr key={trace.trace_id} onClick={() => navigate(link)}>
                  <td>{trace.occurred_at}</td>
                  <td>
                    <a className="truncate" title={trace.trace_id} href={link}>
                      {trace.trace_id}
                    </a>
                  </td>
                  <td>{trace.config_version}</td>
                  <td>
                    {trace.cohort} / {trace.stage}%
                  </td>
                  <td>
                    <span className={'pill ' + (trace.status === 'ok' ? 'pass' : 'fail')}>
                      {trace.status}
                    </span>
                  </td>
                  <td>{trace.latency_ms} ms</td>
                  <td>
                    <Score trace={trace} />
                  </td>
                  <td>{trace.signal_type || '—'}</td>
                  <td className="truncate">{trace.input}</td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
      {!query.data?.length && !query.error && (
        <div className="empty">
          {query.isFetching ? t('加载中…', 'Loading…') : t('当前筛选条件下没有追踪', 'No matching traces')}
        </div>
      )}
      {traceId && connected && <TraceDrawer key={traceId} id={traceId} />}
    </section>
  );
}
