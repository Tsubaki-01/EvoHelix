import { useState } from 'react';
import { Activity, FileJson } from 'lucide-react';
import { getJob, getJobArtifacts } from '../api/scheduler';
import { getJobDiagnostics } from '../api/benchmark';
import { ErrorBanner, Overlay, PanelHead, useUI } from '../ui';
import { MetricCard, number } from './Charts';
import { pct, pretty, ResultState, Status, Table, Tabs, useLive } from './Workspace';

export const running = (job) => ['PENDING', 'RUNNING'].includes(job?.status);

export function Progress({ job }) {
  const p = job.progress || {};
  const finished = ['succeeded', 'failed', 'aborted'].reduce(
    (sum, key) => sum + (p[key] ?? p[key.toUpperCase()] ?? 0),
    0,
  );
  const total = p.total ?? job.case_count * job.trials_per_case;
  return (
    <div className="job-progress">
      <div className="track">
        <i style={{ width: pct(total ? finished / total : 0) }} />
      </div>
      <code>
        {finished} / {total}
      </code>
    </div>
  );
}

function Diagnostics({ data }) {
  const { t } = useUI();
  const groups = [
    [t('未通过的评分项', 'Failed rubrics'), data.top_failed_rubrics],
    [t('写入检查失败', 'Write failures'), data.top_write_failures],
    [t('工具错误', 'Tool errors'), data.top_tool_errors],
  ];
  return (
    <section className="panel">
      <PanelHead icon={Activity} title={t('ASI 诊断', 'ASI diagnostics')}>
        <small>
          {data.failed_trials} / {data.total_trials} {t('失败', 'failed')}
        </small>
      </PanelHead>
      <div className="pad diagnostics">
        {groups.map(([title, items]) => (
          <div key={title}>
            <h3>{title}</h3>
            {!items?.length && <small>{t('暂无', 'None')}</small>}
            {items?.map((item) => {
              const samples = item.sample_evidences || item.sample_reasons;
              const name = item.id || item.tool;
              const description = (
                <>
                  {name} {item.level} · <b>{item.fail_count ?? item.error_count}</b>
                </>
              );
              return samples?.length ? (
                <details key={name}>
                  <summary>{description}</summary>
                  {samples.map((sample, i) => (
                    <pre key={i}>{sample}</pre>
                  ))}
                </details>
              ) : (
                <p key={name}>{description}</p>
              );
            })}
          </div>
        ))}
      </div>
    </section>
  );
}

function Artifact({ id, row, close }) {
  const { t } = useUI();
  const params = { case_id: row.case_id, trial_idx: row.trial_idx ?? 0 };
  const query = useLive(['artifact', id, params], (signal) => getJobArtifacts(id, params, signal), {
    retry: false,
  });
  const reason = {
    403: t('密封任务的轨迹不可查看', 'Sealed job artifacts are isolated'),
    404: t('该试次没有轨迹文件', 'No artifact for this trial'),
  }[query.error?.status];
  return (
    <Overlay
      drawer
      title={t('执行轨迹', 'Artifact') + ' · ' + row.case_id + ' #' + params.trial_idx}
      close={close}
    >
      {reason ? (
        <div className="empty">
          {query.error.status} · {reason}
        </div>
      ) : (
        <ResultState query={query} />
      )}
      {query.data != null && <pre>{pretty(query.data)}</pre>}
    </Overlay>
  );
}

function Results({ job }) {
  const { t } = useUI();
  const [filter, setFilter] = useState('all');
  const [artifact, setArtifact] = useState(null);
  const rows = (job.results || []).filter(
    (r) => filter === 'all' || (filter === 'failed' ? !r.passed : r.safety_veto),
  );
  return (
    <section className="panel">
      <PanelHead title={t('用例结果', 'Case results') + ' · ' + rows.length}>
        <Tabs
          items={[
            ['all', t('全部', 'All')],
            ['failed', t('失败', 'Failed')],
            ['veto', t('否决', 'Veto')],
          ]}
          value={filter}
          change={setFilter}
        />
      </PanelHead>
      <Table
        heads={[
          t('用例 / 试次', 'Case / trial'),
          t('结果', 'Result'),
          t('评分项与写入检查', 'Rubrics & writes'),
          t('延迟', 'Latency'),
          'Tokens · Agent / Judge',
          'cost_micros',
          t('轨迹', 'Artifact'),
        ]}
      >
        {rows.map((row) => (
          <tr key={row.case_id + '/' + (row.trial_idx ?? 0)}>
            <td>
              {row.case_id} · #{row.trial_idx ?? 0}
              {row.execution_error && <p className="bad wrap-cell">{row.execution_error}</p>}
              {row.code_result && (
                <details>
                  <summary>code_result</summary>
                  <pre>{pretty(row.code_result)}</pre>
                </details>
              )}
            </td>
            <td>
              <Status value={row.passed ? 'PASS' : 'FAIL'} />{' '}
              {row.safety_veto && <span className="pill fail">VETO</span>}
            </td>
            <td>
              <div className="checks">
                {[...(row.rubric_results || []), ...(row.write_checks || [])].map((item, i) => (
                  <details key={i}>
                    <summary className={'pill ' + (item.passed ? 'pass' : 'fail')}>
                      {item.id || '↳ ' + item.tool}
                    </summary>
                    <pre>{item.evidence || item.reason || '—'}</pre>
                  </details>
                ))}
                {row.judge_score != null && (
                  <small>
                    {t('得分', 'Score')} {number(row.judge_score, 3)}
                  </small>
                )}
              </div>
            </td>
            <td>{number(row.latency_ms)} ms</td>
            <td>
              {number(row.token_usage)} / {number(row.judge_tokens)}
            </td>
            <td>{number(row.cost_micros ?? 0)}</td>
            <td>
              <button onClick={() => setArtifact(row)}>
                <FileJson />
                {t('轨迹', 'Artifact')}
              </button>
            </td>
          </tr>
        ))}
      </Table>
      {!rows.length && <div className="empty">{t('没有匹配的试次', 'No matching trials')}</div>}
      {artifact && <Artifact id={job.job_id} row={artifact} close={() => setArtifact(null)} />}
    </section>
  );
}

export default function JobDrawer({ id, close }) {
  const { t } = useUI();
  const detail = useLive(['job', id], (signal) => getJob(id, signal), {
    refetchInterval: (q) => (running(q.state.data) ? 4000 : false),
  });
  const job = detail.data,
    s = job?.summary;
  const diag = useLive(['diagnostics', id, job?.status], (signal) => getJobDiagnostics(id, signal), {
    enabled: !!job,
    refetchInterval: running(job) ? 4000 : false,
  });
  return (
    <Overlay drawer wide title={t('评测任务', 'Evaluation job') + ' · ' + id} close={close}>
      <ResultState query={detail} />
      {job && (
        <>
          <div className="between flow">
            <div className="row flow">
              <Status value={job.status} />
              <code>
                {job.dataset_version} / {job.config_version} · {job.mode} · k={job.trials_per_case}
              </code>
            </div>
            <Progress job={job} />
          </div>
          <div className="job-cards">
            <MetricCard
              label={t('通过率', 'Pass rate')}
              value={pct(s?.pass_rate ?? diag.data?.pass_rate)}
              sub={'pass@k · ' + pct(s?.pass_at_k)}
            />
            <MetricCard label="pass^k" value={pct(s?.pass_pow_k)} sub={'k = ' + job.trials_per_case} />
            <MetricCard
              label={t('安全否决', 'Safety vetos')}
              value={number(s?.safety_vetos ?? diag.data?.safety_vetos)}
              sub={t('执行失败', 'Execution errors') + ' · ' + number(s?.execution_failed)}
            />
            <MetricCard label={t('总成本', 'Total cost')} value={number(s?.total_cost_micros)} sub="micros" />
          </div>
          <ErrorBanner error={diag.error} label="ASI" />
          {diag.data && <Diagnostics data={diag.data} />}
          <Results job={job} />
        </>
      )}
    </Overlay>
  );
}
