import { useState } from 'react';
import { useQueries, useQueryClient } from '@tanstack/react-query';
import {
  Activity,
  ArrowUpRight,
  CheckCircle2,
  History,
  LockKeyhole,
  Plus,
  Rocket,
  Undo2,
} from 'lucide-react';
import { createRelease, getRelease, listReleases, promoteRelease, rollbackRelease } from '../api/release';
import { promQuery, sample } from '../api/prom';
import { ActiveRoute, ErrorBanner, Fields, Overlay, PageHead, PanelHead, useUI } from '../ui';
import {
  CatalogFields,
  linkTo,
  ObjectLink,
  pct,
  ResultState,
  Select,
  stamp,
  Status,
  SubmitModal,
  Table,
  useLive,
  WriteButton,
} from '../components/Workspace';
import Comparison, { Significance } from '../components/Comparison';
import { number } from '../components/Charts';

const activeStatuses = [
  'GATE_PENDING',
  'SEALED_GATE_PENDING',
  'READY_FOR_CANARY',
  'CANARY',
  'ACTIVATING',
  'ROLLING_BACK',
];
const statuses = [
  ...activeStatuses,
  'ACTIVE',
  'ROLLED_BACK',
  'GATE_REJECTED',
  'REJECTED_SAFETY',
  'REJECTED_OVERFIT',
  'SUPERSEDED',
];
const active = (row) => activeStatuses.includes(row?.status);
const stages = [5, 25, 50, 100];
const metrics = [
  'pass_rate',
  'pass_pow_k',
  'pass_at_k',
  'tool_error_rate',
  'avg_agent_tokens',
  'cost_micros',
  'p99_latency_ms',
];

function NewRelease({ close, created }) {
  const { t } = useUI();
  function submit({
    dataset_version,
    sealed_dataset_version,
    parent_version,
    config_version,
    primary_metric,
    manual_at,
    ...options
  }) {
    return createRelease({
      dataset_version,
      sealed_dataset_version,
      parent_version,
      config_version,
      primary_metric,
      options: { ...options, manual_at: Number(manual_at) },
    });
  }
  return (
    <SubmitModal
      title={t('创建配对发布', 'Create paired release')}
      close={close}
      submit={submit}
      success={created}
    >
      <CatalogFields paired release />
      <Select name="primary_metric" label={t('主指标', 'Primary metric')} options={metrics} />
      <details>
        <summary>{t('评测与灰度选项', 'Evaluation & rollout options')}</summary>
        <div className="pair-fields">
          <label>
            trials_per_case
            <input type="number" min="1" name="trials_per_case" defaultValue="1" />
          </label>
          <Select
            label="manual_at"
            name="manual_at"
            options={[
              [0, t('自动', 'Automatic')],
              [25, '25%'],
              [50, '50%'],
              [100, '100%'],
            ]}
          />
          <label>
            observe_seconds
            <input type="number" min="1" name="observe_seconds" defaultValue="60" />
          </label>
          <label>
            min_samples
            <input type="number" min="1" name="min_samples" defaultValue="200" />
          </label>
          <label>
            significance_alpha
            <input
              type="number"
              min="0"
              max="0.999999"
              step="any"
              name="significance_alpha"
              defaultValue="0.05"
            />
          </label>
          <label>
            max_overfit_gap
            <input type="number" min="0" step="any" name="max_overfit_gap" defaultValue="0.15" />
          </label>
        </div>
      </details>
    </SubmitModal>
  );
}

function Pipeline({ release: r }) {
  const { t } = useUI();
  const sealed = !!(r.sealed_dataset_version || r.sealed_gate_result?.status);
  const rollback = ['ROLLING_BACK', 'ROLLED_BACK'].includes(r.status);
  const failed = /REJECTED|SUPERSEDED/.test(r.status);
  const reached = Math.max(r.canary_ratio, ...(r.history || []).map((h) => h.target.canary_ratio));
  const gatePassed =
    ['SEALED_GATE_PENDING', 'READY_FOR_CANARY', 'CANARY', 'ACTIVE', 'ACTIVATING'].includes(r.status) ||
    rollback ||
    r.gate_result?.status === 'READY_FOR_CANARY';
  const checks = [
    [t('可见集', 'Visible gate'), gatePassed ? 'done' : failed ? 'stopped' : 'current'],
    [
      t('L3 密封集', 'L3 sealed gate'),
      !sealed
        ? 'skip'
        : !gatePassed
          ? ''
          : failed
            ? 'stopped'
            : r.status === 'SEALED_GATE_PENDING'
              ? 'current'
              : 'done',
    ],
    ...stages.map((stage) => [
      stage + '%',
      stage === r.canary_ratio && ['CANARY', 'ACTIVATING'].includes(r.status)
        ? 'current'
        : reached >= stage || r.status === 'ACTIVE'
          ? 'done'
          : '',
    ]),
    [
      rollback ? t('回滚', 'Rollback') : t('全量上线', 'Active'),
      rollback ? 'stopped' : r.status === 'ACTIVE' ? 'done' : '',
    ],
  ];
  return (
    <div className="lifecycle">
      {checks.map(([label, state]) => (
        <div key={label} className={state}>
          <i />
          {label}
          {state === 'skip' && t(' · 跳过', ' · Skip')}
        </div>
      ))}
    </div>
  );
}

function Gate({ release: r }) {
  const { t } = useUI(),
    gate = r.gate_result;
  const checks = { ...gate?.checks };
  if (gate?.candidate && checks.safety_veto == null) checks.safety_veto = !gate.candidate.safety_vetos;
  const keys = new Set([
    'pass_rate',
    'cost_micros',
    'p99_latency_ms',
    'tool_error_rate',
    'safety_veto',
    ...Object.keys(checks),
  ]);
  return (
    <section className="panel">
      <PanelHead icon={CheckCircle2} title={t('可见集质量判定', 'Visible quality gate')}>
        <Status value={gate?.status || 'GATE_PENDING'} />
      </PanelHead>
      <div className="pad stack">
        <Fields
          items={[
            [t('基线任务', 'Baseline job'), <ObjectLink resource="jobs" id={r.baseline_job_id} />],
            [t('候选任务', 'Candidate job'), <ObjectLink resource="jobs" id={r.candidate_job_id} />],
          ]}
        />
        {gate?.reason && <p>{gate.reason}</p>}
        {gate?.baseline && gate?.candidate && gate.status !== 'GATE_PENDING' && (
          <>
            <div className="row flow">
              {[...keys].map((key) => (
                <span
                  className={'pill ' + (checks[key] == null ? '' : checks[key] ? 'pass' : 'fail')}
                  key={key}
                >
                  {checks[key] == null ? '—' : checks[key] ? '✓' : '✕'} {key}
                </span>
              ))}
            </div>
            <Comparison gate data={gate} />
          </>
        )}
      </div>
    </section>
  );
}

function Sealed({ release: r }) {
  const { t } = useUI(),
    g = r.sealed_gate_result;
  if (!r.sealed_dataset_version && !g?.status) return null;
  return (
    <section className="panel">
      <PanelHead icon={LockKeyhole} title={t('L3 密封集泛化检查', 'L3 sealed anti-overfit gate')}>
        {g?.status ? <Status value={g.status} /> : <small>{r.sealed_dataset_version}</small>}
      </PanelHead>
      <div className="pad stack">
        <p>
          {t(
            '密封集逐例数据由发布控制器严格隔离，控制台只能查看汇总结果。',
            'Sealed case data stays isolated in the release controller and is never exposed to the console.',
          )}
        </p>
        {g?.reason && <p>{g.reason}</p>}
        {g?.status && g.status !== 'SEALED_GATE_PENDING' && (
          <>
            <Fields
              items={[
                ['visible_pass_rate', pct(g.visible_pass_rate)],
                ['sealed_pass_rate', pct(g.sealed_pass_rate)],
                ['generalization_gap', number(g.generalization_gap * 100) + ' pp'],
                [
                  '95% CI',
                  '[' +
                    number((g.generalization_gap_ci_low ?? 0) * 100) +
                    ', ' +
                    number((g.generalization_gap_ci_high ?? 0) * 100) +
                    '] pp',
                ],
                ['sealed_pass_pow_k', pct(g.sealed_pass_pow_k)],
                ['candidate_safety_vetos', g.candidate_safety_vetos],
              ]}
            />
            <Significance stat={g.sealed_significance} />
          </>
        )}
      </div>
    </section>
  );
}

function CanaryMetrics({ id }) {
  const { t, connected } = useUI();
  const filter = '{release=' + JSON.stringify(id) + '}';
  const sum = (name, rate = false) => {
    const metric = 'evohelix_' + name + filter;
    return 'sum by (cohort) (' + (rate ? 'rate(' + metric + '[1m])' : metric) + ')';
  };
  const requests = sum('gateway_requests_total', true),
    samples = sum('online_eval_samples_total');
  const queries = [
    [
      t('错误率 · 1 分钟', 'Error rate · 1m'),
      '(' + sum('gateway_failed_requests_total', true) + ' or 0 * ' + requests + ') / ' + requests,
      pct,
    ],
    [
      'P99 · 1m (ms)',
      'histogram_quantile(0.99, sum by (le, cohort) (rate(evohelix_gateway_latency_ms_bucket' +
        filter +
        '[1m])))',
      number,
    ],
    [t('语义均分', 'Semantic score'), sum('online_eval_score_sum') + ' / ' + samples, (n) => number(n, 4)],
    [t('语义否决', 'Semantic vetos'), sum('online_eval_vetos_total') + ' or (0 * ' + samples + ')', number],
  ];
  const results = useQueries({
    queries: queries.map(([, expr]) => ({
      queryKey: ['canary', expr],
      queryFn: ({ signal }) => promQuery(expr, signal),
      enabled: connected,
      refetchInterval: 5000,
    })),
  });
  return (
    <section className="panel">
      <PanelHead icon={Activity} title={t('灰度遥测', 'Canary telemetry')}>
        <small>Prometheus · 5s</small>
      </PanelHead>
      {results.map((q, i) => (
        <ErrorBanner key={i} label={queries[i][0]} error={q.error} />
      ))}
      <Table heads={[t('指标', 'Metric'), 'Control', 'Candidate']}>
        {queries.map(([label, , format], i) => (
          <tr key={label}>
            <td>{label}</td>
            {['control', 'candidate'].map((cohort) => {
              const raw = results[i].data?.data.result.find((row) => row.metric.cohort === cohort)?.value[1];
              const value = sample(raw);
              return <td key={cohort}>{value !== null ? format(value) : '—'}</td>;
            })}
          </tr>
        ))}
      </Table>
    </section>
  );
}

function Controls({ release: r }) {
  const { t, notify } = useUI(),
    cache = useQueryClient();
  const [action, setAction] = useState(null);
  const next = stages.find((stage) => stage > r.canary_ratio);
  const manual = next === r.options?.manual_at;
  const rollback = action === 'rollback';
  const promoteTitle = t('批准放量', 'Approve promote'),
    rollbackTitle = t('紧急手动回滚', 'Emergency manual rollback');
  const stage = r.canary_ratio;
  function submit({ reason }) {
    if (rollback && !reason) throw new Error(t('请填写回滚原因', 'A rollback reason is required'));
    const body = { expected_stage: stage };
    return rollback ? rollbackRelease(r.release_id, { ...body, reason }) : promoteRelease(r.release_id, body);
  }
  function success() {
    for (const key of ['release', 'releases', 'active-route']) cache.invalidateQueries({ queryKey: [key] });
    notify(
      'pass',
      rollback
        ? t('回滚请求已提交', 'Rollback submitted')
        : t('已提交放量审批，等待控制器检查', 'Approval submitted for controller evaluation'),
    );
  }
  return (
    <div className={'between flow operations ' + (manual ? 'manual' : '')}>
      <div>
        <h3>
          {stage}% → {next}%
        </h3>
        <small>
          {manual
            ? t('下一档需人工批准', 'Manual approval required')
            : t('由发布控制器检查放量条件', 'Controller evaluates rollout conditions')}
        </small>
      </div>
      <div className="row flow">
        <WriteButton className={manual ? 'primary' : 'secondary'} onClick={() => setAction('promote')}>
          <ArrowUpRight />
          {promoteTitle}
        </WriteButton>
        <WriteButton className="rollback" onClick={() => setAction('rollback')}>
          <Undo2 />
          {rollbackTitle}
        </WriteButton>
      </div>
      {action && (
        <SubmitModal
          danger={rollback}
          title={rollback ? rollbackTitle : promoteTitle}
          close={() => setAction(null)}
          submit={submit}
          success={success}
          action={rollback ? t('确认回滚', 'Confirm rollback') : t('确认批准', 'Confirm approval')}
        >
          <code>
            {r.release_id} · {r.config_version} · {stage}%
          </code>
          {rollback ? (
            <>
              <p className="bad">
                {t(
                  '灰度流量将关闭，所有请求将返回稳定版本。',
                  'Stop canary traffic and return all requests to the stable version.',
                )}
              </p>
              <label>
                {t('回滚原因', 'Rollback reason')}
                <input name="reason" required defaultValue="manual rollback" />
              </label>
            </>
          ) : (
            <p>
              {t('确认批准放量至', 'Approve promotion to')} {next}%
              {t(
                '？控制器仍会检查样本数、观察时间与健康指标。',
                '? The controller still checks samples, elapsed time and health.',
              )}
            </p>
          )}
        </SubmitModal>
      )}
    </div>
  );
}

function ReleaseDetail({ id }) {
  const { t, navigate } = useUI();
  const detail = useLive(['release', id], (signal) => getRelease(id, signal), {
    refetchInterval: (q) => (active(q.state.data) ? 5000 : 15000),
  });
  const r = detail.data;
  return (
    <Overlay
      wide
      drawer
      title={t('发布详情', 'Release details') + ' · ' + id}
      close={() => navigate('#/releases')}
    >
      <ResultState query={detail} />
      {r && (
        <>
          <div className="between flow">
            <h2>
              {r.parent_version} → {r.config_version}
            </h2>
            <Status value={r.status} />
          </div>
          <Pipeline release={r} />
          {(r.rollback_reason || r.status_reason) && (
            <p className="bad">{r.rollback_reason || r.status_reason}</p>
          )}
          <Fields
            items={[
              ['dataset_version', r.dataset_version],
              ['primary_metric', r.primary_metric],
              ['generation', r.generation],
              ['applied_revision', r.applied_revision],
              ['started_at', stamp(r.started_at)],
              ['checked_at', stamp(r.checked_at)],
              ['gateway_instances', r.gateway_instances?.join(', ')],
              ['slow_hits', r.slow_hits],
            ]}
          />
          {r.status === 'CANARY' && <Controls key={r.canary_ratio} release={r} />}
          {['CANARY', 'ACTIVE', 'ROLLED_BACK'].includes(r.status) && <CanaryMetrics id={id} />}
          <Gate release={r} />
          <Sealed release={r} />
          <section className="panel">
            <PanelHead icon={History} title={t('发布审计时间线', 'Audit history')} />
            <ol className="timeline">
              {[...(r.history || [])]
                .sort((a, b) => a.generation - b.generation)
                .map((h) => (
                  <li key={h.generation}>
                    <div className="row flow">
                      <code>#{h.generation}</code>
                      <span className="pill">{h.target.canary_ratio}%</span>
                      <b>{h.reason}</b>
                    </div>
                    <p>
                      {t('决策', 'Decided')} {stamp(h.decided_at)} · {t('生效', 'Applied')}{' '}
                      {stamp(h.applied_at)} · rev {h.revision ?? '—'}
                    </p>
                  </li>
                ))}
            </ol>
            {!r.history?.length && <div className="empty">{t('暂无路由变更', 'No route changes yet')}</div>}
          </section>
        </>
      )}
    </Overlay>
  );
}

export default function Releases({ id }) {
  const { t, navigate } = useUI(),
    cache = useQueryClient();
  const [status, setStatus] = useState(''),
    [create, setCreate] = useState(false);
  const query = useLive(['releases', status], (signal) => listReleases({ status, limit: 200 }, signal), {
    refetchInterval: (q) => (q.state.data?.some(active) ? 5000 : 15000),
  });
  return (
    <>
      <PageHead
        title={t('发布与灰度控制', 'Releases & canary control')}
        description={t(
          '检查配对评测、密封集泛化表现和线上灰度流量。',
          'Inspect paired gates, sealed holdout performance and live rollout traffic.',
        )}
      >
        <WriteButton onClick={() => setCreate(true)}>
          <Plus />
          {t('创建配对发布', 'Create paired release')}
        </WriteButton>
      </PageHead>
      <ActiveRoute />
      <section className="panel">
        <PanelHead icon={Rocket} title={t('发布记录', 'Releases')}>
          <div className="row flow">
            <small>{query.data?.some(active) ? '5s' : '15s'}</small>
            <select
              aria-label={t('状态', 'Status')}
              value={status}
              onChange={(e) => setStatus(e.target.value)}
            >
              <option value="">{t('全部状态', 'All statuses')}</option>
              {statuses.map((s) => (
                <option key={s}>{s}</option>
              ))}
            </select>
          </div>
        </PanelHead>
        <Table
          heads={[
            t('发布 ID', 'Release ID'),
            t('版本变更', 'Versions'),
            t('可见数据集', 'Visible dataset'),
            t('主指标', 'Primary metric'),
            t('状态', 'Status'),
            t('灰度', 'Canary'),
            t('代次', 'Generation'),
            t('创建时间', 'Created'),
          ]}
        >
          {query.data?.map((r) => (
            <tr key={r.release_id} onClick={() => navigate(linkTo('releases', r.release_id))}>
              <td>
                <ObjectLink resource="releases" id={r.release_id} />
              </td>
              <td>
                {r.parent_version} → {r.config_version}
              </td>
              <td>{r.dataset_version}</td>
              <td>{r.primary_metric}</td>
              <td>
                <Status value={r.status} />
              </td>
              <td>{r.canary_ratio}%</td>
              <td>{r.generation}</td>
              <td>{stamp(r.created_at)}</td>
            </tr>
          ))}
        </Table>
        <ResultState query={query} empty={!query.data?.length} />
      </section>
      {create && (
        <NewRelease
          close={() => setCreate(false)}
          created={(result) => {
            setStatus('');
            cache.invalidateQueries({ queryKey: ['releases'] });
            cache.invalidateQueries({ queryKey: ['jobs'] });
            navigate(linkTo('releases', result.release_id));
          }}
        />
      )}
      {id && <ReleaseDetail key={id} id={id} />}
    </>
  );
}
