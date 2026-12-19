import { Fields, PanelHead, useUI } from '../ui';
import { number } from './Charts';
import { ObjectLink, pct, Table } from './Workspace';

const decimal = (n) => (n == null ? '—' : Number(n.toPrecision(6)).toString());
const interval = (stat) => '[' + decimal(stat.ci_low) + ', ' + decimal(stat.ci_high) + ']';
const method = (name) =>
  ({
    exact_mcnemar: 'Exact McNemar',
    paired_cluster_bootstrap: 'Paired cluster bootstrap',
    permutation: 'Permutation',
  })[name] || name;

export function Significance({ stat }) {
  const { t } = useUI();
  if (!stat) return null;
  const checks = Object.entries(stat.secondary_checks || {});
  const ci = pct(1 - (stat.alpha ?? 0.05)) + ' CI';
  return (
    <div className="stat-test stack">
      <div className="between flow">
        <h3>
          {method(stat.method)} · {stat.metric}
        </h3>
        <div className="row">
          <span className={'pill ' + (stat.significant ? 'pass' : '')}>
            {stat.significant ? t('显著', 'Significant') : t('不显著', 'Not significant')}
          </span>
          {stat.low_power && <span className="pill warn">{t('统计功效不足', 'Low power')}</span>}
        </div>
      </div>
      <Fields
        items={[
          [
            stat.method === 'paired_cluster_bootstrap'
              ? t('置换检验 p 值', 'Permutation p-value')
              : 'p-value',
            decimal(stat.p_value),
          ],
          [ci, interval(stat)],
          ['α', stat.alpha],
          [t('增益', 'Gain'), decimal(stat.gain)],
        ]}
      />
      {!!checks.length && (
        <Table
          heads={[
            t('次要指标', 'Secondary check'),
            t('方法', 'Method'),
            t('增益', 'Gain'),
            ci,
            t('结果', 'Result'),
          ]}
        >
          {checks.map(([key, c]) => (
            <tr key={key}>
              <td>{c.metric || key}</td>
              <td>{method(c.method)}</td>
              <td>{decimal(c.gain)}</td>
              <td>{c.method === 'ratio_bound' ? '—' : interval(c)}</td>
              <td>
                <span className={'pill ' + (c.passed ? 'pass' : 'fail')}>{c.passed ? 'PASS' : 'FAIL'}</span>{' '}
                {c.low_power && t('功效不足', 'Low power')}
              </td>
            </tr>
          ))}
        </Table>
      )}
    </div>
  );
}

export default function Comparison({ data, gate = false }) {
  const { t } = useUI();
  const { baseline: a, candidate: b } = data;
  const rows = [
    ['pass_rate', (r) => pct(r.pass_rate ?? 0)],
    ['pass^k', (r) => pct(r.pass_pow_k ?? 0)],
    ['pass@k', (r) => pct(r.pass_at_k ?? 0)],
    ['cost_micros', (r) => number(r.cost_micros ?? 0)],
    ['P99 · ms', (r) => number(r.p99)],
    ['tool_error_rate', (r) => pct(r.calls ? r.errors / r.calls : null)],
    ['safety_vetos', (r) => r.safety_vetos ?? 0],
  ];
  return (
    <div className="stack">
      {gate ? (
        <Table heads={[t('指标', 'Metric'), t('基线', 'Baseline'), t('候选', 'Candidate')]}>
          {rows.map(([name, read]) => (
            <tr key={name}>
              <td>{name}</td>
              <td>{read(a)}</td>
              <td>{read(b)}</td>
            </tr>
          ))}
        </Table>
      ) : (
        <div className="comparison">
          {[
            [a, t('基线', 'Baseline'), data.baseline_job_id],
            [b, t('候选', 'Candidate'), data.candidate_job_id],
          ].map(([stats, title, id]) => (
            <article className="panel" key={title}>
              <PanelHead title={title}>{id && <ObjectLink resource="jobs" id={id} />}</PanelHead>
              <div className="pad">
                <strong>{pct(stats.pass_rate ?? 0)}</strong> <small>{t('通过率', 'Pass rate')}</small>
                <Fields items={rows.slice(1).map(([key, read]) => [key, read(stats)])} />
              </div>
            </article>
          ))}
        </div>
      )}
      <div className="outcomes">
        {[
          [t('胜', 'Wins'), data.wins],
          [t('负', 'Losses'), data.losses],
          [t('平', 'Ties'), data.ties],
        ].map(([label, count]) => (
          <span key={label}>
            {label} <b>{count ?? 0}</b>
          </span>
        ))}
        {data.pass_rate_delta != null && (
          <span>
            Δ pass_rate <b>{number(data.pass_rate_delta * 100)} pp</b>
          </span>
        )}
        {gate && (
          <span>
            cost_roi_ratio <b>{number(data.cost_roi_ratio ?? (a.cost_micros > 0 ? 0 : null), 4)}</b>
          </span>
        )}
      </div>
      <Significance stat={data.significance} />
    </div>
  );
}
