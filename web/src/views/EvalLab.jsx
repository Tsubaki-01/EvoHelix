import { useState } from 'react';
import { useQueryClient } from '@tanstack/react-query';
import { Boxes, FileJson, GitCompare, ListChecks, Plus } from 'lucide-react';
import { PageHead, PanelHead, ErrorBanner, Fields, useUI } from '../ui';
import {
  compareJobs,
  createABCompare,
  createJob,
  getConfig,
  getDataset,
  getDatasetSummary,
  listJobs,
  putConfig,
  putDataset,
} from '../api/scheduler';
import { number } from '../components/Charts';
import {
  CatalogFields,
  linkTo,
  ObjectLink,
  pct,
  pretty,
  ResultState,
  Select,
  stamp,
  Status,
  SubmitModal,
  Table,
  Tabs,
  useCatalog,
  useLive,
  WriteButton,
} from '../components/Workspace';
import { parseEditor } from '../components/form';
import Comparison from '../components/Comparison';
import ConfigDiff from '../components/ConfigDiff';
import JobDrawer, { Progress, running } from '../components/JobDrawer';

function NewJob({ paired, close, created }) {
  const { t } = useUI();
  function submit({ min_completed, min_pass_rate, max_safety_vetos, ...body }) {
    if (min_completed != null || min_pass_rate != null || max_safety_vetos != null)
      body.early_abort = { min_completed, min_pass_rate, max_safety_vetos };
    return paired ? createABCompare(body) : createJob(body);
  }
  return (
    <SubmitModal
      title={paired ? t('提交配对 A/B', 'Submit paired A/B') : t('提交评测任务', 'Submit eval job')}
      submit={submit}
      close={close}
      success={created}
    >
      <CatalogFields paired={paired} />
      <div className="pair-fields">
        <label>
          {t('每例试次', 'Trials per case')}
          <input name="trials_per_case" type="number" min="1" defaultValue="1" required />
        </label>
        <Select label={t('模式', 'Mode')} name="mode" options={['full', 'prefix_fork']} />
      </div>
      <details>
        <summary>{t('提前终止阈值（可选）', 'Early abort thresholds (optional)')}</summary>
        <div className="stack">
          <label>
            min_completed
            <input name="min_completed" type="number" min="0" />
          </label>
          <label>
            min_pass_rate
            <input name="min_pass_rate" type="number" min="0" max="1" step="any" />
          </label>
          <label>
            max_safety_vetos
            <input name="max_safety_vetos" type="number" min="0" />
          </label>
        </div>
      </details>
    </SubmitModal>
  );
}

function JobList({ jobs, filters, change, action }) {
  const { t, navigate } = useUI();
  const configs = useCatalog('configs'),
    datasets = useCatalog('datasets');
  return (
    <section className="panel">
      <PanelHead title={t('评测任务', 'Evaluation jobs')} icon={ListChecks}>
        <div className="row flow">
          <small>
            {jobs.data?.some(running)
              ? t('每 4 秒刷新', 'Refresh every 4s')
              : t('每 15 秒刷新', 'Refresh every 15s')}
          </small>
          {action}
        </div>
      </PanelHead>
      <div className="pad form-grid">
        {[
          ['status', t('状态', 'Status'), ['PENDING', 'RUNNING', 'COMPLETED', 'ABORTED', 'FAILED']],
          ['dataset_version', t('数据集', 'Dataset'), datasets.data?.map((d) => d.version)],
          ['config_version', t('配置', 'Config'), configs.data?.map((c) => c.version)],
        ].map(([key, label, options]) => (
          <Select
            key={key}
            label={label}
            name={key}
            options={options || []}
            blank={t('全部', 'All')}
            value={filters[key] || ''}
            onChange={(e) => change({ ...filters, [key]: e.target.value })}
          />
        ))}
      </div>
      <ErrorBanner error={configs.error} label="configs" />
      <ErrorBanner error={datasets.error} label="datasets" />
      <Table
        heads={[
          t('任务', 'Job'),
          t('数据集 / 配置', 'Dataset / config'),
          t('状态', 'Status'),
          t('进度', 'Progress'),
          'Pass rate',
          'pass^k',
          t('安全否决', 'Vetos'),
          t('成本 · µ', 'Cost · µ'),
          t('创建时间', 'Created'),
        ]}
      >
        {jobs.data?.map((j) => (
          <tr key={j.job_id} onClick={() => navigate(linkTo('jobs', j.job_id))}>
            <td>
              <ObjectLink resource="jobs" id={j.job_id} />
            </td>
            <td>
              {j.dataset_version} / {j.config_version}
            </td>
            <td>
              <Status value={j.status} />
            </td>
            <td>
              <Progress job={j} />
            </td>
            <td>{pct(j.summary?.pass_rate)}</td>
            <td>{pct(j.summary?.pass_pow_k)}</td>
            <td>{number(j.summary?.safety_vetos)}</td>
            <td>{number(j.summary?.total_cost_micros)}</td>
            <td>{stamp(j.created_at)}</td>
          </tr>
        ))}
      </Table>
      <ResultState query={jobs} empty={!jobs.data?.length} />
    </section>
  );
}

function ABCompare({ jobs, pair, setPair, action }) {
  const { t } = useUI();
  const [a, b] = pair;
  const rows = jobs.data || [];
  const selected = pair.map((id) => rows.find((row) => row.job_id === id));
  const pending = selected.some(running);
  const query = useLive(['comparison', a, b, pending], (signal) => compareJobs(a, b, signal), {
    enabled: !!(a && b && a !== b),
    refetchInterval: pending ? 4000 : false,
  });
  return (
    <section className="panel">
      <PanelHead icon={GitCompare} title={t('配对比较', 'Paired comparison')}>
        {action}
      </PanelHead>
      <div className="pad stack">
        <form
          key={JSON.stringify(pair)}
          className="compare-form"
          onSubmit={(e) => {
            e.preventDefault();
            const { jobA, jobB } = e.currentTarget.elements;
            setPair([jobA.value.trim(), jobB.value.trim()]);
          }}
        >
          {[t('基线任务', 'Baseline job'), t('候选任务', 'Candidate job')].map((label, i) => (
            <label key={label}>
              {label}
              <input
                list="visible-job-ids"
                placeholder={t('选择或输入任务 ID', 'Select or enter job ID')}
                name={i ? 'jobB' : 'jobA'}
                defaultValue={pair[i]}
                required
              />
            </label>
          ))}
          <button>
            <GitCompare />
            {t('比较', 'Compare')}
          </button>
        </form>
        <datalist id="visible-job-ids">
          {rows.map((row) => (
            <option key={row.job_id} value={row.job_id}>
              {row.config_version} · {row.dataset_version} · {row.status}
            </option>
          ))}
        </datalist>
        <ErrorBanner error={jobs.error} />
        {a && b && a !== b ? (
          <>
            {pending && (
              <p>
                {t(
                  '任务运行中，当前结果每 4 秒刷新。',
                  'Jobs are running. Partial results refresh every 4 seconds.',
                )}
              </p>
            )}
            <ResultState query={query} />
            {query.data && <Comparison data={query.data} />}
          </>
        ) : (
          <div className="empty">
            {t(
              '选择两个不同的可见任务或提交新配对。',
              'Select two different visible jobs or submit a new pair.',
            )}
          </div>
        )}
      </div>
    </section>
  );
}

function Evaluations({ paired, id }) {
  const { t, navigate } = useUI(),
    cache = useQueryClient();
  const [filters, setFilters] = useState({});
  const [pair, setPair] = useState(['', '']);
  const [create, setCreate] = useState(false);
  const params = paired ? {} : filters;
  const jobs = useLive(['jobs', params], (signal) => listJobs({ ...params, limit: 200 }, signal), {
    refetchInterval: (q) => (q.state.data?.some(running) ? 4000 : 15000),
  });
  function created(data) {
    cache.invalidateQueries({ queryKey: ['jobs'] });
    if (paired) setPair([data.baseline_job_id, data.candidate_job_id]);
    else {
      setFilters({});
      navigate(linkTo('jobs', data.job_id));
    }
  }
  const action = (
    <WriteButton onClick={() => setCreate(true)}>
      <Plus />
      {paired ? t('提交配对 A/B', 'Submit paired A/B') : t('提交评测任务', 'Submit eval job')}
    </WriteButton>
  );
  return (
    <>
      {paired ? (
        <ABCompare jobs={jobs} pair={pair} setPair={setPair} action={action} />
      ) : (
        <JobList jobs={jobs} filters={filters} change={setFilters} action={action} />
      )}
      {create && <NewJob paired={paired} close={() => setCreate(false)} created={created} />}
      {id && <JobDrawer key={id} id={id} close={() => navigate('#/eval')} />}
    </>
  );
}

function DatasetPreview({ version }) {
  const { t } = useUI();
  const summary = useLive(['dataset-summary', version], (signal) => getDatasetSummary(version, signal));
  const data = useLive(['dataset', version], (signal) => getDataset(version, signal));
  const info = summary.data;
  return (
    <div className="stack">
      <ResultState query={summary} />
      {info && (
        <Fields
          items={[
            [t('用例数', 'Cases'), info.case_count],
            ['judge_version', info.judge_version],
            ['judge_models', info.judge_models?.join(', ')],
            ['uses_judge', String(!!info.uses_judge)],
            ['uses_tools', String(info.uses_tools)],
          ]}
        />
      )}
      <ResultState query={data} />
      <div className="cases">
        {data.data?.cases.map((row) => (
          <details key={row.case_id}>
            <summary>
              {row.case_id} · {row.input?.slice(0, 90)}
            </summary>
            <pre>{pretty(row)}</pre>
          </details>
        ))}
      </div>
    </div>
  );
}

function ConfigPreview({ version, versions, select }) {
  const { t } = useUI();
  const [right, setRight] = useState('');
  const leftConfig = useLive(['config', version], (signal) => getConfig(version, signal));
  const rightConfig = useLive(['config', right], (signal) => getConfig(right, signal), { enabled: !!right });
  return (
    <div className="stack">
      <div className="pair-fields">
        <Select
          label={t('左侧版本', 'Left version')}
          value={version}
          options={versions}
          onChange={(e) => select(e.target.value)}
        />
        <Select
          label={t('右侧版本', 'Right version')}
          blank={t('仅查看左侧', 'View left only')}
          value={right}
          options={versions}
          onChange={(e) => setRight(e.target.value)}
        />
      </div>
      <ResultState query={leftConfig} />
      {right && <ResultState query={rightConfig} />}
      {leftConfig.data &&
        (right && rightConfig.data ? (
          <ConfigDiff left={leftConfig.data} right={rightConfig.data} />
        ) : (
          <pre>{pretty(leftConfig.data)}</pre>
        ))}
    </div>
  );
}

function Catalog({ configs }) {
  const { t } = useUI(),
    cache = useQueryClient();
  const type = configs ? 'configs' : 'datasets';
  const catalog = useCatalog(type);
  const [selected, select] = useState('');
  const [create, setCreate] = useState(false);
  const versions = catalog.data?.map((row) => row.version) || [];
  const version = selected || versions[0];
  const title = configs ? t('创建配置', 'Create config') : t('创建数据集', 'Create dataset');
  function save({ version, editor }) {
    const body = parseEditor(editor, configs ? 'config' : 'dataset', t);
    return (configs ? putConfig : putDataset)(version, body);
  }
  return (
    <>
      <div className="between flow">
        <span className="pill">
          {configs
            ? t('不可变配置', 'Immutable configs')
            : t(
                '仅 datasets/visible/ · L3 由发布控制器隔离',
                'datasets/visible/ only · L3 isolated by release-controller',
              )}
        </span>
        <WriteButton onClick={() => setCreate(true)}>
          <Plus />
          {title}
        </WriteButton>
      </div>
      <div className="catalog">
        <section className="panel">
          <PanelHead
            icon={configs ? FileJson : Boxes}
            title={configs ? t('配置版本', 'Config versions') : t('可见数据集', 'Visible datasets')}
          >
            {versions.length}
          </PanelHead>
          <ResultState query={catalog} empty={!versions.length} />
          {catalog.data?.map((row) => (
            <button
              key={row.version}
              className="catalog-item"
              aria-pressed={version === row.version}
              onClick={() => select(row.version)}
            >
              <code>{row.version}</code>
              {configs && (
                <small>
                  {row.model} · rev {row.create_revision} / {row.mod_revision}
                </small>
              )}
            </button>
          ))}
        </section>
        {version && (
          <section className="panel pad stack">
            <h2>{version}</h2>
            {configs ? (
              <ConfigPreview version={version} versions={versions} select={select} />
            ) : (
              <DatasetPreview version={version} />
            )}
          </section>
        )}
      </div>
      {create && (
        <SubmitModal
          title={title}
          submit={save}
          close={() => setCreate(false)}
          success={(_, values) => {
            cache.invalidateQueries({ queryKey: [type] });
            select(values.version);
          }}
        >
          <label>
            {t('版本', 'Version')}
            <input name="version" required />
          </label>
          <label>
            {configs ? 'ConfigEnvelope JSON' : 'Dataset JSON'}
            <textarea
              name="editor"
              required
              rows="12"
              spellCheck={false}
              placeholder={pretty(
                configs
                  ? { model: '', payload: { system: '' } }
                  : { cases: [{ case_id: 'example', input: '', oracle: { expected: '' } }] },
              )}
            />
          </label>
        </SubmitModal>
      )}
    </>
  );
}

export default function EvalLab({ id }) {
  const { t } = useUI();
  const [tab, setTab] = useState('jobs');
  const active = id && tab !== 'compare' ? 'jobs' : tab;
  return (
    <>
      <PageHead
        title={t('评测与 A/B', 'Eval & A/B')}
        description={t(
          '跟踪评测任务，比较配对结果，检查配置与可见数据集。',
          'Track evaluations, compare paired runs and inspect versioned inputs.',
        )}
      />
      <Tabs
        items={[
          ['jobs', t('任务与诊断', 'Jobs & diagnostics')],
          ['compare', t('A/B 比较', 'A/B compare')],
          ['configs', t('配置与差异', 'Configs & diff')],
          ['datasets', t('可见数据集', 'Visible datasets')],
        ]}
        value={active}
        change={setTab}
      />
      {active === 'jobs' || active === 'compare' ? (
        <Evaluations paired={active === 'compare'} id={id} />
      ) : (
        <Catalog configs={active === 'configs'} key={active} />
      )}
    </>
  );
}
