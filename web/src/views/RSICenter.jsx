import { useState } from 'react';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import { Check, GitBranch, ListFilter, Play, Search, Sparkles, X } from 'lucide-react';
import {
  calibrateJudge,
  decideTriage,
  draftRubrics,
  getExperiment,
  listCalibrations,
  listExperiments,
  listTriage,
  getPareto,
  mineBenchmark,
} from '../api/benchmark';
import { ErrorBanner, Fields, Overlay, PageHead, PanelHead, useUI } from '../ui';
import { number } from '../components/Charts';
import ParetoPlot from '../components/ParetoPlot';
import {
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
  useLive,
  WriteButton,
} from '../components/Workspace';
import { parseEditor } from '../components/form';

function MineReport({ report }) {
  const { t } = useUI();
  return (
    <section className="panel">
      <PanelHead title={t('挖掘报告', 'Mining report')}>
        <code>{report.dataset_version}</code>
      </PanelHead>
      <div className="pad">
        <Fields
          items={[
            [t('扫描', 'Scanned'), report.total_scanned],
            [t('新增待审', 'Added to triage'), report.triage_added],
            [t('训练集', 'Training split'), report.training_split?.length ?? 0],
            [t('评测集', 'Eval split'), report.eval_split?.length ?? 0],
            [
              t('优化器', 'Optimizer'),
              report.triggered ? report.trigger_id || t('已触发', 'Triggered') : t('未触发', 'Not triggered'),
            ],
          ]}
        />
      </div>
      <Table
        heads={[
          t('聚类', 'Cluster'),
          t('工具', 'Tool'),
          t('信号', 'Signal'),
          t('数量', 'Count'),
          t('代表输入', 'Representative input'),
          t('示例', 'Samples'),
        ]}
      >
        {report.clusters?.map((c, i) => (
          <tr key={i}>
            <td>{c.semantic_label || c.error_type}</td>
            <td>{c.tool_name}</td>
            <td>{c.signal_type}</td>
            <td>{c.count}</td>
            <td className="wrap-cell">{c.representative_input}</td>
            <td>
              {c.sample_traces?.map((id) => (
                <ObjectLink key={id} resource="traces" id={id} />
              ))}
            </td>
          </tr>
        ))}
      </Table>
    </section>
  );
}

function Review({ item, close }) {
  const { t, notify, readOnly } = useUI(),
    cache = useQueryClient();
  const [text, setText] = useState(pretty(item.oracle || {}));
  const [model, setModel] = useState(''),
    [hint, setHint] = useState('');
  const read = () => parseEditor(text, 'oracle', t);
  const draft = useMutation({
    mutationFn: async () => {
      const oracle = read();
      const judge_model = model.trim() || oracle.model;
      if (!judge_model)
        throw new Error(
          t('请填写 judge_model 或 Oracle 中的 model。', 'Enter judge_model or set model in the Oracle.'),
        );
      const res = await draftRubrics({
        judge_model,
        domain_hint: hint,
        cases: [{ case_id: item.id, source_trace_id: item.trace_id, input: item.input, oracle }],
      });
      return { ...oracle, ...res.cases[0].oracle };
    },
    onSuccess: (oracle) => setText(pretty(oracle)),
  });
  const decision = useMutation({
    mutationFn: (status) => decideTriage(item.id, { status, oracle: read() }),
    onSuccess: () => {
      cache.invalidateQueries({ queryKey: ['triage'] });
      notify('pass', t('已保存审核结果', 'Review saved'));
      close();
    },
  });
  const busy = draft.isPending || decision.isPending;
  return (
    <Overlay drawer title={t('人工审核', 'Review') + ' · ' + item.id} close={close}>
      <Fields
        items={[
          ['Trace ID', <ObjectLink resource="traces" id={item.trace_id} />],
          ['status', <Status value={item.status} />],
          ['error_type', item.error_type],
          ['tool_name', item.tool_name],
          ['signal_type', item.signal_type],
          ['updated_at', stamp(item.updated_at)],
        ]}
      />
      <div>
        <h3>{t('脱敏输入', 'Masked input')}</h3>
        <pre>{item.input || '—'}</pre>
      </div>
      <div>
        <h3>{t('用户纠正', 'User correction')}</h3>
        <pre>{item.correction_text || '—'}</pre>
      </div>
      <div className="pair-fields">
        <label>
          judge_model
          <input
            value={model}
            placeholder={t('默认沿用 Oracle.model', 'Defaults to Oracle.model')}
            onChange={(e) => setModel(e.target.value)}
          />
        </label>
        <label>
          domain_hint
          <input value={hint} onChange={(e) => setHint(e.target.value)} />
        </label>
      </div>
      <div className="between">
        <label htmlFor="oracle">Oracle JSON</label>
        <WriteButton className="secondary" disabled={busy} onClick={() => draft.mutate()}>
          <Sparkles />
          {draft.isPending ? t('起草中…', 'Drafting…') : t('AI 起草评分项', 'AI draft rubrics')}
        </WriteButton>
      </div>
      <ErrorBanner error={draft.error} />
      <textarea
        className="json-editor"
        id="oracle"
        spellCheck={false}
        rows="12"
        readOnly={readOnly || busy}
        value={text}
        onChange={(e) => setText(e.target.value)}
      />
      <ErrorBanner error={decision.error} />
      <div className="row end">
        <WriteButton className="secondary bad" disabled={busy} onClick={() => decision.mutate('rejected')}>
          <X />
          {t('拒绝', 'Reject')}
        </WriteButton>
        <WriteButton disabled={busy} onClick={() => decision.mutate('approved')}>
          <Check />
          {t('批准', 'Approve')}
        </WriteButton>
      </div>
    </Overlay>
  );
}

function Triage({ id }) {
  const { t, navigate } = useUI(),
    cache = useQueryClient();
  const [status, setStatus] = useState('pending'),
    [mine, setMine] = useState(false),
    [report, setReport] = useState(null);
  const filter = id ? '' : status;
  const query = useLive(['triage', filter], (signal) => listTriage({ status: filter }, signal));
  const rows = (query.data || []).filter((row) => !status || row.status === status);
  const item = query.data?.find((row) => row.id === id);
  const close = () => navigate('#/rsi');
  return (
    <>
      <div className="between flow">
        <Tabs
          items={[
            ['pending', t('待审核', 'Pending')],
            ['approved', t('已批准', 'Approved')],
            ['rejected', t('已拒绝', 'Rejected')],
            ['', t('全部', 'All')],
          ]}
          value={status}
          change={setStatus}
        />
        <WriteButton onClick={() => setMine(true)}>
          <Search />
          {t('挖掘失败用例', 'Mine badcases')}
        </WriteButton>
      </div>
      {report && <MineReport report={report} />}
      <section className="panel">
        <PanelHead icon={ListFilter} title={t('审核队列', 'Review queue')}>
          <small>{rows.length}</small>
        </PanelHead>
        <Table
          heads={[
            t('审核 ID', 'Triage ID'),
            t('状态', 'Status'),
            t('错误类型', 'Error type'),
            t('工具', 'Tool'),
            t('信号', 'Signal'),
            t('脱敏输入', 'Masked input'),
            t('创建时间', 'Created'),
          ]}
        >
          {rows.map((row) => (
            <tr key={row.id} onClick={() => navigate(linkTo('triage', row.id))}>
              <td>
                <ObjectLink resource="triage" id={row.id} />
              </td>
              <td>
                <Status value={row.status} />
              </td>
              <td>{row.error_type}</td>
              <td>{row.tool_name}</td>
              <td>{row.signal_type}</td>
              <td className="truncate">{row.input}</td>
              <td>{stamp(row.created_at)}</td>
            </tr>
          ))}
        </Table>
        <ResultState query={query} empty={!rows.length} />
      </section>
      {mine && (
        <SubmitModal
          title={t('挖掘失败用例', 'Mine badcases')}
          close={() => setMine(false)}
          submit={(values) => mineBenchmark({ ...values, trigger_optimizer: !!values.trigger_optimizer })}
          success={(data) => {
            setReport(data);
            cache.invalidateQueries({ queryKey: ['triage'] });
            cache.invalidateQueries({ queryKey: ['datasets'] });
          }}
        >
          <label>
            window_seconds
            <input type="number" name="window_seconds" defaultValue="3600" min="1" required />
          </label>
          {['parent_version', 'dataset_version', 'judge_version', 'sealed_dataset_ref'].map((name) => (
            <label key={name}>
              {name}
              <input name={name} />
            </label>
          ))}
          <label className="check">
            <input type="checkbox" name="trigger_optimizer" />
            {t('触发优化器', 'Trigger optimizer')}
          </label>
        </SubmitModal>
      )}
      {item && <Review key={id} item={item} close={close} />}
      {id && query.isSuccess && !item && (
        <Overlay drawer title={id} close={close}>
          {t('未找到审核记录', 'Triage item not found')}
        </Overlay>
      )}
    </>
  );
}

function ExperimentDetail({ record, close }) {
  const { t } = useUI();
  const r = record,
    m = r.metrics;
  return (
    <Overlay drawer title={t('实验详情', 'Experiment detail')} close={close}>
      <div className="between flow">
        <code>{r.experiment_id}</code>
        <Status value={r.status} />
      </div>
      <h2>
        {r.parent_version} → {r.config_version}
      </h2>
      <Fields
        items={[
          ['dataset_version', r.dataset_version],
          ['parent_id', <ObjectLink resource="experiments" id={r.parent_id} />],
          ['job_id', <ObjectLink resource="jobs" id={r.job_id} />],
          ['release_id', <ObjectLink resource="releases" id={r.release_id} />],
        ]}
      />
      <div>
        <h3>{t('假设', 'Hypothesis')}</h3>
        <pre>{r.hypothesis || '—'}</pre>
      </div>
      <div>
        <h3>{t('变更摘要', 'Mutation summary')}</h3>
        <pre>{r.mutation_summary || '—'}</pre>
      </div>
      <h3>{t('实验指标', 'Metrics')}</h3>
      <Fields
        items={Object.entries(m).map(([key, val]) => [
          key,
          ['pass_rate', 'pass_pow_k', 'pass_at_k', 'tool_error_rate'].includes(key) ? pct(val) : number(val),
        ])}
      />
    </Overlay>
  );
}

function Experiments({ id }) {
  const { t, navigate } = useUI();
  const [dataset, setDataset] = useState('');
  const query = useLive(['experiments', dataset], (signal) =>
    listExperiments({ dataset_version: dataset }, signal),
  );
  const pareto = useLive(['pareto', dataset], (signal) => getPareto({ dataset_version: dataset }, signal));
  const rows = query.data || [];
  const open = (key) => navigate(linkTo('experiments', key));
  const close = () => navigate('#/rsi');
  const record = rows.find((r) => r.experiment_id === id);
  const detail = useLive(['experiment', id], (signal) => getExperiment(id, signal), {
    enabled: !!id && !record && !query.isPending,
  });
  const selected = record || detail.data;
  return (
    <>
      <form
        className="row dataset-search"
        onSubmit={(e) => {
          e.preventDefault();
          setDataset(e.currentTarget.elements.dataset_version.value.trim());
        }}
      >
        <input
          name="dataset_version"
          aria-label="dataset_version"
          placeholder={t('所有数据集 · dataset_version', 'All datasets · dataset_version')}
        />
        <button>
          <Search />
          {t('筛选', 'Filter')}
        </button>
      </form>
      <ResultState query={query} />
      <ErrorBanner error={pareto.error} label="Pareto" />
      {query.data && <ParetoPlot records={rows} frontier={pareto.data || []} open={open} />}
      <section className="panel">
        <PanelHead icon={GitBranch} title={t('实验因果谱系', 'Causal lineage')}>
          {rows.length}
        </PanelHead>
        <Table
          heads={[
            t('实验', 'Experiment'),
            t('父实验', 'Parent'),
            t('配置变更', 'Config lineage'),
            t('数据集', 'Dataset'),
            t('状态', 'Status'),
            'Pass rate',
            'pass^k',
            'P99 · ms',
            'cost_micros',
            t('创建时间', 'Created'),
          ]}
        >
          {rows.map((r) => (
            <tr key={r.experiment_id} onClick={() => open(r.experiment_id)}>
              <td>
                <ObjectLink resource="experiments" id={r.experiment_id} />
              </td>
              <td>{r.parent_id || '—'}</td>
              <td>
                {r.parent_version} → {r.config_version}
              </td>
              <td>{r.dataset_version}</td>
              <td>
                <Status value={r.status} />
              </td>
              <td>{pct(r.metrics.pass_rate)}</td>
              <td>{pct(r.metrics.pass_pow_k)}</td>
              <td>{number(r.metrics.p99_latency_ms)}</td>
              <td>{number(r.metrics.cost_micros)}</td>
              <td>{stamp(r.created_at)}</td>
            </tr>
          ))}
        </Table>
      </section>
      {selected && <ExperimentDetail record={selected} close={close} />}
      {id && !selected && (
        <Overlay drawer title={id} close={close}>
          <ResultState query={detail} />
        </Overlay>
      )}
    </>
  );
}

function Calibration({ report: r }) {
  const { t } = useUI();
  return (
    <article className="panel">
      <PanelHead title={r.judge_version}>
        <Status value={r.passed ? 'PASS' : 'FAIL'} />
      </PanelHead>
      <div className="pad stack">
        <div className="between flow">
          <code>
            {r.judge_model} · n={r.sample_count}
          </code>
          <small>{stamp(r.calibrated_at)}</small>
        </div>
        <div className="confusion">
          <Table heads={[t('真实 / 预测', 'Actual / predicted'), '+', '−']}>
            {[
              ['+', 'tp', 'fn'],
              ['−', 'fp', 'tn'],
            ].map(([label, ...cells]) => (
              <tr key={label}>
                <th>{label}</th>
                {cells.map((key) => (
                  <td key={key} className={key.startsWith('t') ? 'diff-add' : 'diff-remove'}>
                    {key.toUpperCase()} <b>{r.confusion[key]}</b>
                  </td>
                ))}
              </tr>
            ))}
          </Table>
        </div>
        <Fields
          items={[
            [t('准确率', 'Accuracy'), pct(r.accuracy)],
            [
              'Cohen’s κ · min ' + r.min_kappa,
              r.kappa_undefined ? t('未定义', 'Undefined') : number(r.cohens_kappa, 4),
            ],
            ['veto_fnr · max ' + pct(r.max_veto_fnr), pct(r.veto_fnr)],
            ['length_bias_rate · max ' + pct(r.max_length_bias_rate), pct(r.length_bias_rate)],
            ['TPR', pct(r.tpr)],
            ['TNR', pct(r.tnr)],
          ]}
        />
        {r.reason && <p>{r.reason}</p>}
      </div>
    </article>
  );
}

function Calibrations() {
  const { t } = useUI(),
    cache = useQueryClient();
  const [create, setCreate] = useState(false);
  const query = useLive(['calibrations'], (signal) => listCalibrations({}, signal));
  return (
    <>
      <div className="between flow">
        <small>
          {t('校准报告按裁判版本保存，创建后不可修改。', 'Reports are immutable per judge version.')}
        </small>
        <WriteButton onClick={() => setCreate(true)}>
          <Play />
          {t('运行校准', 'Run calibration')}
        </WriteButton>
      </div>
      <ResultState query={query} empty={!query.data?.length} />
      <div className="calibrations">
        {query.data?.map((r) => (
          <Calibration report={r} key={r.judge_version} />
        ))}
      </div>
      {create && (
        <SubmitModal
          title={t('运行校准', 'Run calibration')}
          close={() => setCreate(false)}
          submit={(values) =>
            calibrateJudge({ ...values, samples: parseEditor(values.samples, 'samples', t) })
          }
          success={() => cache.invalidateQueries({ queryKey: ['calibrations'] })}
        >
          <div className="pair-fields">
            {['judge_version', 'judge_model'].map((key) => (
              <label key={key}>
                {key}
                <input name={key} required />
              </label>
            ))}
          </div>
          {Object.entries({ min_kappa: 0.75, max_veto_fnr: 0, max_length_bias_rate: 0.1 }).map(
            ([key, val]) => (
              <label key={key}>
                {key}
                <input type="number" name={key} min="0" max="1" step="any" defaultValue={val} required />
              </label>
            ),
          )}
          <label>
            samples · JSON
            <textarea
              name="samples"
              required
              rows="9"
              placeholder={pretty([
                {
                  sample_id: '',
                  input: '',
                  output: '',
                  rubric_items: [{ id: '', level: 'essential', description: '' }],
                  expected_passed: true,
                },
              ])}
            />
          </label>
        </SubmitModal>
      )}
    </>
  );
}

export default function RSICenter({ id, resource }) {
  const { t } = useUI();
  const [tab, setTab] = useState(resource === 'experiments' ? 'experiments' : 'triage');
  const active = id ? resource : tab;
  return (
    <>
      <PageHead
        title={t('RSI 中心', 'RSI Center')}
        description={t(
          '审核线上失败用例，追踪实验谱系与裁判校准结果。',
          'Review live failures, trace experiment lineage and inspect judge calibration.',
        )}
      />
      <Tabs
        value={active}
        change={setTab}
        items={[
          ['triage', t('人工审核与挖掘', 'HITL triage & mining')],
          ['experiments', t('实验与帕累托前沿', 'Experiments & Pareto frontier')],
          ['calibration', t('裁判校准', 'Judge calibration')],
        ]}
      />
      {active === 'experiments' ? (
        <Experiments id={id} />
      ) : active === 'triage' ? (
        <Triage id={id} />
      ) : (
        <Calibrations />
      )}
    </>
  );
}
