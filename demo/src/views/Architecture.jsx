import { useEffect, useState, useRef } from 'react';
import {
  Activity,
  ArrowUpRight,
  BookOpen,
  Braces,
  ChevronLeft,
  ChevronRight,
  CornerUpLeft,
  Cpu,
  DatabaseZap,
  Fingerprint,
  GitBranch,
  Layers3,
  PanelRight,
  Pause,
  Play,
  RotateCcw,
  ShieldCheck,
  Unplug,
  Workflow,
} from 'lucide-react';
import { data, number as n, ratio, speedup, rate429 } from '../data/measurements';
import { nodes, scenarios } from '../data/playbooks';
import { IconButton, Inline, PageHead, PanelHead, Readings, SourceLink, useUI, pad } from '../ui';
import Topology, { nodeIcons } from './Topology';

const scenarioIcons = [Workflow, Unplug, Fingerprint, DatabaseZap, ShieldCheck];
function KPIs() {
  const { t } = useUI(),
    { m1, m3, m4, m7 } = data;
  const context = {
    M1: t(
      `闭环峰值使用 c=${m1.concurrency}。配对 ΔP99 来自 ${n(m1.trials[0].qps)} QPS 的独立运行。`,
      `Peak at c=${m1.concurrency}. Paired ΔP99 comes from a separate ${n(m1.trials[0].qps)} QPS run.`
    ),
    M3: t(
      `串行基线按 ${m3.sample} 个实测用例外推。回放耗时为三轮中位数。`,
      `Serial baseline extrapolated from ${m3.sample} measured cases. Replay uses the median of three rounds.`
    ),
    M4: t(
      '429 覆盖均衡与限流两个突发窗口，RPM 来自限流阶段的稳态窗口。',
      '429 totals cover both burst windows. RPM utilization comes from the steady throttled window.'
    ),
    M7: t(
      '端到端计时从故障注入持续到最后一个网关确认。误回滚来自独立的短尖峰试验。',
      'End-to-end time runs from injection to the last gateway acknowledgement. False trips come from the separate spike drill.'
    ),
  };
  const cards = [
    {
      suite: 'M1',
      icon: Activity,
      label: t('网关热路径', 'Gateway hot path'),
      value: n(m1.peak),
      unit: 'QPS',
      detail: `${m1.errors} err · ΔP99 +${n(m1.trials[0].median, 3)} ms`,
      style: 'sky',
    },
    {
      suite: 'M3',
      icon: Layers3,
      label: t('确定性回放', 'Deterministic replay'),
      value: n(speedup, 1),
      unit: '×',
      detail: t(
        `${n(m3.cases)} 个用例 / ${n(m3.replay, 2)} s · ${m3.writes} 写入`,
        `${n(m3.cases)} cases / ${n(m3.replay, 2)} s · ${m3.writes} writes`
      ),
      style: 'indigo',
    },
    {
      suite: 'M4',
      icon: Cpu,
      label: t('推理配额总线', 'Inference quota bus'),
      value: ratio(m4.after.rejected, m4.after.requests),
      detail: `${n(rate429, 3)}% 429 · ${n(m4.rpm[0], 2)}% RPM`,
      style: 'teal',
    },
    {
      suite: 'M7',
      icon: ShieldCheck,
      label: t('双路径灰度回滚', 'Dual-path canary'),
      value: n(m7.rollback.fatal.injection_to_last_gateway_s, 3),
      unit: 's',
      detail: t(
        `致命故障 E2E · ${m7.spikeFalsePercent}% 误回滚`,
        `Fatal rollback E2E · ${m7.spikeFalsePercent}% false trips`
      ),
      style: 'ochre',
    },
  ];
  return (
    <div className="kpi-strip">
      {cards.map(({ suite, icon: Icon, label, value, unit, detail, style }) => (
        <a className={'kpi ' + style} key={suite} title={context[suite]} href={'#benchmarks/' + suite}>
          <div className="kpi-head">
            <span className="icon-tile">
              <Icon />
            </span>
            <span>{label}</span>
            <span className="kpi-ref">
              {suite}
              <ArrowUpRight />
            </span>
          </div>
          <div className="kpi-value">
            {value}
            {unit && <small>{unit}</small>}
          </div>
          <div className="kpi-detail">
            <Inline>{detail}</Inline>
          </div>
        </a>
      ))}
    </div>
  );
}
function Inspector({ scenario, idx, sel, setSel, jump, playing, toggle, panelRef }) {
  const { t, openArtifact } = useUI(),
    step = scenario.steps[idx],
    node = nodes.find((n) => n.id === sel),
    item = node || step;
  const Icon = node ? nodeIcons[node.id] : scenarioIcons[scenarios.indexOf(scenario)];
  return (
    <aside className="panel inspector" ref={panelRef} aria-label={t('上下文检查器', 'Context inspector')}>
      <PanelHead
        icon={PanelRight}
        title={node ? t('节点详情', 'Node inspector') : t('步骤检查器', 'Step inspector')}
      >
        {node ? (
          <button className="text-btn" onClick={() => setSel(null)}>
            <CornerUpLeft />
            {t('返回步骤', 'Back to step')}
          </button>
        ) : (
          <span className="panel-meta num">
            {scenario.id}
            <span className="faded">/</span>
            {pad(idx + 1)}
          </span>
        )}
      </PanelHead>
      <div className="inspect-body">
        <div className="step-rail" aria-label={t('步骤时间线', 'Step timeline')}>
          {scenario.steps.map((s, i) => (
            <button
              key={i}
              className={`step-pill ${i === idx ? 'on' : i < idx ? 'visited' : ''}`}
              aria-label={t('步骤', 'Step') + ' ' + (i + 1) + ' · ' + t(...s.title)}
              aria-current={i === idx ? 'step' : undefined}
              onClick={() => jump(i)}
            >
              {pad(i + 1)}
            </button>
          ))}
          <button
            className="rail-play"
            title={playing ? t('暂停', 'Pause') : t('播放', 'Play')}
            aria-label={playing ? t('暂停时间线', 'Pause timeline') : t('播放时间线', 'Play timeline')}
            onClick={toggle}
          >
            {playing ? <Pause /> : <Play />}
          </button>
        </div>
        <div className="inspector-context">
          <span className={'tiny-icon ' + (node ? 'primary' : step.tone)}>
            <Icon />
          </span>
          {node ? t(...node.kind) : t(...scenario.title)}
        </div>
        <h3>
          <Inline>{t(...(node ? node.name : step.title))}</Inline>
        </h3>
        <div className="inspect-section">
          <h4>{node ? t('组件职责', 'Responsibility') : t('发生了什么', 'What happens')}</h4>
          <p>
            <Inline>{t(...item.summary)}</Inline>
          </p>
        </div>
        <div className="inspect-section">
          <h4>{node ? t('存储与所有权', 'Storage & ownership') : t('底层原理', 'Mechanism')}</h4>
          <p>
            <Inline>{t(...(node ? node.boundary : step.mechanism))}</Inline>
          </p>
        </div>
        <div className="inspect-section">
          <h4 className="with-icon">
            <Activity />
            {t('审计遥测', 'Audited telemetry')}
          </h4>
          <Readings items={item.readings} />
        </div>
      </div>
      <div className="inspect-source">
        <div className="source-caption">
          <Braces />
          {t('Go 源码', 'Go source')}
          <button
            aria-haspopup="dialog"
            onClick={() =>
              openArtifact({
                run: item.run,
                file: item.run === 'ceiling' ? 'closed-loop.json' : 'report.json',
              })
            }
          >
            {t('审计证据', 'Evidence')} · {data.runs[item.run].id.slice(0, 2).toUpperCase()}
            <BookOpen />
          </button>
        </div>
        <SourceLink id={item.source} />
      </div>
    </aside>
  );
}
export default function Architecture() {
  const { t } = useUI(),
    [which, setWhich] = useState(0),
    [idx, setIdx] = useState(0),
    [playing, setPlaying] = useState(false),
    [sel, setSel] = useState(null);
  const inspector = useRef(null),
    scenario = scenarios[which],
    last = scenario.steps.length - 1;
  useEffect(() => {
    if (!playing) return;
    if (idx === last) {
      setPlaying(false);
      return;
    }
    const timer = setTimeout(() => setIdx((i) => i + 1), 3200);
    return () => clearTimeout(timer);
  }, [playing, idx, last]);
  function jump(i) {
    setPlaying(false);
    setSel(null);
    setIdx(i);
  }
  function toggle() {
    setSel(null);
    if (idx === last) setIdx(0);
    setPlaying((p) => !p);
  }
  function selectNode(id) {
    setPlaying(false);
    setSel(id);
    if (window.matchMedia('(max-width: 900px)').matches)
      inspector.current?.scrollIntoView({ block: 'start' });
  }
  return (
    <>
      <PageHead
        title={['架构推演', 'Architecture']}
        description={[
          '跟随请求穿过服务拓扑，逐步推演采集、回放与故障恢复。',
          'Follow a request through capture, replay and recovery across the service topology.',
        ]}
      />
      <KPIs />
      <section className="playbooks">
        <div className="scenario-head">
          <h2>
            <BookOpen />
            {t('场景剧本', 'Scenario playbooks')}
          </h2>
          <div className="play-controls">
            <IconButton icon={RotateCcw} label={t('重置场景', 'Reset scenario')} onClick={() => jump(0)} />
            <span className="control-divider" />
            <IconButton
              icon={ChevronLeft}
              label={t('上一步', 'Previous step')}
              disabled={idx === 0}
              onClick={() => jump(idx - 1)}
            />
            <button className="play-main" onClick={toggle}>
              {playing ? <Pause /> : <Play />}
              {playing ? t('暂停', 'Pause') : t('播放', 'Play')}
            </button>
            <IconButton
              icon={ChevronRight}
              label={t('下一步', 'Next step')}
              disabled={idx === last}
              onClick={() => jump(idx + 1)}
            />
          </div>
        </div>
        <div className="scenarios">
          {scenarios.map((s, i) => {
            const Icon = scenarioIcons[i];
            return (
              <button
                key={s.id}
                title={t(...s.title)}
                aria-pressed={which === i}
                className={which === i ? 'selected' : ''}
                onClick={() => {
                  setWhich(i);
                  jump(0);
                }}
              >
                <Icon />
                <span>
                  <Inline>{t(...s.name)}</Inline>
                </span>
                <small>{s.id}</small>
              </button>
            );
          })}
        </div>
      </section>
      <div className="arch-workspace">
        <Topology
          step={scenario.steps[idx]}
          selected={sel}
          onSelect={selectNode}
          scenario={scenario}
          index={idx}
        />
        <Inspector
          scenario={scenario}
          idx={idx}
          sel={sel}
          setSel={setSel}
          jump={jump}
          playing={playing}
          toggle={toggle}
          panelRef={inspector}
        />
      </div>
    </>
  );
}
