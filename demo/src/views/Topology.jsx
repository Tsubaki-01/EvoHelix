import {
  Activity,
  Archive,
  Box,
  Boxes,
  Braces,
  ChartNoAxesColumn,
  ChevronLeft,
  ChevronRight,
  CircuitBoard,
  Container,
  Cpu,
  Database,
  GitBranch,
  HardDrive,
  Layers3,
  ListTree,
  RadioTower,
  Server,
  ShieldCheck,
  Workflow,
} from 'lucide-react';
import { useEffect, useId, useRef, useState } from 'react';
import { nodes } from '../data/playbooks';
import { Inline, PanelHead, useUI, pad } from '../ui';

export const nodeIcons = {
  gateway: RadioTower,
  collector: Layers3,
  kafka: ListTree,
  minio: Archive,
  etcd: GitBranch,
  canary: ShieldCheck,
  clickhouse: ChartNoAxesColumn,
  postgres: Database,
  scheduler: Workflow,
  worker: Boxes,
  sandbox: Container,
  proxy: Braces,
  topics: ListTree,
  consumer: Cpu,
  redis: HardDrive,
  llm: CircuitBoard,
};
const zones = [
  { x: 14, y: 16, label: ['在线服务', 'Online Serving'], code: 'ONLINE', icon: RadioTower },
  { x: 448, y: 16, label: ['分析与控制', 'OLAP & Control'], code: 'CONTROL', icon: Database },
  { x: 14, y: 247, label: ['评测与沙箱', 'Evaluation & Sandbox'], code: 'EVAL', icon: Box },
  { x: 448, y: 247, label: ['异步推理总线', 'Async Inference Bus'], code: 'INFERENCE', icon: Server },
];
const edges = [
  ['ingress', 'M22 95H41'],
  ['capture', 'M214 95H255'],
  ['publish', 'M342 121V146'],
  ['offload', 'M300 121V132Q300 138 293 138H138Q128 138 128 148'],
  ['ingest', 'M428 173H475'],
  ['config', 'M690 95H649'],
  ['gate', 'M776 147V122'],
  ['route', 'M562 69V62Q562 56 555 56H135Q128 56 128 63V68'],
  ['dispatch', 'M214 326H255'],
  ['tool', 'M342 352V377'],
  ['sandbox', 'M295 352V360Q295 367 288 367H136Q128 367 128 377'],
  ['state', 'M729 199V219Q729 227 721 227H350Q342 227 342 235V299'],
  ['dataset', 'M562 199V211Q562 218 554 218H247Q239 218 239 226V281Q239 289 231 289H136Q128 289 128 297V299'],
  ['outbox', 'M804 199V229Q804 237 796 237H685Q677 237 677 245V281Q677 289 669 289H570Q562 289 562 297V299'],
  ['queue', 'M428 326H475'],
  ['pull', 'M648 326H689'],
  ['model', 'M776 352V377'],
  ['limit', 'M731 352V360Q731 367 723 367H570Q562 367 562 377'],
  ['record', 'M256 404H236Q228 404 228 396V241Q228 233 220 233H170Q162 233 162 225V200'],
];
// Draw these long return paths only in the drills that exercise them.
const drillEdges = [
  ['buckets', 'M162 69V56Q162 50 168 50H770Q776 50 776 56V67'],
  ['lease', 'M370 300V221Q370 213 378 213H659Q667 213 667 205V137Q667 130 660 130H604Q598 130 598 121'],
  ['commit', 'M342 300V235Q342 227 350 227H721Q729 227 729 219V199'],
];
export default function Topology({ step, selected, onSelect, scenario, index }) {
  const { t } = useUI(),
    uid = useId().replace(/:/g, '');
  const canvas = useRef(null),
    [pan, setPan] = useState({ left: false, right: false });
  useEffect(() => {
    const el = canvas.current;
    const update = () =>
      setPan({ left: el.scrollLeft > 2, right: el.scrollLeft + el.clientWidth < el.scrollWidth - 2 });
    const observer = new ResizeObserver(update);
    observer.observe(el);
    el.addEventListener('scroll', update, { passive: true });
    update();
    return () => {
      observer.disconnect();
      el.removeEventListener('scroll', update);
    };
  }, []);
  useEffect(() => {
    const el = canvas.current,
      node = nodes.find((n) => n.id === step.nodes[0]);
    if (el.scrollWidth > el.clientWidth) el.scrollLeft = node.x > 445 ? el.scrollWidth - el.clientWidth : 0;
  }, [step]);
  function drawEdge([key, path], active) {
    const tone = active ? step.tone : 'rest';
    return (
      <g key={key} className={`edge ${tone}${active ? ' active' : ''}`} aria-hidden="true">
        <path d={path} markerEnd={`url(#${uid}-${tone})`} />
        {active && <path className="current" d={path} />}
      </g>
    );
  }
  return (
    <section className="panel topology-panel">
      <PanelHead icon={Workflow} title={t('服务拓扑', 'Service topology')}>
        <div className="map-tools">
          {(pan.left || pan.right) && (
            <div className="pan-controls">
              <button
                aria-label={t('画布向左', 'Pan canvas left')}
                title={t('画布向左', 'Pan canvas left')}
                disabled={!pan.left}
                onClick={() => canvas.current.scrollBy(-canvas.current.clientWidth * 0.9, 0)}
              >
                <ChevronLeft />
              </button>
              <button
                aria-label={t('画布向右', 'Pan canvas right')}
                title={t('画布向右', 'Pan canvas right')}
                disabled={!pan.right}
                onClick={() => canvas.current.scrollBy(canvas.current.clientWidth * 0.9, 0)}
              >
                <ChevronRight />
              </button>
            </div>
          )}
          <span className="panel-meta">
            <i className="dot blue" />
            {t('节点', 'Nodes')} <b className="num">{nodes.length}</b>
          </span>
        </div>
      </PanelHead>
      <div
        ref={canvas}
        className="canvas-wrap"
        tabIndex={0}
        aria-label={t('服务拓扑画布，可横向滚动', 'Topology canvas, scroll horizontally on small screens')}
      >
        <svg
          className="topology-svg"
          viewBox="0 0 890 464"
          role="group"
          aria-label={t('交互式服务拓扑', 'Interactive service topology')}
        >
          <defs>
            {['rest', 'primary', 'warn', 'fail'].map((v) => (
              <marker
                key={v}
                id={`${uid}-${v}`}
                viewBox="0 0 8 8"
                refX="6.8"
                refY="4"
                markerWidth="5"
                markerHeight="5"
                orient="auto"
              >
                <path
                  d="M1 1 7 4 1 7"
                  fill="none"
                  stroke={`var(--edge-${v})`}
                  strokeWidth="1.4"
                  strokeLinecap="round"
                  strokeLinejoin="round"
                />
              </marker>
            ))}
          </defs>
          {zones.map(({ x, y, label, code, icon: Icon }, i) => (
            <g className={'zone zone-' + i} key={code}>
              <rect className="zone-bg" x={x} y={y} width="426" height="200" rx="10" />
              <Icon x={x + 14} y={y + 11} width={15} height={15} />
              <text className="zone-name" x={x + 36} y={y + 24}>
                {t(...label)}
              </text>
            </g>
          ))}
          {edges.filter(([k]) => !step.edges.includes(k)).map((e) => drawEdge(e, false))}
          {[...edges, ...drillEdges].filter(([k]) => step.edges.includes(k)).map((e) => drawEdge(e, true))}
          {nodes.map((node) => {
            const { id, x, y, name, kind } = node,
              active = step.nodes.includes(id),
              isSelected = selected === id,
              Icon = nodeIcons[id],
              evalNode = ['worker', 'proxy', 'scheduler', 'sandbox'].includes(id);
            return (
              <g
                key={id}
                transform={`translate(${x - 85} ${y - 25})`}
                className={`map-node ${evalNode ? 'eval-node' : ''} ${active ? 'hot ' + step.tone : ''} ${isSelected ? 'selected' : ''}`}
                role="button"
                tabIndex="0"
                aria-pressed={isSelected}
                aria-label={`${t(...name)} · ${t('节点详情', 'Node details')}`}
                onClick={() => onSelect(id)}
                onKeyDown={(e) => {
                  if (e.key === 'Enter' || e.key === ' ') {
                    e.preventDefault();
                    onSelect(id);
                  }
                }}
              >
                <rect className="node-frame" width="170" height="50" rx="7" />
                <rect className="node-icon-bg" x="9" y="10" width="30" height="30" rx="6" />
                <Icon x={15} y={16} width={18} height={18} />
                <text className="node-name" x="47" y="22">
                  <Inline svg>{t(...name)}</Inline>
                </text>
                <text className="node-kind" x="47" y="37">
                  {t(...kind)}
                </text>
                {active && <circle cx="159" cy="9" r="3" className="node-indicator" />}
              </g>
            );
          })}
        </svg>
      </div>
      <div className="map-foot">
        <span className="legend">
          <i className={'legend-line ' + step.tone} />
          {t('当前路径', 'Active path')}
        </span>
        <span className="legend">
          <i className="legend-line idle" />
          {t('服务连接', 'Connection')}
        </span>
        <span className="map-position">
          <Activity />
          <b>{scenario.id}</b>
          <span>/</span>
          {pad(index + 1)}
        </span>
      </div>
    </section>
  );
}
