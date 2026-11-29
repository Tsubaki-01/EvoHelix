import { createContext, useContext, useEffect, useRef } from 'react';
import { ArrowUpRight, CalendarDays, Check, CircleDashed, FileCode2, FileJson2, X } from 'lucide-react';
import { blob, data } from './data/measurements';

export const UI = createContext(null);
export const useUI = () => useContext(UI);
export const pad = (v) => String(v).padStart(2, '0');
export function Inline({ children, svg = false }) {
  if (typeof children !== 'string') return children;
  const FragmentTag = svg ? 'tspan' : 'span';
  return children.split(/([+\-]?\d[\d,.]*(?:[%×])?)/g).map((p, i) =>
    i % 2 ? (
      <FragmentTag className="num" key={i}>
        {p}
      </FragmentTag>
    ) : (
      p
    )
  );
}
export function PageHead({ title, description, children }) {
  const { t } = useUI();
  return (
    <header className="page-head">
      <div>
        <h1>{t(...title)}</h1>
        <p>
          <Inline>{t(...description)}</Inline>
        </p>
      </div>
      {children || (
        <div className="snapshot">
          <CalendarDays />
          <span>{t('审计快照', 'Audit snapshot')}</span>
          <time className="num">{data.testbed.date}</time>
        </div>
      )}
    </header>
  );
}
export function IconButton({ label, icon: Icon, ...props }) {
  return (
    <button type="button" className="icon-btn" title={label} aria-label={label} {...props}>
      <Icon />
    </button>
  );
}
export function PanelHead({ icon: Icon, title, children }) {
  return (
    <div className="panel-head">
      <h2>
        {Icon && <Icon />}
        <span>
          <Inline>{title}</Inline>
        </span>
      </h2>
      {children}
    </div>
  );
}
export function Status({ value }) {
  const { t } = useUI(),
    Icon = value === 'pass' ? Check : value === 'fail' ? X : CircleDashed;
  const text =
    value === 'pass' ? t('通过', 'PASS') : value === 'fail' ? t('未通过', 'FAIL') : t('实测', 'Measured');
  return (
    <span className={'status ' + value}>
      <Icon size={12} />
      {text}
    </span>
  );
}
export function SourceLink({ id }) {
  const { t } = useUI(),
    src = data.sources[id];
  return (
    <a
      className="source-link"
      title={t('查看 Go 源码', 'Open Go source')}
      href={blob(src.path) + '#L' + src.line}
      target="_blank"
      rel="noreferrer"
    >
      <FileCode2 />
      <code>
        {src.path}
        <span className="line-no">:{src.line}</span>
      </code>
      <ArrowUpRight />
    </a>
  );
}
export function ArtifactLink({ run, file = 'report.json', full = false }) {
  const { t, openArtifact } = useUI(),
    item = data.runs[run],
    path = item.files[file];
  return (
    <button
      type="button"
      className="artifact-link"
      onClick={() => openArtifact({ run, file })}
      title={t('查看审计文件', 'Open audited artifact') + ' · ' + path}
      aria-haspopup="dialog"
    >
      <FileJson2 />
      <code>{full ? path : `${item.id}/${file}`}</code>
    </button>
  );
}
export function ArtifactDialog({ item, onClose }) {
  const { t } = useUI(),
    dialog = useRef(null),
    { run, file } = item;
  useEffect(() => {
    const el = dialog.current;
    el.showModal();
    return () => el.close();
  }, []);
  const isReport = file === 'report.json',
    body = isReport ? data.reports[run] : data.excerpts[run][file];
  return (
    <dialog
      className="evidence-dialog"
      ref={dialog}
      aria-labelledby="evidence-heading"
      onCancel={(e) => {
        e.preventDefault();
        onClose();
      }}
      onClick={(e) => {
        if (e.target === e.currentTarget) onClose();
      }}
    >
      <div>
        <div className="panel-head">
          <h2 id="evidence-heading">
            <FileJson2 />
            {t('审计文件', 'Audited artifact')}
          </h2>
          <IconButton icon={X} label={t('关闭文件', 'Close artifact')} onClick={onClose} />
        </div>
        <div className="evidence-file">
          <code>{data.runs[run].files[file]}</code>
          <small>
            {isReport
              ? t('完整报告', 'Complete report')
              : t('原始 JSON 字段摘录', 'Selected original JSON fields')}
          </small>
        </div>
        <pre tabIndex="0">{JSON.stringify(body, null, 2)}</pre>
      </div>
    </dialog>
  );
}
export function Readings({ items }) {
  const { t } = useUI();
  return (
    <dl className="readings">
      {items.map(({ label, value }) => (
        <div key={label[1]}>
          <dt>{t(...label)}</dt>
          <dd>{value}</dd>
        </div>
      ))}
    </dl>
  );
}
export function DefinitionList({ rows }) {
  return (
    <dl className="definition-list">
      {rows.map(([key, value]) => (
        <div key={key}>
          <dt>{key}</dt>
          <dd>{value}</dd>
        </div>
      ))}
    </dl>
  );
}
