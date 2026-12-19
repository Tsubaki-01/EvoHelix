import { createContext, useContext, useEffect, useRef } from 'react';
import { AlertCircle, ArrowUpRight, Construction, X } from 'lucide-react';
import { useQuery } from '@tanstack/react-query';
import { getRoute } from './api/release';

export const UIContext = createContext(null);
export const useUI = () => useContext(UIContext);

export function useActiveRoute() {
  const { connected } = useUI();
  return useQuery({
    queryKey: ['active-route'],
    queryFn: getRoute,
    enabled: connected,
    refetchInterval: 5000,
    select: (route) => ({ ...route, canary_version: route.canary_version ?? route.candidate_version }),
  });
}

export function IconButton({ icon: Icon, label, ...props }) {
  return (
    <button type="button" className="icon-btn" title={label} aria-label={label} {...props}>
      <Icon />
    </button>
  );
}

export function GrafanaLink({ compact }) {
  const { status, t } = useUI();
  if (!status?.grafana_url) return null;
  return (
    <a className="btn" target="_blank" rel="noreferrer" href={status.grafana_url} title="Grafana">
      <span>{compact ? 'Grafana' : t('在 Grafana 中打开', 'Open in Grafana')}</span> <ArrowUpRight />
    </a>
  );
}

export function PageHead({ title, description, children }) {
  return (
    <header className="page-head">
      <div>
        <h1>{title}</h1>
        <p>{description}</p>
      </div>
      {children}
    </header>
  );
}

export function PanelHead({ title, icon: Icon, children }) {
  return (
    <div className="panel-head">
      <h2>
        {Icon && <Icon />}
        {title}
      </h2>
      {children}
    </div>
  );
}

export function ErrorBanner({ error, label }) {
  if (!error) return null;
  return (
    <div className="error" role="alert">
      <AlertCircle />
      <span>
        {label && <strong>{label} · </strong>}
        {error.status && 'HTTP ' + error.status + ' · '}
        {error.message}
      </span>
    </div>
  );
}

export function Overlay({ title, close, drawer, children }) {
  const { t } = useUI();
  const dialog = useRef(null);
  useEffect(() => {
    const el = dialog.current;
    el.showModal();
    return () => el.close();
  }, []);
  return (
    <dialog
      ref={dialog}
      aria-label={title}
      className={drawer ? 'drawer' : 'modal'}
      onCancel={close}
      onClick={(event) => {
        if (event.target === dialog.current) close();
      }}
    >
      <section>
        <PanelHead title={title}>
          <IconButton icon={X} label={t('关闭', 'Close')} onClick={close} />
        </PanelHead>
        <div className="pad stack">{children}</div>
      </section>
    </dialog>
  );
}

export function Fields({ items }) {
  return (
    <dl className="fields">
      {items.map(([key, value]) => (
        <div key={key}>
          <dt>{key}</dt>
          <dd>{value === '' || value == null ? '—' : value}</dd>
        </div>
      ))}
    </dl>
  );
}

export function Placeholder({ title, id, resource }) {
  const { t } = useUI();
  return (
    <section className="panel placeholder">
      <Construction />
      <h1>{title}</h1>
      {id && (
        <code>
          {resource} / {id}
        </code>
      )}
      <p>{t('此工作区正在开发中', 'This workspace is under development.')}</p>
    </section>
  );
}
