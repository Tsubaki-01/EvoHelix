import { createContext, useContext, useEffect, useRef } from 'react';
import { AlertCircle, ArrowUpRight, GitFork, X } from 'lucide-react';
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

export function Overlay({ title, close, drawer, wide, children }) {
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
      className={drawer ? (wide ? 'drawer wide' : 'drawer') : 'modal'}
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

export function ActiveRoute() {
  const { t } = useUI();
  const { data: route, error } = useActiveRoute();
  const ratio = route?.canary_ratio;
  return (
    <section className="panel">
      <div className="route">
        <h2>
          <GitFork />
          {t('当前路由', 'Active route')}
        </h2>
        <div>
          <small>{t('稳定版本', 'Stable')}</small>
          <code>{route?.stable_version || '—'}</code>
        </div>
        <div>
          <small>{t('灰度版本', 'Canary')}</small>
          <code>{route?.canary_version || '—'}</code>
        </div>
        <div>
          <small>{t('灰度流量', 'Canary traffic')}</small>
          <div className="row">
            <div className="track">
              <i style={{ width: (ratio || 0) + '%' }} />
            </div>
            <code>{ratio == null ? '—' : ratio + '%'}</code>
          </div>
        </div>
        <div>
          <small>{t('代次', 'Generation')}</small>
          <code>{route?.generation ?? '—'}</code>
        </div>
        <div>
          <small>{t('发布 ID', 'Release ID')}</small>
          {route?.release_id ? (
            <a href={'#/releases/' + encodeURIComponent(route.release_id)}>
              {route.release_id}
              <ArrowUpRight />
            </a>
          ) : (
            '—'
          )}
        </div>
      </div>
      <ErrorBanner error={error} label="GET /route" />
    </section>
  );
}
