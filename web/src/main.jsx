import { useEffect, useState } from 'react';
import { createRoot } from 'react-dom/client';
import { QueryClient, QueryClientProvider, useQuery } from '@tanstack/react-query';
import {
  Activity,
  FlaskConical,
  GitBranch,
  KeyRound,
  LockKeyhole,
  Moon,
  Network,
  Rocket,
  Sun,
  Terminal,
  X,
} from 'lucide-react';
import { apiFetch, getToken, setToken } from './api/client';
import { ErrorBanner, GrafanaLink, IconButton, Overlay, UIContext, useUI } from './ui';
import Overview from './views/Overview';
import Playground from './views/Playground';
import EvalLab from './views/EvalLab';
import RSICenter from './views/RSICenter';
import Releases from './views/Releases';
import Telemetry from './views/Telemetry';
import helix from './assets/helix.svg';
import './styles.css';

const client = new QueryClient({ defaultOptions: { queries: { retry: 1, refetchOnWindowFocus: false } } });
const tabs = [
  ['overview', '总览', 'Overview', Network, Overview],
  ['playground', '调试与追踪', 'Playground & Traces', Terminal, Playground],
  ['eval', '评测与 A/B', 'Eval & A/B', FlaskConical, EvalLab],
  ['rsi', 'RSI 中心', 'RSI Center', GitBranch, RSICenter],
  ['releases', '发布', 'Releases', Rocket, Releases],
  ['telemetry', '系统遥测', 'Telemetry', Activity, Telemetry],
];
const parents = { traces: 'playground', jobs: 'eval', triage: 'rsi', experiments: 'rsi' };

function readHash() {
  const [resource, id] = location.hash.slice(2).split('/');
  const tab = tabs.find(([key]) => key === (parents[resource] || resource)) || tabs[0];
  return { tab, resource, id: id && decodeURIComponent(id) };
}

function Topbar({ current, offline, setLanguage, setTheme }) {
  const { t, status, openTokenModal, theme, language } = useUI();
  const services = Object.values(status?.services || {});
  const count = services.filter((service) => service.healthy).length + '/' + services.length;
  const degraded = status?.status === 'degraded';
  const dark = theme === 'dark';
  return (
    <header className="topbar">
      <div className="wrap top-inner">
        <div className="row brand-group">
          <a className="brand" href="#/overview">
            <img src={helix} width="31" height="31" alt="" />
            EvoHelix
          </a>
          <span className={'pill ' + (offline ? 'fail' : !status ? '' : degraded ? 'warn' : 'pass')}>
            <i className="dot" />
            {offline
              ? t('离线', 'Offline')
              : !status
                ? t('连接中', 'Connecting')
                : (degraded ? t('降级', 'Degraded') : t('在线', 'Live')) + ' · ' + count}
          </span>
          {status?.read_only && (
            <span className="pill warn">
              <LockKeyhole />
              {t('只读', 'Read-only')}
            </span>
          )}
        </div>
        <nav>
          {tabs.map(([key, zh, en, Icon]) => (
            <a key={key} href={'#/' + key} aria-current={current === key ? 'page' : undefined}>
              <Icon />
              {t(zh, en)}
            </a>
          ))}
        </nav>
        <div className="row actions">
          <IconButton icon={KeyRound} label={t('访问令牌', 'Access token')} onClick={openTokenModal} />
          <div className="segments">
            {['zh', 'en'].map((lang) => (
              <button key={lang} aria-pressed={language === lang} onClick={() => setLanguage(lang)}>
                {lang === 'zh' ? '中' : 'EN'}
              </button>
            ))}
          </div>
          <IconButton
            icon={dark ? Sun : Moon}
            label={dark ? t('浅色模式', 'Light mode') : t('深色模式', 'Dark mode')}
            onClick={() => setTheme(dark ? 'light' : 'dark')}
          />
          <GrafanaLink compact />
        </div>
      </div>
    </header>
  );
}

function TokenModal({ save, close }) {
  const { t } = useUI();
  const [value, setValue] = useState(getToken);
  return (
    <Overlay title={t('访问令牌', 'Access token')} close={close}>
      <form
        className="stack"
        onSubmit={(event) => {
          event.preventDefault();
          save(value);
        }}
      >
        <label>
          Bearer token
          <input type="password" value={value} onChange={(e) => setValue(e.target.value)} />
        </label>
        <p>{t('令牌只保存在当前浏览器标签页。', 'Stored in this browser tab for the current session.')}</p>
        <div className="row end">
          <button type="button" onClick={() => save('')}>
            {t('清除', 'Clear')}
          </button>
          <button className="primary">{t('保存', 'Save')}</button>
        </div>
      </form>
    </Overlay>
  );
}

let toastId = 0;
function App() {
  const [route, setRoute] = useState(readHash);
  const [language, setLanguage] = useState(() => localStorage.getItem('evohelix.console.language') || 'zh');
  const [theme, setTheme] = useState(() => localStorage.getItem('evohelix.console.theme') || 'light');
  const [modal, setModal] = useState(false);
  const [toasts, setToasts] = useState([]);
  const { data: status, error } = useQuery({
    queryKey: ['console-status'],
    queryFn: ({ signal }) => apiFetch('/api/console/status', { signal }),
    refetchInterval: 5000,
  });
  const t = (zh, en) => (language === 'zh' ? zh : en);
  const [current, , , , View] = route.tab;
  const needsToken = status?.auth_required && !getToken();
  const connected = Boolean(status && !error && !needsToken);

  useEffect(() => {
    const change = () => setRoute(readHash());
    window.addEventListener('hashchange', change);
    return () => window.removeEventListener('hashchange', change);
  }, []);
  useEffect(() => {
    window.scrollTo(0, 0);
  }, [current]);
  useEffect(() => {
    document.documentElement.dataset.theme = theme;
    document.documentElement.lang = language === 'zh' ? 'zh-CN' : 'en';
    localStorage.setItem('evohelix.console.language', language);
    localStorage.setItem('evohelix.console.theme', theme);
  }, [theme, language]);
  useEffect(() => {
    if (status?.auth_required && !getToken()) setModal(true);
  }, [status?.auth_required]);

  function dismiss(id) {
    setToasts((items) => items.filter((item) => item.id !== id));
  }
  function notify(type, msg) {
    const id = ++toastId;
    setToasts((items) => [...items, { id, type, msg }]);
    setTimeout(() => dismiss(id), 4500);
  }
  function saveToken(token) {
    setToken(token);
    setModal(false);
    client.resetQueries({ predicate: (query) => query.queryKey[0] !== 'console-status' });
  }
  const openTokenModal = () => setModal(true);
  const ui = {
    t,
    language,
    theme,
    status,
    connected,
    readOnly: !!status?.read_only,
    openTokenModal,
    notify,
    navigate: (hash) => {
      location.hash = hash;
    },
  };

  return (
    <UIContext.Provider value={ui}>
      <Topbar current={current} offline={!!error} setLanguage={setLanguage} setTheme={setTheme} />
      <main className="wrap stack">
        <ErrorBanner
          error={error}
          label={t('控制台连接失败 · 每 5 秒重试', 'Console unavailable · retrying every 5s')}
        />
        {needsToken && (
          <button onClick={openTokenModal}>{t('输入令牌以连接服务', 'Enter a token to connect')}</button>
        )}
        <View id={route.id} resource={route.resource} />
      </main>
      {modal && <TokenModal close={() => setModal(false)} save={saveToken} />}
      <div className="toasts" aria-live="polite">
        {toasts.map(({ id, type, msg }) => (
          <div key={id} className={'toast ' + type}>
            {msg}
            <IconButton icon={X} label={t('关闭', 'Close')} onClick={() => dismiss(id)} />
          </div>
        ))}
      </div>
    </UIContext.Provider>
  );
}

createRoot(document.getElementById('root')).render(
  <QueryClientProvider client={client}>
    <App />
  </QueryClientProvider>,
);
