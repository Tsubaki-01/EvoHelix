import { StrictMode, useEffect, useState } from 'react';
import { createRoot } from 'react-dom/client';
import {
  ChartNoAxesColumnIncreasing,
  FileText,
  GitFork,
  Github,
  Moon,
  Network,
  ScanLine,
  Sun,
  Waypoints,
} from 'lucide-react';
import { repository, suiteNames } from './data/measurements';
import { ArtifactDialog, UI, useUI } from './ui';
import Architecture from './views/Architecture';
import Benchmarks from './views/Benchmarks';
import Bottlenecks from './views/Bottlenecks';
import Lineage from './views/Lineage';
import helix from './assets/helix.svg';
import './styles.css';

const tabs = [
  ['architecture', ['架构推演', 'Architecture'], Network],
  ['benchmarks', ['压测审计', 'Benchmarks'], ChartNoAxesColumnIncreasing],
  ['bottlenecks', ['排障复盘', 'Bottlenecks'], ScanLine],
  ['lineage', ['链路闭环', 'Trace Lineage'], Waypoints],
];
function readRoute() {
  const [name, suite] = location.hash.slice(1).split('/');
  return {
    view: tabs.some(([key]) => key === name) ? name : 'architecture',
    suite: Object.hasOwn(suiteNames, suite) ? suite : 'all',
  };
}
function preference(key, choices) {
  try {
    const saved = localStorage.getItem('evohelix.' + key);
    return choices.includes(saved) ? saved : choices[0];
  } catch {
    return choices[0];
  }
}
function Bar({ view, language, setLanguage, theme, setTheme }) {
  const { t } = useUI();
  return (
    <header className="topbar">
      <div className="top-inner">
        <div className="brand-group">
          <a className="brand" href="#architecture">
            <img src={helix} width="31" height="31" alt="" />
            EvoHelix
          </a>
          <a className="audit-badge" href="#benchmarks">
            <i className="dot" />
            <span>M0–M8</span> {t('已审计', 'Audited')}
          </a>
        </div>
        <nav aria-label={t('主导航', 'Main navigation')}>
          {tabs.map(([key, title, Icon]) => (
            <a key={key} href={'#' + key} aria-current={view === key ? 'page' : undefined}>
              <Icon />
              {t(...title)}
            </a>
          ))}
        </nav>
        <div className="app-actions">
          <div className="language" role="group" aria-label={t('语言', 'Language')}>
            {[
              ['zh', '中', '简体中文'],
              ['en', 'EN', 'English'],
            ].map(([id, label, name]) => (
              <button
                lang={id}
                aria-label={name}
                aria-pressed={language === id}
                key={id}
                onClick={() => setLanguage(id)}
              >
                {label}
              </button>
            ))}
          </div>
          <button
            className="icon-btn"
            aria-label={theme === 'dark' ? t('切换浅色', 'Light mode') : t('切换深色', 'Dark mode')}
            title={theme === 'dark' ? t('浅色模式', 'Light mode') : t('深色模式', 'Dark mode')}
            onClick={() => setTheme(theme === 'dark' ? 'light' : 'dark')}
          >
            {theme === 'dark' ? <Sun /> : <Moon />}
          </button>
          <a
            className="icon-btn github"
            href={repository}
            target="_blank"
            rel="noreferrer"
            aria-label={t('GitHub 仓库', 'GitHub repository')}
            title="GitHub"
          >
            <Github />
          </a>
        </div>
      </div>
    </header>
  );
}
function App() {
  const [language, setLanguage] = useState(() => preference('language', ['zh', 'en']));
  const [theme, setTheme] = useState(() => preference('theme', ['light', 'dark']));
  const [route, setRoute] = useState(readRoute);
  const [artifact, openArtifact] = useState(null);
  const t = (zh, en) => (language === 'zh' ? zh : en);
  useEffect(() => {
    const update = () => {
      setRoute(readRoute());
      window.scrollTo(0, 0);
    };
    window.addEventListener('hashchange', update);
    return () => window.removeEventListener('hashchange', update);
  }, []);
  useEffect(() => {
    document.documentElement.dataset.theme = theme;
    document.documentElement.lang = language === 'zh' ? 'zh-CN' : 'en';
    document.title = 'EvoHelix · ' + t(...tabs.find(([key]) => key === route.view)[1]);
    try {
      localStorage.setItem('evohelix.language', language);
      localStorage.setItem('evohelix.theme', theme);
    } catch {}
  }, [language, theme, route.view]);
  return (
    <UI.Provider value={{ t, language, openArtifact }}>
      <a
        className="skip-link"
        href="#workspace"
        onClick={(e) => {
          e.preventDefault();
          document.getElementById('workspace').focus();
        }}
      >
        {t('跳至工作区', 'Skip to workspace')}
      </a>
      <Bar
        view={route.view}
        language={language}
        setLanguage={setLanguage}
        theme={theme}
        setTheme={setTheme}
      />
      <main id="workspace" tabIndex="-1" className="container">
        {route.view === 'architecture' ? (
          <Architecture />
        ) : route.view === 'benchmarks' ? (
          <Benchmarks suite={route.suite} />
        ) : route.view === 'bottlenecks' ? (
          <Bottlenecks />
        ) : (
          <Lineage />
        )}
      </main>
      <footer className="app-foot container">
        <span>
          <GitFork />
          EvoHelix <i /> {t('AgentOps 控制平面', 'AgentOps control plane')}
        </span>
        <a href="#benchmarks">
          <FileText />
          {t('基准审计记录', 'Benchmark audit records')}
        </a>
      </footer>
      {artifact && <ArtifactDialog item={artifact} onClose={() => openArtifact(null)} />}
    </UI.Provider>
  );
}
createRoot(document.getElementById('root')).render(
  <StrictMode>
    <App />
  </StrictMode>
);
