import { useEffect, useRef, useState } from 'react';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import {
  ArrowUpRight,
  Bot,
  MessageSquareText,
  Play,
  Square,
  Terminal,
  ThumbsDown,
  ThumbsUp,
} from 'lucide-react';
import { pickSession, sessionBucket } from '../api/cohort';
import { postFeedback, streamAgent } from '../api/gateway';
import { ErrorBanner, Fields, PageHead, PanelHead, useActiveRoute, useUI } from '../ui';
import TraceExplorer from '../components/TraceExplorer';

const responseHeaders = [
  'X-Config-Version',
  'X-Cohort',
  'X-Stage',
  'X-Trace-ID',
  'X-Release-ID',
  'X-Route-Revision',
];

function Feedback({ headers, traceId, session }) {
  const { t, notify, readOnly, connected } = useUI();
  const [correction, setCorrection] = useState('');
  const [loop, setLoop] = useState(false);
  const client = useQueryClient();
  const feedback = useMutation({
    mutationFn: postFeedback,
    onSuccess: () => {
      notify('pass', t('已提交反馈', 'Feedback sent'));
      client.invalidateQueries({ queryKey: ['traces'] });
    },
  });
  const disabled = !connected || readOnly || feedback.isPending;
  function send(signal_type, signal_value) {
    feedback.mutate({
      trace_id: traceId,
      session_id: session,
      config_version: headers.get('X-Config-Version'),
      cohort: headers.get('X-Cohort'),
      stage: Number(headers.get('X-Stage')),
      release_id: headers.get('X-Release-ID'),
      signal_type,
      signal_value,
      ...(signal_type === 'user_correction' && { correction_text: correction, loop_detected: loop }),
    });
  }
  return (
    <div className="feedback stack">
      <div className="row">
        <small>{t('反馈', 'Feedback')}</small>
        <button disabled={disabled} onClick={() => send('thumbs_up', 1)}>
          <ThumbsUp /> +1
        </button>
        <button disabled={disabled} onClick={() => send('thumbs_down', -1)}>
          <ThumbsDown /> −1
        </button>
      </div>
      <details>
        <summary>{t('提交纠正', 'Add correction')}</summary>
        <div className="stack">
          <textarea
            aria-label="correction_text"
            rows="3"
            placeholder={t('期望的回答…', 'Expected response…')}
            value={correction}
            onChange={(e) => setCorrection(e.target.value)}
          />
          <div className="between">
            <label className="check">
              <input type="checkbox" checked={loop} onChange={(e) => setLoop(e.target.checked)} />
              {t('检测到循环', 'Loop detected')}
            </label>
            <button disabled={disabled || !correction.trim()} onClick={() => send('user_correction', -1)}>
              {t('提交', 'Submit')}
            </button>
          </div>
        </div>
      </details>
      <ErrorBanner error={feedback.error} label="POST /v1/feedback" />
    </div>
  );
}

function AgentPanel() {
  const { t, readOnly, connected } = useUI();
  const { data: route, error: routeError } = useActiveRoute();
  const [session, setSession] = useState(() => 'console-' + Date.now().toString(36));
  const [input, setInput] = useState('');
  const [stream, setStream] = useState(true);
  const [model, setModel] = useState('');
  const [mode, setMode] = useState('');
  const [recording, setRecording] = useState('');
  const [output, setOutput] = useState('');
  const abort = useRef(null);
  useEffect(() => () => abort.current?.abort(), []);
  const client = useQueryClient();
  const agent = useMutation({
    mutationFn: streamAgent,
    onSuccess: () => client.invalidateQueries({ queryKey: ['traces'] }),
  });
  function submit(e) {
    e.preventDefault();
    setOutput('');
    abort.current = new AbortController();
    const headers = {};
    if (mode) headers['X-Replay-Mode'] = mode;
    if (recording) headers['X-Recording-Set'] = recording;
    agent.mutate({
      body: { input, session_id: session, stream, model: model || undefined },
      headers,
      signal: abort.current.signal,
      onChunk: (chunk) => setOutput((text) => text + chunk),
    });
  }

  const ratio = route?.candidate_version ? route.canary_ratio : 0;
  const bucket = sessionBucket(session);
  const headers = agent.data?.headers;
  // The Go proxy appends the gateway trace ID after its own response header.
  const traceId = headers?.get('X-Trace-ID')?.split(',').at(-1).trim();
  const busy = agent.isPending;
  return (
    <section className="panel split">
      <form onSubmit={submit}>
        <PanelHead icon={Terminal} title={t('在线请求', 'Agent request')}>
          <label className="check">
            <input type="checkbox" checked={stream} onChange={(e) => setStream(e.target.checked)} />
            {t('流式输出', 'Stream')} · SSE
          </label>
        </PanelHead>
        <div className="pad stack">
          <label>
            {t('提示词', 'Prompt')}
            <textarea
              rows="4"
              value={input}
              placeholder={t('输入发送给在线 Agent 的消息…', 'Send a message to the live agent…')}
              onChange={(e) => setInput(e.target.value)}
            />
          </label>
          <div>
            <div className="between">
              <label htmlFor="session">session_id</label>
              {route && session && (
                <small>
                  CRC32 · {bucket} → {bucket < ratio ? 'candidate' : 'control'} ({ratio}%)
                </small>
              )}
            </div>
            <div className="row session">
              <input id="session" value={session} onChange={(e) => setSession(e.target.value)} />
              {['control', 'candidate'].map((group) => (
                <button
                  type="button"
                  key={group}
                  disabled={!route || (group === 'candidate' ? ratio === 0 : ratio === 100)}
                  onClick={() => setSession(pickSession(group, ratio))}
                >
                  {group}
                </button>
              ))}
            </div>
          </div>
          <ErrorBanner error={routeError} label="GET /route" />
          <div className="form-grid">
            <label>
              model
              <input
                value={model}
                placeholder={t('默认模型', 'Default')}
                onChange={(e) => setModel(e.target.value)}
              />
            </label>
            <label>
              X-Replay-Mode
              <select value={mode} onChange={(e) => setMode(e.target.value)}>
                <option value="">{t('关闭', 'Off')}</option>
                <option>record</option>
                <option>replay</option>
              </select>
            </label>
            <label>
              X-Recording-Set
              <input
                value={recording}
                placeholder={t('可选', 'Optional')}
                onChange={(e) => setRecording(e.target.value)}
              />
            </label>
          </div>
          <div className="between">
            <small>
              {readOnly ? (
                t('只读模式，已禁用请求与反馈', 'Read-only · requests and feedback disabled')
              ) : (
                <code>POST /v1/agent</code>
              )}
            </small>
            {busy ? (
              <button type="button" onClick={() => abort.current.abort()}>
                <Square />
                {t('停止', 'Stop')}
              </button>
            ) : (
              <button
                className="primary"
                disabled={readOnly || !connected || !input.trim() || !session.trim()}
              >
                <Play />
                {t('发送请求', 'Run agent')}
              </button>
            )}
          </div>
        </div>
      </form>
      <div>
        <PanelHead icon={Bot} title={t('在线响应', 'Agent response')}>
          {busy && (
            <span className="pill">
              <i className="dot" />
              {t('接收中', 'Receiving')}
            </span>
          )}
          {traceId && (
            <a href={'#/traces/' + encodeURIComponent(traceId)}>
              {t('查看追踪', 'View trace')}
              <ArrowUpRight />
            </a>
          )}
        </PanelHead>
        <div className="pad stack">
          {!agent.isIdle ? (
            <>
              <div className="bubble request">{agent.variables.body.input}</div>
              {output && <div className={'bubble reply' + (busy ? ' streaming' : '')}>{output}</div>}
              {agent.error?.name === 'AbortError' ? (
                <small>{t('请求已停止', 'Stopped')}</small>
              ) : (
                <ErrorBanner error={agent.error} label="POST /v1/agent" />
              )}
              {headers && <Fields items={responseHeaders.map((name) => [name, headers.get(name)])} />}
              {traceId && (
                <Feedback headers={headers} traceId={traceId} session={agent.variables.body.session_id} />
              )}
            </>
          ) : (
            <div className="empty chat-empty">
              <MessageSquareText />
              {t('发送请求后在这里查看回答和路由头。', 'Run the agent to see its reply and routing headers.')}
            </div>
          )}
        </div>
      </div>
    </section>
  );
}

export default function Playground({ id }) {
  const { t } = useUI();
  return (
    <>
      <PageHead
        title={t('调试与追踪', 'Playground & Traces')}
        description={t(
          '向在线网关发送请求，检查分流结果并追踪执行记录。',
          'Send a live request, inspect routing and explore captured traces.',
        )}
      />
      <AgentPanel />
      <TraceExplorer traceId={id} />
    </>
  );
}
