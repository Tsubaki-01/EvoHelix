import { diffLines } from 'diff';
import { useUI } from '../ui';
import { pretty } from './Workspace';

function Lines({ before, after }) {
  const changes = diffLines(before, after);
  let left = 0,
    right = 0;
  return (
    <div className="line-diff">
      {changes.map(({ value, added, removed }, i) =>
        value
          .replace(/\n$/, '')
          .split('\n')
          .map((line, j) => (
            <div key={i + '-' + j} className={added ? 'diff-add' : removed ? 'diff-remove' : ''}>
              <span>{!added && ++left}</span>
              <span>{!removed && ++right}</span>
              <b>{added ? '+' : removed ? '−' : ' '}</b>
              <code>{line}</code>
            </div>
          )),
      )}
    </div>
  );
}

export default function ConfigDiff({ left, right }) {
  const { t } = useUI();
  const before = left.payload?.system || '',
    after = right.payload?.system || '';
  return (
    <div className="stack">
      {before !== after && (
        <div>
          <h3>{t('系统提示词', 'System prompt')} · payload.system</h3>
          <Lines before={before} after={after} />
        </div>
      )}
      <div>
        <h3>{t('完整配置差异', 'Full config diff')}</h3>
        <Lines before={pretty(left)} after={pretty(right)} />
      </div>
    </div>
  );
}
