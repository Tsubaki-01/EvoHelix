import { useQuery, useMutation } from '@tanstack/react-query';
import { ErrorBanner, Overlay, useUI } from '../ui';
import { listConfigs, listDatasets } from '../api/scheduler';
import { number } from './Charts';
import { formValues } from './form';

export const pct = (n) => (n == null ? '—' : number(n * 100) + '%');
export const pretty = (data) => JSON.stringify(data, null, 2);
export const stamp = (date) => (date ? new Date(date).toLocaleString() : '—');
export const linkTo = (resource, id) => '#/' + resource + '/' + encodeURIComponent(id);

export function useLive(key, read, options) {
  const { connected } = useUI();
  return useQuery({
    queryKey: key,
    queryFn: ({ signal }) => read(signal),
    ...options,
    enabled: connected && (options?.enabled ?? true),
  });
}

export function useCatalog(type) {
  const load = type === 'configs' ? listConfigs : listDatasets;
  return useLive([type], (signal) => load({}, signal));
}

export function ObjectLink({ resource, id }) {
  return id ? (
    <a className="object-link" title={id} href={linkTo(resource, id)}>
      {id}
    </a>
  ) : (
    '—'
  );
}

export function Status({ value }) {
  const tone = /reject|fail|abort|rolled_back|superseded/i.test(value)
    ? 'fail'
    : /^(active|completed|pass|approved|promoted|accepted|ready_for_canary)$/i.test(value)
      ? 'pass'
      : 'warn';
  return (
    <span className={'pill ' + tone}>
      <i className="dot" />
      {value}
    </span>
  );
}

export function Tabs({ items, value, change }) {
  return (
    <div className="segments workspace-tabs">
      {items.map(([key, title]) => (
        <button type="button" key={key} aria-pressed={key === value} onClick={() => change(key)}>
          {title}
        </button>
      ))}
    </div>
  );
}

export function Table({ heads, children }) {
  return (
    <div className="table-wrap">
      <table>
        <thead>
          <tr>
            {heads.map((head) => (
              <th key={head}>{head}</th>
            ))}
          </tr>
        </thead>
        <tbody>{children}</tbody>
      </table>
    </div>
  );
}

export function ResultState({ query, empty = false, label }) {
  const { t } = useUI();
  if (query.error) return <ErrorBanner error={query.error} label={label} />;
  if (query.isPending || empty)
    return (
      <div className="empty">
        {query.isPending ? t('等待数据…', 'Waiting for data…') : t('没有匹配的记录', 'No matching records')}
      </div>
    );
}

export function Select({ label, options, blank, ...props }) {
  return (
    <label>
      {label}
      <select {...props}>
        {blank && <option value="">{blank}</option>}
        {options.map((item) => {
          const [key, text] = Array.isArray(item) ? item : [item, item];
          return (
            <option value={key} key={key}>
              {text}
            </option>
          );
        })}
      </select>
    </label>
  );
}

export function CatalogFields({ paired = false, release = false }) {
  const { t } = useUI();
  const datasets = useCatalog('datasets'),
    configs = useCatalog('configs');
  const choice = { required: true, blank: t('选择版本', 'Select version') };
  const versions = (configs.data || []).map((c) => c.version);
  return (
    <>
      <ErrorBanner error={datasets.error} label="datasets" />
      <ErrorBanner error={configs.error} label="configs" />
      <Select
        {...choice}
        label={t('可见数据集', 'Visible dataset')}
        name="dataset_version"
        options={(datasets.data || []).map((d) => d.version)}
      />
      {release && (
        <label>
          {t('L3 密封数据集版本（可选）', 'L3 sealed dataset version (optional)')}
          <input name="sealed_dataset_version" />
        </label>
      )}
      {paired && (
        <Select
          {...choice}
          label={t('基线配置', 'Baseline config')}
          name={release ? 'parent_version' : 'baseline_config'}
          options={versions}
        />
      )}
      <Select
        {...choice}
        label={paired ? t('候选配置', 'Candidate config') : t('配置版本', 'Config version')}
        name={paired && !release ? 'candidate_config' : 'config_version'}
        options={versions}
      />
    </>
  );
}

export function WriteButton({ disabled, ...props }) {
  const { readOnly, connected, t } = useUI();
  return (
    <button
      className="primary"
      type="button"
      disabled={disabled || readOnly || !connected}
      title={readOnly ? t('只读模式', 'Read-only') : undefined}
      {...props}
    />
  );
}

export function SubmitModal({ title, close, submit, success, action, danger, children }) {
  const { t } = useUI();
  const mutation = useMutation({
    mutationFn: submit,
    onSuccess: (data, values) => {
      success(data, values);
      close();
    },
  });
  return (
    <Overlay title={title} close={close}>
      <form
        className="stack workspace-form"
        onSubmit={(e) => {
          e.preventDefault();
          mutation.mutate(formValues(e.currentTarget));
        }}
      >
        {children}
        <ErrorBanner error={mutation.error} />
        <div className="row end">
          <button type="button" onClick={close}>
            {t('取消', 'Cancel')}
          </button>
          <WriteButton type="submit" className={danger ? 'danger' : 'primary'} disabled={mutation.isPending}>
            {mutation.isPending ? t('提交中…', 'Submitting…') : action || title}
          </WriteButton>
        </div>
      </form>
    </Overlay>
  );
}
