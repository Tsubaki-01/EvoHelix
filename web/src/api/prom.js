import { ApiError, apiFetch, queryString } from './client';

async function prom(endpoint, params, signal) {
  const path = '/api/prom/api/v1/' + endpoint;
  const res = await apiFetch(path + queryString(params), { signal });
  if (res.status === 'error') throw new ApiError(200, res.error, path);
  return res;
}

export const promQuery = (query, signal) => prom('query', { query }, signal);
export const promRange = (query, start, end, step, signal) =>
  prom('query_range', { query, start, end, step }, signal);
export const promTargets = ({ signal } = {}) => prom('targets', { state: 'active' }, signal);

export function sample(value) {
  return Number.isFinite(Number(value)) ? Number(value) : null;
}

export function scalarValue(res) {
  const data = res?.data;
  return sample(data?.resultType === 'scalar' ? data.result[1] : data?.result?.[0]?.value?.[1]);
}

export function rangeSeries(res) {
  return (res?.data.result ?? []).map(({ metric, values }) => ({
    metric,
    points: values.map(([time, value]) => [time, sample(value)]),
  }));
}
