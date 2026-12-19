import { apiFetch } from './client';
export { streamAgent } from './client';

export const postFeedback = (body) => apiFetch('/api/gateway/v1/feedback', { method: 'POST', body });
export const getWrites = (id, signal) =>
  apiFetch('/api/replay/v2/executions/' + encodeURIComponent(id) + '/writes', { signal });
export const sealRecording = (set) =>
  apiFetch('/api/replay/recordings/' + encodeURIComponent(set) + '/seal', { method: 'POST' });
export const getUsage = (id, signal) =>
  apiFetch('/api/inference/internal/executions/' + encodeURIComponent(id) + '/usage', { signal });
