import { apiFetch } from './client';

export const getStatus = ({ signal } = {}) => apiFetch('/api/console/status', { signal });
