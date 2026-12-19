import { apiFetch, queryString } from './client';

const releases = '/api/release/releases';
const release = (id) => releases + '/' + encodeURIComponent(id);

export const getRoute = ({ signal } = {}) => apiFetch('/api/release/route', { signal });
export const listReleases = (params, signal) => apiFetch(releases + queryString(params), { signal });
export const createRelease = (body) => apiFetch(releases, { method: 'POST', body });
export const getRelease = (id, signal) => apiFetch(release(id), { signal });
export const promoteRelease = (id, body) => apiFetch(release(id) + '/promote', { method: 'POST', body });
export const rollbackRelease = (id, body) => apiFetch(release(id) + '/rollback', { method: 'POST', body });
