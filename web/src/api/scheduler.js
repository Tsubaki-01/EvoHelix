import { apiFetch, queryString } from './client';

const base = '/api/scheduler/v2';
const id = encodeURIComponent;
const get = (path, params, signal) => apiFetch(base + path + queryString(params), { signal });
const put = (path, body) => apiFetch(base + path, { method: 'PUT', body });

export const listDatasets = (params, signal) => get('/datasets', params, signal);
export const getDataset = (version, signal) => get('/datasets/' + id(version), {}, signal);
export const getDatasetSummary = (version, signal) =>
  get('/datasets/' + id(version) + '/summary', {}, signal);
export const putDataset = (version, body) => put(version ? '/datasets/' + id(version) : '/datasets', body);
export const listConfigs = (params, signal) => get('/configs', params, signal);
export const getConfig = (version, signal) => get('/configs/' + id(version), {}, signal);
export const putConfig = (version, body) => put(version ? '/configs/' + id(version) : '/configs', body);
export const listJobs = (params, signal) => get('/jobs', params, signal);
export const createJob = (body) => apiFetch(base + '/jobs', { method: 'POST', body });
export const getJob = (jobId, signal) => get('/jobs/' + id(jobId), {}, signal);
export const getJobArtifacts = (jobId, params, signal) =>
  get('/jobs/' + id(jobId) + '/artifacts', params, signal);
export const createABCompare = (body) => apiFetch(base + '/jobs/ab-compare', { method: 'POST', body });
export const compareJobs = (a, b, signal) => get('/jobs/compare', { a, b }, signal);
