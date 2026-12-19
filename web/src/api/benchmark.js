import { apiFetch, queryString } from './client';

const base = '/api/benchmark/v2';
const get = (path, params, signal) => apiFetch(base + path + queryString(params), { signal });
const post = (path, body) => apiFetch(base + path, { method: 'POST', body });
const id = encodeURIComponent;

export const listTraces = (params, signal) => get('/traces', params, signal);
export const listTriage = (params, signal) => get('/triage', params, signal);
export const createTriage = (body) => post('/triage', body);
export const decideTriage = (item, body) => post('/triage/' + id(item) + '/decision', body);
export const draftRubrics = (body) => post('/datasets/draft-rubrics', body);
export const mineBenchmark = (body) => post('/benchmark/mine', body);
export const getJobDiagnostics = (job, signal) => get('/jobs/' + id(job) + '/diagnostics', {}, signal);
export const listExperiments = (params, signal) => get('/experiments', params, signal);
export const getExperiment = (exp, signal) => get('/experiments/' + id(exp), {}, signal);
export const createExperiment = (body) => post('/experiments', body);
export const updateExperiment = (exp, body) =>
  apiFetch(base + '/experiments/' + id(exp), { method: 'PATCH', body });
export const getPareto = (params, signal) => get('/experiments/pareto', params, signal);
export const listCalibrations = (params, signal) => get('/judge/calibrations', params, signal);
export const calibrateJudge = (body) => post('/judge/calibrate', body);
