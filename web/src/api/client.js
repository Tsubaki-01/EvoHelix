const tokenKey = 'evohelix.console.token';

export const getToken = () => sessionStorage.getItem(tokenKey) || '';
export function setToken(token) {
  if (token.trim()) sessionStorage.setItem(tokenKey, token.trim());
  else sessionStorage.removeItem(tokenKey);
}

export class ApiError extends Error {
  constructor(status, message, path) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.path = path;
  }
}

export function queryString(params = {}) {
  const query = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value != null && value !== '') query.set(key, value);
  }
  return query.size ? '?' + query : '';
}

export function parseText(text) {
  try {
    return JSON.parse(text);
  } catch {
    return text;
  }
}

async function request(path, { method = 'GET', body, headers, signal } = {}) {
  const h = new Headers(headers);
  const token = getToken();
  if (token) h.set('Authorization', 'Bearer ' + token);
  if (body !== undefined) h.set('Content-Type', 'application/json');
  const res = await fetch(path, { method, body: JSON.stringify(body), headers: h, signal });
  if (!res.ok) {
    const raw = await res.text();
    const data = parseText(raw);
    throw new ApiError(
      res.status,
      data?.error?.message || data?.message || data?.error || raw || res.statusText,
      path,
    );
  }
  return res;
}

export async function apiFetch(path, options) {
  const response = await request(path, options);
  if (response.headers.get('content-type')?.includes('application/json')) return response.json();
  return response.text();
}

export async function streamAgent({ body, headers, onChunk, signal }) {
  const path = '/api/gateway/v1/agent';
  const res = await request(path, { method: 'POST', body, headers, signal });
  let text = '',
    raw = '';
  function emit(value, streaming) {
    if (value?.error) throw new ApiError(res.status, value.error.message || value.error, path);
    const choice = value?.choices?.[0];
    const delta =
      choice?.delta?.content ??
      choice?.message?.content ??
      choice?.text ??
      value?.content ??
      value?.output ??
      (typeof value === 'string' ? value : streaming ? '' : raw);
    if (delta) {
      text += delta;
      onChunk(delta);
    }
  }

  if (res.headers.get('content-type')?.includes('text/event-stream')) {
    const reader = res.body.pipeThrough(new TextDecoderStream()).getReader();
    let buffer = '';
    while (true) {
      const { value = '', done } = await reader.read();
      raw += value;
      const lines = (buffer + value).split(/\r?\n/);
      buffer = done ? '' : lines.pop();
      for (const line of lines) {
        if (!line.startsWith('data:')) continue;
        const data = line.slice(5).replace(/^ /, '');
        if (data.trim() === '[DONE]') {
          await reader.cancel();
          return { headers: res.headers, text, raw };
        }
        emit(data.startsWith('{') ? parseText(data) : data, true);
      }
      if (done) break;
    }
  } else {
    raw = await res.text();
    emit(parseText(raw), false);
  }
  return { headers: res.headers, text, raw };
}
