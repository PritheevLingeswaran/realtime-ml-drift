// Where the data comes from: the running service, or the same live without one.
//
// A plain web server (such as the one of the public website) has these files but no service. It answers 404 on
// /health, and only then the browser does the work itself.

import { LiveWeather } from './live_weather.js';
import { LiveWikipedia } from './live_wikipedia.js';

export const PAGES = { weather: LiveWeather, wikipedia: LiveWikipedia };

export class KeyNeeded extends Error {}
export class Refused extends Error {}

async function request(path, { method = 'GET', body, key } = {}) {
  const headers = { 'x-admin-actor': 'dashboard' };
  if (key) headers['x-api-key'] = key;
  if (body) headers['content-type'] = 'application/json';
  const response = await fetch(path, { method, headers, body: body && JSON.stringify(body) });
  if (response.status === 401) throw new KeyNeeded();
  const answer = await response.json().catch(() => ({}));
  if (!response.ok) {
    const detail = typeof answer.detail === 'string' ? answer.detail : `status ${response.status}`;
    throw Object.assign(new Refused(detail), { status: response.status });
  }
  return answer;
}

export class LiveSource {
  alone = false;

  constructor() {
    this.clientKey = sessionStorage.getItem('rtmlApiKey');
    this.adminKey = sessionStorage.getItem('rtmlAdminKey');
  }

  setKey(kind, key) {
    // Kept for this browser tab only.
    if (kind === 'admin') sessionStorage.setItem('rtmlAdminKey', (this.adminKey = key));
    else sessionStorage.setItem('rtmlApiKey', (this.clientKey = key));
  }

  forgetAdminKey() {
    this.adminKey = null;
    sessionStorage.removeItem('rtmlAdminKey');
  }

  useCase = () => request('use_case', { key: this.clientKey });
  state = () => request('state', { key: this.clientKey });
  history = () => request('history', { key: this.clientKey });
  alerts = () => request('alerts?limit=200', { key: this.clientKey });
  score = (event) => request('score', { method: 'POST', body: event, key: this.clientKey });

  model = () => request('admin/model', { key: this.adminKey });
  quality = () => request('feedback/quality?days=3650', { key: this.adminKey });
  admin = (path) => request(`admin/${path}`, { method: 'POST', key: this.adminKey });
  feedback = (eventId, isFraud) =>
    request('feedback', {
      method: 'POST',
      key: this.adminKey,
      body: { labels: [{ event_id: eventId, is_fraud: isFraud }] },
    });
}

export async function connect() {
  const health = await fetch('health', { cache: 'no-store' });
  if (health.status === 404) return PAGES.weather.open();
  // Only the service answers in JSON. An error page of the web server says nothing, so the caller asks again.
  if (!health.headers.get('content-type')?.includes('json')) throw new Error(`status ${health.status}`);
  return new LiveSource();
}
