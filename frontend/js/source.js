// Where the data comes from: the running service, the same live without a service, or a recording.
//
// A plain web server (such as the public preview) has these files but no service. It answers 404 on
// /health, and only then the recording is used. A service that is down never turns into a recording.

import { LiveWeather } from './live_weather.js';
import { LiveWikipedia } from './live_wikipedia.js';

export const RECORDINGS = ['weather', 'wikipedia'];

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
  recorded = false;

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

export class RecordedSource {
  recorded = true;
  adminKey = 'not needed';

  constructor(recording) {
    this.frames = recording.frames;
    this.step = recording.seconds_per_frame;
    this.about = recording.about;
    this.described = recording.use_case;
    this.opened = Date.now() / 1000;
  }

  // Starts a little into the recording, so that the charts are not empty, and repeats it.
  #now() {
    const played = Math.floor((Date.now() / 1000 - this.opened) / this.step) + this.#lead();
    return played % this.frames.length;
  }

  #lead() {
    return Math.min(20, this.frames.length - 1);
  }

  useCase = async () => this.described;

  async state() {
    return this.frames[this.#now()].state;
  }

  async history() {
    const last = this.#now();
    const now = Date.now() / 1000;
    return this.frames.slice(0, last + 1).map((f, i) => ({ ...f.state, t: now - (last - i) * this.step }));
  }

  async alerts() {
    const seen = this.frames.slice(0, this.#now() + 1).flatMap((f) => f.new_alerts);
    return seen.reverse().slice(0, 200);
  }

  model = async () => this.frames[this.#now()].model;
  quality = async () => this.frames[this.#now()].quality;
  feedback = async () => ({ status: 'ok' });
}

export async function connect() {
  const health = await fetch('health');
  if (health.status !== 404) return new LiveSource();
  return openRecording(RECORDINGS[0]);
}

export async function openRecording(name) {
  try {
    return await { weather: LiveWeather, wikipedia: LiveWikipedia }[name].open();
  } catch {
    // A source does not answer, or the browser is too old. The recording always works.
  }
  const recording = await fetch(`demo/${name}.json`);
  if (!recording.ok) throw new Error('neither a service nor a recording was found');
  return new RecordedSource(await recording.json());
}
