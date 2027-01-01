// What all live pages have in common: they load a packed model, go on from there by themselves, and give the
// dashboard the same figures as a service would. docs/demo.md explains how it works.

const PACKED = 'https://raw.githubusercontent.com/PritheevLingeswaran/realtime-ml-drift/';
const FETCH_EVERY_S = 60;
const SPREAD_S = 45; // New events are shown evenly over this time, not all at once.
const RENEW_EVERY_S = 1800;
export const SAMPLE_S = 10;

export async function load(url, seconds = 25) {
  const response = await fetch(url, { signal: AbortSignal.timeout(seconds * 1000) });
  if (!response.ok) throw Object.assign(new Error(`status ${response.status}`), { wait: Number(response.headers.get('retry-after')) || 0, status: response.status });
  return response;
}

// Subclasses have: static file (branch and name), static tooOld and static renewAfter (seconds), engine, about,
// async catchUp(now), async fetch(now) and async confirm(now).
export class LivePage {
  recorded = true; // There is no service behind it: nothing can be saved, trained or switched.
  live = true;
  adminKey = 'not needed';

  constructor(packed) {
    this.packed = packed;
    this.described = packed.use_case;
    this.found = []; // Alerts, oldest first.
    this.samples = [];
    this.waiting = [];
    this.perSecond = 1;
    this.times = [];
    this.fetchedAt = this.renewedAt = 0;
  }

  static async newestModel() {
    return (await load(PACKED + this.file)).json();
  }

  static async prepared(packed) {
    const now = Date.now() / 1000;
    if (now - packed.until > this.tooOld) throw new Error('the model is too old');
    const page = new this(packed, now);
    page.fetchedAt = now;
    await page.catchUp(now);
    return page;
  }

  static async open() {
    const page = await this.prepared(await this.newestModel());
    page.timer = setInterval(() => page.#tick(), 1000);
    return page;
  }

  close() {
    clearInterval(this.timer);
  }

  get madeAt() {
    const made = new Date(this.packed.made_at * 1000);
    const day = Date.now() - made > 12 * 3600 * 1000 ? { day: 'numeric', month: 'long' } : {};
    const text = new Intl.DateTimeFormat('en-GB', { hour: '2-digit', minute: '2-digit', hourCycle: 'h23', ...day }).format(made);
    return `${day.day ? 'on' : 'at'} ${text}`;
  }

  sample(known) {
    const { state } = this.packed;
    return { processing_lag_p95_seconds: null, model_version: state.model_version, model_kind: state.model_kind, drift_active: state.drift_active, drift_score: state.drift_score, ...known };
  }

  sampleNow(t) {
    return this.sample({ t, processed_events_total: this.engine.processed, anomaly_rate: this.engine.rate, threshold: this.engine.threshold, processing_lag_p95_seconds: this.#lag() });
  }

  #lag() {
    const sorted = [...this.times].sort((a, b) => a - b);
    return sorted.length ? sorted[Math.floor(sorted.length * 0.95)] : null;
  }

  // Scores what happened before the page was opened as if it had been open, for the charts.
  replay(events, from, now) {
    let next = 0;
    for (let t = from + SAMPLE_S; t <= now; t += SAMPLE_S) {
      while (next < events.length && events[next].ts <= t) this.take(events[next++], now);
      this.samples.push(this.sampleNow(t));
    }
    while (next < events.length) this.take(events[next++], now);
  }

  take(event, now) {
    const started = performance.now();
    const result = this.engine.score(event, now);
    if (!result) return;
    this.times.push((performance.now() - started) / 1000);
    if (this.times.length > 500) this.times.shift();
    if (result.alert) this.found.push(result.alert);
    if (this.found.length > 300) this.found.shift();
  }

  queue(events) {
    this.waiting = events;
    this.perSecond = Math.max(1, Math.ceil(events.length / SPREAD_S));
  }

  #tick() {
    const now = Date.now() / 1000;
    for (let i = 0; i < this.perSecond && this.waiting.length; i += 1) this.take(this.waiting.shift(), now);
    if (document.hidden || this.busy || now - this.fetchedAt < FETCH_EVERY_S) return;
    this.busy = true;
    const old = now - this.packed.made_at > this.constructor.renewAfter && now - this.renewedAt > RENEW_EVERY_S;
    (old ? this.#renew(now) : this.#next(now)).catch(() => {}).finally(() => { this.busy = false; });
  }

  async #next(now) {
    const away = now - this.fetchedAt;
    this.fetchedAt = now;
    await this.fetch(now, away);
  }

  // A page that stays open looks for a new model from time to time.
  async #renew(now) {
    this.renewedAt = now;
    const packed = await this.constructor.newestModel();
    if (packed.made_at <= this.packed.made_at) return;
    const next = await this.constructor.prepared(packed);
    // The functions of the other object would go on looking at that one, so only its data is taken over.
    for (const [key, value] of Object.entries(next)) {
      if (typeof value !== 'function' && !['timer', 'renewedAt', 'busy'].includes(key)) this[key] = value;
    }
  }

  useCase = async () => this.described;

  async state() {
    const now = Date.now() / 1000;
    if (!this.samples.length || now - this.samples.at(-1).t >= 2) this.samples = [...this.samples.slice(-1499), this.sampleNow(now)];
    return {
      ...this.packed.state, stream_status: 'running', threshold: this.engine.threshold, processed_events_total: this.engine.processed,
      anomaly_rate: this.engine.rate, anomaly_rate_recent: this.engine.rate, processing_lag_p95_seconds: this.#lag() ?? 0,
      queue_depth: this.waiting.length, tracked_entities: this.engine.tracked, last_snapshot_unix: this.packed.made_at,
    };
  }

  // An hour of charts is enough.
  history = async () => this.samples.filter((s) => s.t > Date.now() / 1000 - 3600);

  async alerts() {
    this.confirm?.();
    return [...this.found].reverse().slice(0, 200);
  }

  model = async () => this.packed.report;
  quality = async () => this.packed.quality;
  feedback = async () => ({ status: 'ok' });
}
