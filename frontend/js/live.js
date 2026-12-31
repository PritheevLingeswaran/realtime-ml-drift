// Live weather without a server: the page itself fetches new readings and scores them.
//
// scripts/publish_live.py trains the model every hour and packs it, together with the averages of each
// station, into one file. Everything after that happens here, and has to give the same results as the Python
// code it follows (weather_source.py, window_store.py, fraud_model.py, explain.py). tests/test_live_page.py
// compares the two.

const PACKED = 'https://raw.githubusercontent.com/PritheevLingeswaran/realtime-ml-drift/live-data/weather.json';
// The official file has the newest reading of every station. Browsers may not read it from another website, so
// the host of this page passes it on (vercel.json).
const NEWEST = 'live/readings';
// An archive of Iowa State University. A few minutes behind, but it also has the readings since the model was made.
const ARCHIVE = 'https://mesonet.agron.iastate.edu/cgi-bin/request/asos.py';
const WARNINGS = 'https://api.weather.gov/alerts/active?status=actual&message_type=alert,update&event=';

const TOO_OLD_S = 12 * 3600;
// A new model is made every hour. A page that stays open looks for it.
const RENEW_AFTER_S = 4500;
const RENEW_EVERY_S = 600;
const FETCH_EVERY_S = 60;
const ARCHIVE_EVERY_S = 600;
const WARNINGS_EVERY_S = 300;
const SPREAD_S = 45; // New readings are shown evenly over this time, not all at once.
const SAMPLE_S = 10;
const MAX_AHEAD_S = 300;
const MAX_REASONS = 3;

/* ---------- Numbers as Python writes them ---------- */

// Python rounds exact halves to the even digit, JavaScript up.
export function rounded(value, digits) {
  const size = Math.abs(value);
  const [whole, rest] = size.toFixed(digits + 30).split('.');
  const kept = rest.slice(0, digits);
  let text = size.toFixed(digits);
  if (/^50*$/.test(rest.slice(digits)) && Number((kept || whole).at(-1)) % 2 === 0) text = digits ? `${whole}.${kept}` : whole;
  return value < 0 && Number(text) !== 0 ? `-${text}` : text;
}

const near = (value, digits) => Number(rounded(value, digits));

function numberText(number, value, average = false) {
  const [whole, rest] = rounded(value, average ? Math.max(1, number.decimals) : number.decimals).split('.');
  const grouped = whole.replace(/\B(?=(\d{3})+$)/g, ',') + (rest ? `.${rest}` : '');
  return number.unit ? `${grouped} ${number.unit}` : grouped;
}

/* ---------- Readings ---------- */

function rows(text, startsWith) {
  const lines = text.split(/\r?\n/);
  const first = lines.findIndex((l) => l.startsWith(startsWith));
  if (first < 0) throw new Error('this is not a file with weather readings');
  const names = lines[first].split(',');
  return lines.slice(first + 1).filter(Boolean).map((line) => {
    // Only the raw text of a report can be in quotes.
    const cells = line.startsWith('"') ? [line.slice(1, line.indexOf('",')), ...line.slice(line.indexOf('",') + 2).split(',')] : line.split(',');
    return Object.fromEntries(names.map((n, i) => [n, cells[i] ?? '']));
  });
}

// NaN for everything that is missing, which toFields refuses where it matters.
const number = (text) => (text === '' || text === undefined ? NaN : Number(text));
const miles = (text) => (text ? number(text.replace(/\+$/, '')) : null);
const usable = (r) => [r.ts, r.temperature, r.dewPoint, r.wind, r.pressure, r.gust ?? 0, r.visibility ?? 0].every(Number.isFinite);

export function readingsNow(text) {
  return rows(text, 'raw_text,').map((r) => ({
    station: r.station_id, ts: Date.parse(r.observation_time) / 1000, temperature: number(r.temp_c), dewPoint: number(r.dewpoint_c),
    wind: number(r.wind_speed_kt), gust: r.wind_gust_kt ? number(r.wind_gust_kt) : null, visibility: miles(r.visibility_statute_mi),
    pressure: number(r.altim_in_hg), weather: r.wx_string ?? '',
  })).filter(usable);
}

export function readingsBefore(text, stations) {
  return rows(text, 'station,').map((r) => ({
    station: r.station in stations ? r.station : `K${r.station}`,
    ts: Date.parse(`${r.valid.replace(' ', 'T')}:00Z`) / 1000,
    temperature: (number(r.tmpf) - 32) / 1.8, dewPoint: (number(r.dwpf) - 32) / 1.8, wind: number(r.sknt),
    gust: r.gust ? number(r.gust) : null, visibility: miles(r.vsby), pressure: number(r.alti), weather: r.wxcodes ?? '',
  })).filter(usable);
}

const KINDS = [
  ['thunderstorm', ['TS', 'FC', 'SQ']], ['freezing rain', ['FZRA', 'FZDZ', 'PL']], ['snow', ['SN', 'SG', 'GS', 'GR', 'IC']],
  ['rain', ['RA', 'DZ', 'UP']], ['dust or smoke', ['DU', 'SA', 'DS', 'SS', 'FU', 'VA']], ['fog', ['FG', 'BR', 'HZ']],
];

export function kindOfWeather(codes) {
  const here = codes.split(/\s+/).filter((part) => part && !part.replace(/^[+-]+/, '').startsWith('VC'));
  return KINDS.find(([, signs]) => here.some((part) => signs.some((sign) => part.includes(sign))))?.[0] ?? 'nothing special';
}

export function toFields(r) {
  const possible = [r.temperature, r.dewPoint].every((t) => t >= -100 && t <= 60);
  if (!(possible && r.wind >= 0 && r.wind <= 200 && r.pressure >= 25 && r.pressure <= 33)) return null;
  const steam = [r.dewPoint, r.temperature].map((t) => Math.exp((17.625 * t) / (243.04 + t)));
  const gust = Math.max(r.wind, r.gust ?? 0);
  const clear = r.visibility === null || r.visibility >= 6;
  return {
    temperature: near(r.temperature, 1),
    humidity: near(Math.min(100, (100 * steam[0]) / steam[1]), 1),
    wind: near(r.wind * 1.852, 1),
    gusts: near(Math.min(200, gust) * 1.852, 1),
    visibility: near(clear ? 10 : Math.max(0, r.visibility * 1.609344), 2),
    pressure: near(r.pressure * 33.8639, 1),
    weather: kindOfWeather(r.weather),
  };
}

/* ---------- The learned model ---------- */

export class Model {
  constructor(packed) {
    Object.assign(this, packed);
    this.columns = new Map(Object.entries(packed.categories).flatMap(([f, values]) => values.map((v) => `${f}|${v}`)).map((key, i) => [key, packed.numeric.length + i]));
    this.fields = Object.keys(packed.categories);
  }

  score(row) {
    const x = new Float64Array(this.numeric.length + this.columns.size);
    this.numeric.forEach((name, i) => { x[i] = row[name]; });
    for (const f of this.fields) {
      const column = this.columns.get(`${f}|${row[f]}`);
      if (column !== undefined) x[column] = 1;
    }
    const { roots, levels, feature, threshold, children, value } = this.trees;
    let raw = this.baseline;
    for (let node of roots) {
      for (let i = 0; i < levels; i += 1) node = children[2 * node + (x[feature[node]] <= threshold[node] ? 1 : 0)];
      raw += value[node];
    }
    return { raw, score: 1 / (1 + Math.exp(-(raw - this.normalizer_mean) / (this.normalizer_std + 1e-9))) };
  }
}

/* ---------- Reasons ---------- */

function describe(name, row, typical, useCase) {
  const [value, usual] = [row[name], typical[name]];
  const { numbers, categories, words } = useCase;
  if (categories[name]) return `${categories[name].label} is ${value}`;
  if (numbers[name]) return `${numbers[name].label} ${numberText(numbers[name], value)}, usually about ${numberText(numbers[name], usual)}`;
  const [, field, part] = name.match(/^(.*)_(mean|std|change)$/);
  const n = numbers[field];
  if (part === 'change') return `${n.label} is ${numberText(n, Math.abs(value), true)} ${value > 0 ? 'above' : 'below'} this ${words.entity}'s average`;
  const start = part === 'mean' ? `average ${n.label} ${numberText(n, value, true)}` : `${n.plural} vary by ${numberText(n, value, true)}`;
  return `${start} in the last day, usually ${numberText(n, usual, true)}`;
}

function valueText(name, value, useCase) {
  if (typeof value === 'string') return value;
  if (useCase.numbers[name]) return numberText(useCase.numbers[name], value);
  return numberText(useCase.numbers[name.replace(/_(mean|std|change)$/, '')], value, true);
}

export function explain(model, row, threshold, useCase) {
  const { typical } = model;
  const compare = (a, b) => a.raw - b.raw || a.score - b.score || (a.name < b.name ? -1 : 1);
  const withoutEach = (current) => Object.keys(typical).filter((n) => current[n] !== typical[n])
    .map((name) => ({ name, ...model.score({ ...current, [name]: typical[name] }) })).sort(compare);
  let options = withoutEach(row);
  let chosen = options.filter((o) => o.score < threshold).slice(0, MAX_REASONS);
  if (!chosen.length) {
    const current = { ...row };
    let { raw } = model.score(row);
    while (options.length && options[0].raw < raw && chosen.length < MAX_REASONS) {
      const best = options[0];
      raw = best.raw;
      chosen = [...chosen, best];
      if (best.score < threshold) break;
      current[best.name] = typical[best.name];
      options = withoutEach(current);
    }
  }
  return chosen.map(({ name, score }) => ({
    feature: name, value: row[name], typical: typical[name],
    value_text: valueText(name, row[name], useCase), typical_text: valueText(name, typical[name], useCase),
    score_without: score, text: describe(name, row, typical, useCase),
  }));
}

const severity = (score, threshold) => (score >= Math.min(0.99, threshold + 0.1) ? 'high' : score >= Math.min(0.95, threshold + 0.05) ? 'medium' : 'low');

/* ---------- Scoring one reading after another ---------- */

export class Engine {
  constructor(packed) {
    this.useCase = packed.use_case;
    this.numbers = packed.numbers;
    this.model = new Model(packed.model);
    this.threshold = packed.state.threshold;
    this.scores = [...packed.recent_scores];
    this.keep = Math.max(1, this.scores.length);
    this.processed = packed.state.processed_events_total;
    this.stations = Object.fromEntries(Object.entries(packed.stations).map(([code, [name, zones, last, n, mean, spread]]) => [code, { name, zones, last, n, mean: [...mean], spread: [...spread] }]));
  }

  // The features come from the readings before this one, and only then it is added to the averages. The readings
  // that are older than a day are not taken out: the page starts from an hour ago at most, most of the time.
  score(reading, now) {
    const station = this.stations[reading.station];
    if (!station || !(station.last < reading.ts && reading.ts <= now + MAX_AHEAD_S)) return null;
    const fields = toFields(reading);
    if (!fields) return null;
    const row = { ...fields };
    this.numbers.forEach((name, i) => {
      row[`${name}_mean`] = station.mean[i];
      row[`${name}_std`] = Math.sqrt(Math.max(0, station.spread[i]) / station.n);
      row[`${name}_change`] = fields[name] - station.mean[i];
    });
    station.n += 1;
    station.last = reading.ts;
    this.numbers.forEach((name, i) => {
      const away = fields[name] - station.mean[i];
      station.mean[i] += away / station.n;
      station.spread[i] += away * (fields[name] - station.mean[i]);
    });
    const { score } = this.model.score(row);
    this.processed += 1;
    this.scores.push(score);
    if (this.scores.length > this.keep) this.scores.shift();
    const result = { event_id: `${reading.station}-${Math.trunc(reading.ts)}`, ts: reading.ts, score, row, alert: null };
    if (score < this.threshold) return result;
    const reasons = explain(this.model, row, this.threshold, this.useCase);
    result.alert = {
      event_id: result.event_id, ts: reading.ts, entity_id: `${station.name} (${reading.station})`, score, threshold: this.threshold,
      severity: severity(score, this.threshold), reason: reasons.map((r) => r.text).join('; ') || 'unusual combination of values', reasons,
      metadata: { weather: fields.weather }, learn: station.zones.length > 0, confirmed: null, zones: station.zones,
    };
    return result;
  }

  get rate() {
    return this.scores.length ? this.scores.filter((s) => s >= this.threshold).length / this.scores.length : 0;
  }
}

/* ---------- Where the dashboard gets its figures ---------- */

async function load(url, seconds = 25) {
  const response = await fetch(url, { signal: AbortSignal.timeout(seconds * 1000) });
  if (!response.ok) throw new Error(`status ${response.status}`);
  return response;
}

async function newest() {
  const response = await load(NEWEST);
  return readingsNow(await new Response(response.body.pipeThrough(new DecompressionStream('gzip'))).text());
}

async function archived(since, stations) {
  const moment = (t) => `${new Date(t * 1000).toISOString().slice(0, 16)}Z`;
  const fields = ['tmpf', 'dwpf', 'sknt', 'gust', 'vsby', 'alti', 'wxcodes'].map((f) => `data=${f}`).join('&');
  const how = 'tz=Etc/UTC&format=onlycomma&latlon=no&missing=empty&trace=empty&report_type=3&report_type=4';
  const span = `sts=${moment(since)}&ets=${moment(Date.now() / 1000 + 120)}`;
  return readingsBefore(await (await load(`${ARCHIVE}?${fields}&${how}&${span}`)).text(), stations);
}

export class LiveWeather {
  recorded = true; // There is no service behind it: nothing can be saved, trained or switched.
  live = true;
  adminKey = 'not needed';

  constructor(packed) {
    this.packed = packed;
    this.described = packed.use_case;
    this.engine = new Engine(packed);
    this.found = [...packed.alerts].reverse(); // Oldest first.
    this.samples = packed.samples.map((s) => this.#sample(s));
    this.waiting = [];
    this.perSecond = 1;
    this.warned = [];
    this.times = [];
    this.fetchedAt = this.archivedAt = this.warningsAt = this.renewedAt = 0;
    const made = new Intl.DateTimeFormat(undefined, { hour: '2-digit', minute: '2-digit', hourCycle: 'h23' }).format(new Date(packed.made_at * 1000));
    this.about = `This is live. Your browser fetches new readings from weather stations all over the world about once a minute and scores them itself. The model learned at ${made} from official warnings in the USA. For your safety, follow official warnings and not this page.`;
  }

  static async #prepared() {
    const packed = await (await load(PACKED)).json();
    const now = Date.now() / 1000;
    if (now - packed.until > TOO_OLD_S) throw new Error('the model is too old');
    const source = new LiveWeather(packed);
    await source.#catchUp(now);
    return source;
  }

  static async open() {
    const source = await LiveWeather.#prepared();
    source.timer = setInterval(() => source.#tick(), 1000);
    return source;
  }

  close() {
    clearInterval(this.timer);
  }

  #sample(known) {
    const { state } = this.packed;
    return { processing_lag_p95_seconds: null, model_version: state.model_version, model_kind: state.model_kind, drift_active: state.drift_active, drift_score: state.drift_score, ...known };
  }

  #now(t) {
    return this.#sample({ t, processed_events_total: this.engine.processed, anomaly_rate: this.engine.rate, threshold: this.engine.threshold, processing_lag_p95_seconds: this.#lag() });
  }

  #lag() {
    const sorted = [...this.times].sort((a, b) => a - b);
    return sorted.length ? sorted[Math.floor(sorted.length * 0.95)] : null;
  }

  // Everything between the making of the model and now, as if the page had been open.
  async #catchUp(now) {
    const readings = await archived(this.packed.until - 1800, this.engine.stations);
    this.archivedAt = this.fetchedAt = now;
    await Promise.allSettled([newest().then((more) => readings.push(...more)), this.#readWarnings(now)]);
    readings.sort((a, b) => a.ts - b.ts);
    let next = 0;
    for (let t = this.packed.until + SAMPLE_S; t <= now; t += SAMPLE_S) {
      while (next < readings.length && readings[next].ts <= t) this.#take(readings[next++], now);
      this.samples.push(this.#now(t));
    }
    while (next < readings.length) this.#take(readings[next++], now);
  }

  #take(reading, now) {
    const started = performance.now();
    const result = this.engine.score(reading, now);
    if (!result) return;
    this.times.push((performance.now() - started) / 1000);
    if (this.times.length > 500) this.times.shift();
    if (result.alert) this.found.push(result.alert);
    if (this.found.length > 300) this.found.shift();
  }

  #tick() {
    const now = Date.now() / 1000;
    for (let i = 0; i < this.perSecond && this.waiting.length; i += 1) this.#take(this.waiting.shift(), now);
    if (document.hidden || this.busy || now - this.fetchedAt < FETCH_EVERY_S) return;
    this.busy = true;
    const old = now - this.packed.made_at > RENEW_AFTER_S && now - this.renewedAt > RENEW_EVERY_S;
    (old ? this.#renew(now) : this.#fetch(now)).catch(() => {}).finally(() => { this.busy = false; });
  }

  async #renew(now) {
    this.renewedAt = now;
    const next = await LiveWeather.#prepared();
    if (next.packed.made_at <= this.packed.made_at) return;
    // Not everything: the functions of the other object would go on looking at that one.
    for (const key of ['packed', 'described', 'engine', 'found', 'samples', 'waiting', 'perSecond', 'warned', 'times', 'fetchedAt', 'archivedAt', 'warningsAt', 'about']) this[key] = next[key];
  }

  async #fetch(now) {
    const away = now - this.fetchedAt;
    this.fetchedAt = now;
    if (now - this.warningsAt > WARNINGS_EVERY_S) await this.#readWarnings(now).catch(() => {});
    let readings = [];
    let direct = true;
    try {
      readings = await newest();
    } catch {
      direct = false;
    }
    // Stations can report twice between two looks at the official file, for example while the page was in the background.
    if (!direct || away > 2 * FETCH_EVERY_S || now - this.archivedAt > ARCHIVE_EVERY_S) {
      const back = Math.max(1200, now - this.archivedAt + 1200);
      readings = [...readings, ...await archived(now - back, this.engine.stations).catch(() => [])];
      this.archivedAt = now;
    }
    const { stations } = this.engine;
    const seen = new Set();
    this.waiting = [...this.waiting, ...readings].filter((r) => {
      const key = `${r.station}-${r.ts}`;
      return stations[r.station]?.last < r.ts && !seen.has(key) && seen.add(key);
    }).sort((a, b) => a.ts - b.ts);
    this.perSecond = Math.max(1, Math.ceil(this.waiting.length / SPREAD_S));
  }

  async #readWarnings(now) {
    this.warningsAt = now;
    const answer = await (await load(WARNINGS + this.packed.warnings.map(encodeURIComponent).join(','))).json();
    this.warned = answer.features.map(({ properties: p }) => ({
      zones: new Set(p.geocode?.UGC ?? []), from: Date.parse(p.onset ?? p.effective ?? p.sent) / 1000, to: Date.parse(p.ends ?? p.expires) / 1000,
    }));
  }

  useCase = async () => this.described;

  async state() {
    const now = Date.now() / 1000;
    if (now - this.samples.at(-1).t >= 2) this.samples = [...this.samples.slice(-1499), this.#now(now)];
    return {
      ...this.packed.state, stream_status: 'running', threshold: this.engine.threshold, processed_events_total: this.engine.processed,
      anomaly_rate: this.engine.rate, anomaly_rate_recent: this.engine.rate, processing_lag_p95_seconds: this.#lag() ?? 0,
      queue_depth: this.waiting.length, tracked_entities: Object.keys(this.engine.stations).length, last_snapshot_unix: this.packed.made_at,
    };
  }

  // An hour of charts is enough.
  history = async () => this.samples.filter((s) => s.t > Date.now() / 1000 - 3600);

  async alerts() {
    for (const a of this.found) {
      if (a.confirmed === null && a.zones?.length && this.warned.some((w) => w.from <= a.ts && a.ts <= w.to && a.zones.some((z) => w.zones.has(z)))) a.confirmed = true;
    }
    return [...this.found].reverse().slice(0, 200);
  }

  model = async () => this.packed.report;
  quality = async () => this.packed.quality;
  feedback = async () => ({ status: 'ok' });
}
