// Live weather without a server. The page fetches new readings and scores them, like weather_source.py and
// window_store.py do in the service. The averages of each station come with the model (scripts/publish_live.py).

import { load, LivePage } from './page.js';
import { near, Scorer } from './score.js';

// The official file has the newest reading of every station. Browsers may not read it from another website, so
// the host of this page passes it on (vercel.json).
const NEWEST = 'live/readings';
// An archive of Iowa State University. A few minutes behind, but it also has the readings since the model was made.
const ARCHIVE = 'https://mesonet.agron.iastate.edu/cgi-bin/request/asos.py';
const WARNINGS = 'https://api.weather.gov/alerts/active?status=actual&message_type=alert,update&event=';

const ARCHIVE_EVERY_S = 600;
const WARNINGS_EVERY_S = 300;
const MAX_AHEAD_S = 300;
// GitHub decides when a new model is made, and that can take days. The page loads at most this many hours of readings.
// If there is a gap before them, the averages from before count only like a few readings. In the test of
// docs/evaluation_public_data.md, a model of two days is almost as good that way as a new one.
const LOAD_AT_MOST_S = 12 * 3600;
const OLD_COUNTS_AS = 6;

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

/* ---------- Scoring one reading after another ---------- */

export class WeatherEngine extends Scorer {
  constructor(packed, now = packed.until) {
    super(packed);
    this.numbers = packed.numbers;
    this.stations = Object.fromEntries(Object.entries(packed.stations).map(([code, [name, zones, last, n, mean, spread]]) => [code, { name, zones, last, n, mean: [...mean], spread: [...spread] }]));
    this.tracked = Object.keys(this.stations).length;
    if (now - packed.until <= LOAD_AT_MOST_S) return;
    for (const station of Object.values(this.stations)) {
      const less = Math.min(1, OLD_COUNTS_AS / station.n);
      station.n *= less;
      station.spread = station.spread.map((s) => s * less);
    }
  }

  // The features come from the readings before this one, and only then it is added to the averages. Readings
  // that are older than a day are not taken out.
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
    const event = { event_id: `${reading.station}-${Math.trunc(reading.ts)}`, ts: reading.ts, entity_id: `${station.name} (${reading.station})` };
    return this.finish(event, row, { learn: station.zones.length > 0, zones: station.zones });
  }
}

/* ---------- The page ---------- */

async function newest() {
  const response = await load(NEWEST);
  return readingsNow(await new Response(response.body.pipeThrough(new DecompressionStream('gzip'))).text());
}

async function archived(since, stations, seconds) {
  const moment = (t) => `${new Date(t * 1000).toISOString().slice(0, 16)}Z`;
  const fields = ['tmpf', 'dwpf', 'sknt', 'gust', 'vsby', 'alti', 'wxcodes'].map((f) => `data=${f}`).join('&');
  const how = 'tz=Etc/UTC&format=onlycomma&latlon=no&missing=empty&trace=empty&report_type=3&report_type=4';
  const span = `sts=${moment(since)}&ets=${moment(Date.now() / 1000 + 120)}`;
  return readingsBefore(await (await load(`${ARCHIVE}?${fields}&${how}&${span}`, seconds)).text(), stations);
}

export class LiveWeather extends LivePage {
  static file = 'live-data/weather.json';
  static from = 'the weather stations';
  static renewAfter = 4500; // A new model is made every hour at best.

  constructor(packed, now) {
    super(packed);
    this.from = Math.max(packed.until, now - LOAD_AT_MOST_S);
    this.engine = new WeatherEngine(packed, now);
    // Those from before a gap would look as if nothing had happened since.
    this.found = this.from > packed.until ? [] : [...packed.alerts].reverse();
    this.samples = packed.samples.map((s) => this.sample(s));
    this.warned = [];
    this.archivedAt = this.archiveAskedAt = this.warningsAt = 0;
    this.about = `This is live. Your browser fetches new readings from weather stations all over the world about once a minute and scores them itself. The model learned ${this.madeAt} from official warnings in the USA. For your safety, follow official warnings and not this page.`;
  }

  // Everything between the making of the model and now, or the last hours of it.
  async catchUp(now) {
    const [before, latest] = await Promise.allSettled([archived(this.from - 1800, this.engine.stations, 90), newest(), this.#readWarnings(now)]);
    const readings = [before, latest].flatMap((answer) => answer.value ?? []);
    // One of the two is enough.
    if (!readings.length) throw new Error('no readings');
    this.archivedAt = this.archiveAskedAt = now;
    this.replay(readings.sort((a, b) => a.ts - b.ts), this.from, now);
  }

  async fetch(now, away) {
    if (now - this.warningsAt > WARNINGS_EVERY_S) await this.#readWarnings(now).catch(() => {});
    let readings = [];
    let direct = true;
    try {
      readings = await newest();
    } catch {
      direct = false;
    }
    // Stations can report twice between two looks at the official file, for example while the page was in the background.
    // If the archive refuses, it is left alone for a while, as long as the official file answers.
    const due = now - this.archivedAt > ARCHIVE_EVERY_S && now - this.archiveAskedAt > ARCHIVE_EVERY_S;
    if (!direct || away > 120 || due) {
      this.archiveAskedAt = now;
      const back = Math.min(LOAD_AT_MOST_S, Math.max(1200, now - this.archivedAt + 1200));
      try {
        readings = [...readings, ...await archived(now - back, this.engine.stations)];
        this.archivedAt = now;
      } catch (error) {
        if (!direct) throw error;
      }
    }
    const { stations } = this.engine;
    const seen = new Set();
    this.queue([...this.waiting, ...readings].filter((r) => {
      const key = `${r.station}-${r.ts}`;
      return stations[r.station]?.last < r.ts && !seen.has(key) && seen.add(key);
    }).sort((a, b) => a.ts - b.ts));
  }

  async #readWarnings(now) {
    this.warningsAt = now;
    const answer = await (await load(WARNINGS + this.packed.warnings.map(encodeURIComponent).join(','))).json();
    this.warned = answer.features.map(({ properties: p }) => ({
      zones: new Set(p.geocode?.UGC ?? []), from: Date.parse(p.onset ?? p.effective ?? p.sent) / 1000, to: Date.parse(p.ends ?? p.expires) / 1000,
    }));
  }

  confirm() {
    for (const a of this.found) {
      if (a.confirmed === null && a.zones?.length && this.warned.some((w) => w.from <= a.ts && a.ts <= w.to && a.zones.some((z) => w.zones.has(z)))) a.confirmed = true;
    }
  }
}
