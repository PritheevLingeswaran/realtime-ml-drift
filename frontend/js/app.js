import { TimeChart, timeOf } from './charts.js';
import { connect, KeyNeeded, Refused } from './source.js';

const STATE_EVERY_MS = 2000;
const ALERTS_EVERY_MS = 4000;
const LEARNING_EVERY_MS = 6000;

const $ = (id) => document.getElementById(id);

// Builds an element. Text always goes in as text, never as HTML: names come from outside.
function h(tag, props = {}, ...children) {
  const node = document.createElement(tag);
  for (const [key, value] of Object.entries(props)) {
    if (key in node) node[key] = value;
    else node.setAttribute(key, value);
  }
  node.append(...children.filter((c) => c !== null && c !== undefined));
  return node;
}

const whole = new Intl.NumberFormat();
const money = new Intl.NumberFormat(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const percent = (v, digits = 1) => `${(v * 100).toFixed(digits)}%`;
const axisPercent = (v) => `${+(v * 100).toFixed(2)}%`;
const millis = (s) => (s < 0.001 ? '<1 ms' : s < 0.01 ? `${(s * 1000).toFixed(1)} ms` : `${whole.format(Math.round(s * 1000))} ms`);
const capital = (s) => s.charAt(0).toUpperCase() + s.slice(1);
const plural = (n, word) => `${whole.format(n)} ${word}${n === 1 ? '' : 's'}`;

// The time, and the day too if the payment is not from the last few hours.
const day = new Intl.DateTimeFormat(undefined, { day: 'numeric', month: 'short' });
const when = (t) => (Math.abs(Date.now() / 1000 - t) < 43200 ? timeOf(t) : `${day.format(new Date(t * 1000))}, ${timeOf(t, false)}`);

function ago(unix) {
  if (!unix) return 'not yet';
  const s = Math.max(0, Date.now() / 1000 - unix);
  if (s < 60) return 'less than a minute ago';
  return s < 7200 ? `${plural(Math.round(s / 60), 'minute')} ago` : `${Math.round(s / 3600)} hours ago`;
}

function span(seconds) {
  for (const [unit, length] of [['day', 86400], ['hour', 3600], ['minute', 60]]) {
    if (seconds >= 2 * length || seconds === length) return plural(Math.round(seconds / length), unit);
  }
  return plural(Math.round(seconds), 'second');
}

const MODELS = { anomaly: 'Finds the unusual', fraud: 'Learned from fraud' };
const MODEL_NAMES = { anomaly: 'anomaly model', fraud: 'fraud model' };
const modelName = (kind, version) => `${MODEL_NAMES[kind] ?? kind} (version ${version})`;

let source;
let samples = [];
let service = {};
let alerts = [];
let waitingAlerts = null;
let selected = null;
let severity = '';
let connected = false;
const answers = new Map(); // What this tab has answered, by event id.

const charts = {
  flagged: new TimeChart($('chartFlagged'), 'Payments flagged as suspicious'),
  rate: new TimeChart($('chartRate'), 'Payments per second'),
  lag: new TimeChart($('chartLag'), 'Time to answer'),
  drift: new TimeChart($('chartDrift'), 'Drift score'),
  threshold: new TimeChart($('chartThreshold'), 'Alert threshold'),
};

/* ---------- Status and charts ---------- */

const CHANGES = {
  'amount:ks': 'the usual amounts are different',
  'amount:tail_ratio': 'there are more very large amounts',
  'merchant_category:psi': 'the mix of shops is different',
  'country:psi': 'payments come from other countries',
  'channel:psi': 'the mix of web, mobile and shop payments is different',
  'device_type:psi': 'people use other devices',
  window_features: 'accounts behave differently than before',
};
const inWords = (reasons) => reasons.map((r) => CHANGES[r] ?? r.replaceAll('_', ' ')).join(', and ');

function status(s) {
  const shift = [...samples].reverse();
  const calm = shift.findIndex((p) => !p.drift_active);
  if (s.stream_status === 'failed') {
    return ['changed', 'The payment stream is down', 'The service keeps trying to connect again. Scoring through the API still works.'];
  }
  if (!s.model_ready || !s.burn_in_done) {
    return ['waiting', 'Learning what is normal', 'The first payments show the service what normal looks like. Alerts start after that.'];
  }
  if (s.drift_active) {
    const since = calm > 0 ? ` Noticed at ${timeOf(shift[calm - 1].t, false)}.` : '';
    const why = s.drift_reasons.length ? `${capital(inWords(s.drift_reasons))}.` : 'Payments no longer look like the ones the model knows.';
    return ['changed', 'Payments have changed', `${why}${since} The alert threshold stays fixed until this is over.`];
  }
  if (s.small_drift_active) {
    return ['', 'Payments are slowly changing', `${capital(inWords(s.small_drift_reasons))}. This is often natural, and nothing needs to be done right away.`];
  }
  return ['', 'Payments look normal', `${percent(s.anomaly_rate)} of recent payments were flagged. The service aims for ${percent(s.target_anomaly_rate, 0)}.`];
}

function setText(id, text) {
  if ($(id).textContent !== text) $(id).textContent = text;
}

function rates() {
  return samples.slice(1).flatMap((p, i) => {
    const before = samples[i];
    const seconds = p.t - before.t;
    const count = p.processed_events_total - before.processed_events_total;
    return count < 0 || seconds <= 0 || seconds > 15 ? [] : [{ t: p.t, v: count / seconds }];
  });
}

function showStatus() {
  const s = service;
  const [mood, headline, subline] = status(s);
  $('overview').classList.toggle('changed', mood === 'changed');
  $('overview').classList.toggle('waiting', mood === 'waiting');
  $('statusMark').setAttribute('d', mood === 'changed' ? 'M24 13v14M24 34.5v.1' : mood === 'waiting' ? 'M15 24h.1M24 24h.1M33 24h.1' : 'M15 24.5l6.5 6.5L34 18');
  setText('headline', headline);
  setText('subline', subline);
  $('accept').hidden = !s.drift_active || source.recorded;

  const perSecond = rates();
  const recent = perSecond.slice(-5);
  setText('figFlagged', s.model_ready ? percent(s.anomaly_rate) : '–');
  setText('figTarget', `target ${percent(s.target_anomaly_rate, 0)}`);
  setText('figRate', recent.length ? whole.format(Math.round(recent.reduce((a, p) => a + p.v, 0) / recent.length)) : '–');
  setText('figTotal', `${whole.format(s.processed_events_total)} so far`);
  setText('figLag', s.model_ready ? millis(s.processing_lag_p95_seconds) : '–');
  setText('figModel', MODELS[s.model_kind] ?? s.model_kind);
  setText('figVersion', `version ${s.model_version}`);

  const moments = samples.slice(1).flatMap((p, i) => {
    const before = samples[i];
    if (p.model_version !== before.model_version) {
      return [{ t: p.t, text: p.model_kind === 'fraud' ? 'Fraud model in use' : 'Anomaly model in use' }];
    }
    return p.drift_active && !before.drift_active ? [{ t: p.t, text: 'Change noticed' }] : [];
  });
  const line = (key) => samples.map((p) => ({
    t: p.t, v: p[key], hot: p.drift_active, note: p.drift_active ? 'Payments have changed' : null,
  }));
  charts.flagged.update(line('anomaly_rate'), {
    format: (v, axis) => (axis ? axisPercent(v) : percent(v, 2)),
    limit: { value: s.target_anomaly_rate, text: `Target ${percent(s.target_anomaly_rate, 0)}` },
    min: 0.025,
    moments,
    empty: s.model_ready ? 'Waiting for payments' : 'The chart starts when the model is ready',
  });
  charts.rate.update(perSecond, { format: (v) => whole.format(Math.round(v)), min: 1 });
  charts.lag.update(line('processing_lag_p95_seconds').map((p) => ({ t: p.t, v: p.v * 1000 })), {
    format: (v, axis) => (axis ? `${+v.toFixed(2)}` : `${v.toFixed(2)} ms`),
  });
  charts.drift.update(line('drift_score'), {
    format: (v, axis) => (axis ? `${+v.toFixed(2)}` : v.toFixed(2)),
    limit: s.drift_score_threshold > 0 ? { value: s.drift_score_threshold, text: `Alarm at ${s.drift_score_threshold.toFixed(2)}` } : null,
    min: 0.5,
  });
  charts.threshold.update(line('threshold').map((p) => ({ t: p.t, v: p.v })), {
    format: (v, axis) => (axis ? `${+v.toFixed(4)}` : v.toFixed(4)),
    zero: false,
  });
  showFacts(s);
}

function showFacts(s) {
  const facts = {
    'Payment stream': { stopped: source.recorded ? 'Recorded' : 'Off, payments come through the API' }[s.stream_status] ?? capital(s.stream_status),
    'Accounts being watched': whole.format(s.tracked_entities),
    'Inputs per payment': whole.format(s.features),
    'Threshold adjusts itself': s.adaptation_frozen ? 'Paused by hand or overload' : s.drift_active ? 'Paused during the change' : 'Yes',
    'Waiting in the queue': whole.format(s.queue_depth),
    'Payments lost': whole.format(s.dropped_events_total),
    'Sent twice, counted once': whole.format(s.duplicate_events_total),
    'State saved': s.last_snapshot_unix ? ago(s.last_snapshot_unix) : 'Not yet, or switched off',
  };
  $('facts').replaceChildren(...Object.entries(facts).map(([k, v]) => h('div', {}, h('dt', {}, k), h('dd', {}, v))));
}

function showTable() {
  if (!document.querySelector('.table-view').open) return;
  const perSecond = new Map(rates().map((p) => [p.t, p.v]));
  const rows = samples.slice(-60).reverse().map((p) => h('tr', {},
    ...[
      timeOf(p.t), percent(p.anomaly_rate, 2), perSecond.has(p.t) ? Math.round(perSecond.get(p.t)) : '–',
      `${(p.processing_lag_p95_seconds * 1000).toFixed(2)} ms`, p.drift_score.toFixed(2), p.threshold.toFixed(4),
      p.drift_active ? 'Changed' : 'Normal',
    ].map((v) => h('td', {}, String(v)))));
  const names = ['Time', 'Flagged', 'Per second', 'Time to answer', 'Drift score', 'Threshold', 'Status'];
  $('historyTable').replaceChildren(
    h('thead', {}, h('tr', {}, ...names.map((n) => h('th', { scope: 'col' }, n)))), h('tbody', {}, ...rows));
}

/* ---------- Alerts ---------- */

const level = (a) => (a.severity === 'critical' ? 'high' : a.severity);

function severityMark(a) {
  const bars = { low: 1, medium: 2, high: 3 }[level(a)];
  const icon = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
  icon.setAttribute('viewBox', '0 0 14 12');
  icon.setAttribute('aria-hidden', 'true');
  for (let i = 0; i < 3; i += 1) {
    const bar = document.createElementNS('http://www.w3.org/2000/svg', 'rect');
    for (const [k, v] of Object.entries({ x: i * 5, y: 8 - i * 4, width: 3.5, height: 4 + i * 4, rx: 1 })) bar.setAttribute(k, v);
    if (i < bars) bar.setAttribute('class', 'on');
    icon.append(bar);
  }
  return h('span', { className: 'sev' }, icon, capital(level(a)));
}

const mainReason = (a) => capital(a.reasons[0]?.text ?? a.reason);

function matching() {
  const wanted = $('search').value.trim().toLowerCase();
  return alerts.filter((a) => (!severity || level(a) === severity) && a.entity_id.toLowerCase().includes(wanted));
}

function showAlerts() {
  const rows = matching().slice(0, 100).map((a) => {
    const answer = answers.get(a.event_id);
    const more = a.reasons.length > 1 ? `and ${plural(a.reasons.length - 1, 'more reason')}` : '';
    const button = h('button', { 'data-event': a.event_id },
      h('b', {}, mainReason(a)), h('time', {}, when(a.ts)),
      h('small', {}, [a.entity_id.split('|')[0], more].filter(Boolean).join(', ')),
      answer === undefined ? severityMark(a) : h('small', { className: answer ? 'bad' : 'fine' }, answer ? 'Fraud' : 'Not fraud'));
    if (a.event_id === selected?.event_id) button.setAttribute('aria-current', 'true');
    return h('li', {}, button);
  });
  const nothing = alerts.length ? 'No alert matches this filter.' : service.model_ready ? 'No suspicious payments so far.' : 'Alerts start when the model has learned what is normal.';
  const focused = $('list').contains(document.activeElement) ? document.activeElement.dataset.event : null;
  $('list').replaceChildren(...(rows.length ? rows : [h('li', { className: 'none' }, nothing)]));
  if (focused) [...$('list').querySelectorAll('button')].find((b) => b.dataset.event === focused)?.focus({ preventScroll: true });
}

const AMOUNTS = new Set(['amount', 'amt_sum_5m', 'amt_mean_5m', 'amt_std_5m']);
const COMPARABLE = new Set([...AMOUNTS, 'cnt_5m', 'uniq_merchant_5m', 'uniq_country_5m', 'time_since_last', 'rate_per_min']);

function valueText(feature, value) {
  if (AMOUNTS.has(feature)) return money.format(value);
  if (feature === 'time_since_last') return span(value);
  return Number.isInteger(value) ? whole.format(value) : Number(value).toPrecision(3);
}

function reasonItem(r) {
  const item = h('li', {}, h('p', {}, capital(r.text)));
  if (!COMPARABLE.has(r.feature)) return item;
  const most = Math.max(r.value, r.typical) || 1;
  const row = (name, value, className) => {
    const bar = h('i', { className });
    bar.style.width = `calc((100% - 110px) * ${value / most})`;
    return [h('span', {}, name), h('span', { className: 'track' }, bar, valueText(r.feature, value))];
  };
  item.append(h('div', { className: 'pair' }, ...row('Here', r.value, 'this'), ...row('Typical', r.typical, '')));
  return item;
}

function showDetail() {
  const a = selected;
  if (!a) {
    $('detail').replaceChildren(h('h3', {}, 'No alert selected'), h('p', { className: 'lead' }, 'When a payment is flagged, you see here what made it suspicious.'));
    return;
  }
  const facts = [a.metadata?.merchant_category?.replaceAll('_', ' '), a.metadata?.channel, a.metadata?.country].filter(Boolean);
  const answer = answers.get(a.event_id);
  const answering = answer === undefined
    ? [
      h('p', {}, 'Was it really fraud? Your answer teaches the next model.'),
      h('button', { className: 'solid', 'data-answer': 'true' }, 'Fraud'),
      h('button', { className: 'quiet', 'data-answer': 'false' }, 'Not fraud'),
    ]
    : [h('p', { className: 'done' }, `Marked as ${answer ? 'fraud' : 'not fraud'}.${source.recorded ? ' In this recording, answers are not saved.' : ''}`)];
  $('detail').replaceChildren(
    h('h3', {}, `Why ${a.entity_id.split('|')[0]} was flagged`),
    h('div', { className: 'meta' }, severityMark(a), h('span', {}, facts.join(', ')),
      h('span', {}, when(a.ts)), h('span', {}, `score ${a.score.toFixed(3)}, flagged above ${a.threshold.toFixed(3)}`)),
    a.reasons.length
      ? h('ul', { className: 'reasons' }, ...a.reasons.map(reasonItem))
      : h('p', { className: 'lead' }, 'No single value stands out. The combination is unusual.'),
    h('div', { className: 'answer' }, ...answering));
}

function takeAlerts(fresh) {
  // The list does not move while someone is reading or using it.
  const known = new Set(alerts.map((a) => a.event_id));
  const added = fresh.filter((a) => !known.has(a.event_id)).length;
  const busy = $('list').matches(':hover') || $('list').contains(document.activeElement) || $('list').scrollTop > 40;
  if (alerts.length && added && busy) {
    waitingAlerts = fresh;
    $('fresh').textContent = `Show ${plural(added, 'new alert')}`;
    $('fresh').hidden = false;
    return;
  }
  alerts = fresh;
  waitingAlerts = null;
  $('fresh').hidden = true;
  if (!selected && alerts.length) {
    selected = alerts.find((a) => a.reasons.some((r) => COMPARABLE.has(r.feature))) ?? alerts[0];
    showDetail();
  }
  showAlerts();
}

async function answer(isFraud) {
  const { event_id: id } = selected;
  const saved = await asAdmin(() => source.feedback(id, isFraud));
  if (!saved) return;
  answers.set(id, isFraud);
  showAlerts();
  if (selected.event_id === id) showDetail();
  showLearning();
}

/* ---------- Learning ---------- */

function meter(value, of, label) {
  const bar = h('i');
  bar.style.width = `${Math.min(100, (value / of) * 100)}%`;
  return h('div', { className: 'meter', role: 'meter', 'aria-label': label, 'aria-valuenow': value, 'aria-valuemin': 0, 'aria-valuemax': of }, bar);
}

const big = (value, rest) => h('strong', {}, value, ' ', h('small', {}, rest));
const act = (action, text, className = 'quiet', disabled = false) =>
  h('button', { className, 'data-action': action, disabled: disabled || source.recorded }, text);

function steps(model, quality) {
  const reported = quality.models.reduce((n, m) => n + m.known_frauds, 0);
  const needed = service.frauds_needed_to_train;
  const report = h('li', {}, h('h3', {}, 'Report'), big(whole.format(reported), reported < needed ? `of ${needed} frauds needed` : 'frauds reported'),
    meter(Math.min(reported, needed), needed, 'Frauds reported'), h('p', {}, 'Mark alerts, and report fraud that was missed.'));

  const ready = reported >= needed;
  const train = h('li', {}, h('h3', {}, 'Train'),
    h('p', {}, model.training ? 'A new model is being trained now.'
      : ready ? 'There is enough reported fraud to train a model on it.' : 'A fraud model needs more reported fraud. An anomaly model only needs recent payments.'),
    h('div', { className: 'actions' }, act('train?kind=fraud', 'Train fraud model', 'solid', !ready || model.training),
      act('train?kind=anomaly', 'Retrain anomaly model', 'quiet', model.training)));

  const compare = h('li', {}, h('h3', {}, 'Compare'));
  if (model.shadow_version === null) {
    compare.append(h('p', {}, 'No second model is running. After training, it scores every payment too, but its scores are not used.'));
  } else {
    compare.append(big(whole.format(model.events_compared), 'scored by both'), meter(Math.min(model.events_compared, model.events_needed), model.events_needed, 'Payments compared'));
    const c = model.comparison;
    const line = (name, now, other) => h('tr', {}, h('th', { scope: 'row' }, name), h('td', {}, now), h('td', {}, other));
    if (c) {
      compare.append(h('table', { className: 'versus' },
        h('thead', {}, h('tr', {}, h('td'), h('th', { scope: 'col' }, `Now (${model.live_version})`), h('th', { scope: 'col' }, `Silent (${model.shadow_version})`))),
        h('tbody', {}, line('Would flag', percent(c.live_alert_rate), percent(c.shadow_alert_rate)))));
    }
    compare.append(h('p', {}, `The ${modelName(model.shadow_kind, model.shadow_version)} runs silently.`));
  }

  const change = h('li', {}, h('h3', {}, 'Switch'), h('p', {}, `In use: ${modelName(model.live_kind, model.live_version)}.`));
  if (model.shadow_version !== null) {
    const back = model.shadow_version < model.live_version;
    change.append(h('div', { className: 'actions' },
      act('promote', back ? `Go back to version ${model.shadow_version}` : `Use version ${model.shadow_version}`, 'solid', !model.can_promote),
      act('discard', `Discard version ${model.shadow_version}`)));
    if (!model.can_promote) change.append(h('p', {}, 'Possible once enough payments were compared.'));
  } else {
    change.append(h('p', {}, 'Nothing switches by itself. You can always go back.'));
  }
  return [report, train, compare, change];
}

function qualityBars(quality) {
  const rows = quality.models.filter((m) => m.known_frauds > 0 || m.alerts_checked > 0);
  if (!rows.length) return [];
  const bar = (part, of) => {
    const detail = `${whole.format(part)} of ${whole.format(of)}`;
    // A share of a handful says nothing about a model.
    if (of < 20) return h('div', { className: 'title' }, of ? `Too few answers yet (${detail})` : 'No answers yet');
    const share = part / of;
    const fill = h('i');
    fill.style.width = `calc((100% - 60px) * ${share})`;
    return h('div', {}, h('div', { className: 'track' }, fill, percent(share, 0)), h('small', {}, detail));
  };
  return [
    h('h3', {}, 'How good each model was, according to the answers'),
    h('div', { className: 'bars' },
      h('span', { className: 'title corner' }), h('span', { className: 'title' }, 'Reported frauds it flagged'), h('span', { className: 'title' }, 'Checked alerts that were fraud'),
      ...rows.flatMap((m) => [
        h('div', { className: 'name' }, h('b', {}, `Version ${m.model_version}`), h('small', {}, plural(m.events, 'payment'))),
        bar(m.known_frauds_flagged, m.known_frauds),
        bar(m.known_frauds_flagged, m.alerts_checked),
      ])),
  ];
}

async function showLearning() {
  const unlocked = Boolean(source.adminKey);
  $('unlock').hidden = unlocked;
  if (!unlocked) {
    const text = [
      ['Report', 'Mark alerts as fraud or not fraud, and report fraud that was missed.'],
      ['Train', `With ${service.frauds_needed_to_train ?? 50} reported frauds, a model can learn what fraud looks like.`],
      ['Compare', 'The new model scores every payment too, but its scores are not used yet.'],
      ['Switch', 'You decide when the new model takes over, and can always go back.'],
    ];
    $('steps').replaceChildren(...text.map(([t, p]) => h('li', {}, h('h3', {}, t), h('p', {}, p))));
    $('quality').replaceChildren();
    return;
  }
  try {
    const [model, quality] = await Promise.all([source.model(), source.quality()]);
    // Do not take a button away from under someone's finger.
    if ($('steps').contains(document.activeElement) && document.activeElement.matches('button:not(:disabled)')) document.activeElement.blur();
    $('steps').replaceChildren(...steps(model, quality));
    $('quality').replaceChildren(...qualityBars(quality));
  } catch (error) {
    if (error instanceof KeyNeeded) {
      source.forgetAdminKey();
      showLearning();
    } else if (error instanceof Refused) {
      $('quality').replaceChildren(h('p', { className: 'error' }, `The learning figures are not available: ${error.message.replaceAll('_', ' ')}.`));
    }
  }
}

/* ---------- Keys and actions ---------- */

function toast(text) {
  $('toast').textContent = text;
  $('toast').classList.add('show');
  clearTimeout(toast.timer);
  toast.timer = setTimeout(() => $('toast').classList.remove('show'), 5000);
}

function askKey(kind, wrong) {
  setText('keyTitle', kind === 'admin' ? 'Admin key' : 'API key');
  setText('keyText', kind === 'admin'
    ? 'Whoever answers alerts decides what the next model learns, so this needs the admin key. It is kept only until you close this tab.'
    : 'This service needs an API key. It is kept only until you close this tab.');
  $('keyError').hidden = !wrong;
  $('keyInput').value = '';
  $('keyDialog').returnValue = '';
  $('keyDialog').showModal();
  return new Promise((resolve) => {
    $('keyDialog').addEventListener('close', () => resolve($('keyDialog').returnValue === 'ok' ? $('keyInput').value.trim() : null), { once: true });
  });
}

// Runs an action that needs the admin key and asks for the key until it fits or the person gives up.
async function asAdmin(action) {
  for (let wrong = false; ; wrong = true) {
    if (!source.adminKey) {
      const key = await askKey('admin', wrong);
      if (!key) return null;
      source.setKey('admin', key);
    }
    try {
      return await action();
    } catch (error) {
      if (error instanceof KeyNeeded) {
        source.forgetAdminKey();
        continue;
      }
      toast(error instanceof Refused ? `Not done: ${error.message.replaceAll('_', ' ')}.` : 'Not done: the service could not be reached.');
      return null;
    }
  }
}

const DONE = { train: 'The new model is trained and now runs silently.', promote: 'Switched to the other model.', discard: 'The silent model was discarded.' };

async function changeModel(button) {
  const action = button.dataset.action;
  button.disabled = true;
  if (action.startsWith('train')) button.textContent = 'Training…';
  if (await asAdmin(() => source.admin(`model/${action}`))) toast(DONE[action.split('?')[0]]);
  showLearning();
}

/* ---------- Start ---------- */

function showSource(ok) {
  $('source').className = `source ${!ok ? 'down' : source.recorded ? '' : 'live'}`;
  $('source').querySelector('span').textContent = !ok ? 'No connection' : source.recorded ? 'Recording' : 'Live';
}

async function refreshState() {
  service = await source.state();
  if (source.recorded || !connected || !samples.length) {
    samples = await source.history();
  } else {
    // The same figures as in /history, so that one request per round is enough.
    const last = samples.at(-1);
    if (service.processed_events_total !== last.processed_events_total && service.model_ready) {
      samples = [...samples.slice(-899), { t: Date.now() / 1000, ...service }];
    }
  }
  showStatus();
  showTable();
}

// Repeats a request for as long as the page is open, one at a time.
async function repeat(work, every) {
  for (;;) {
    if (!document.hidden) {
      try {
        await work();
        if (work === refreshState && !connected) showSource((connected = true));
      } catch (error) {
        if (error instanceof KeyNeeded) {
          const key = await askKey('client', Boolean(source.clientKey));
          if (key) {
            source.setKey('client', key);
            continue;
          }
        }
        if (work === refreshState) {
          showSource((connected = false));
          setText('headline', 'No connection to the service');
          setText('subline', 'The figures below may be old. This page keeps trying.');
        }
      }
    }
    await new Promise((resolve) => setTimeout(resolve, every));
  }
}

function listen() {
  $('severity').addEventListener('click', (e) => {
    const button = e.target.closest('button');
    if (!button) return;
    severity = button.dataset.severity;
    for (const b of $('severity').children) b.setAttribute('aria-pressed', String(b === button));
    showAlerts();
  });
  $('search').addEventListener('input', showAlerts);
  $('fresh').addEventListener('click', () => {
    alerts = waitingAlerts ?? alerts;
    $('fresh').hidden = true;
    $('list').scrollTop = 0;
    showAlerts();
  });
  $('list').addEventListener('click', (e) => {
    const id = e.target.closest('button')?.dataset.event;
    if (!id) return;
    selected = alerts.find((a) => a.event_id === id) ?? selected;
    showAlerts();
    showDetail();
    if (matchMedia('(max-width: 860px)').matches) $('detail').scrollIntoView({ block: 'start' });
  });
  $('detail').addEventListener('click', (e) => {
    const button = e.target.closest('[data-answer]');
    if (button) answer(button.dataset.answer === 'true');
  });
  $('steps').addEventListener('click', (e) => {
    const button = e.target.closest('[data-action]');
    if (button) changeModel(button);
  });
  $('unlock').addEventListener('click', () => asAdmin(() => source.model()).then(showLearning));
  $('accept').addEventListener('click', async () => {
    if (await asAdmin(() => source.admin('refresh_reference?reason=accepted_in_dashboard'))) toast('From now on, payments are compared with the current ones.');
  });
  $('keyCancel').addEventListener('click', () => $('keyDialog').close());
  document.querySelector('.table-view').addEventListener('toggle', showTable);
  $('try').addEventListener('submit', async (e) => {
    e.preventDefault();
    const fields = Object.fromEntries(new FormData(e.target));
    const event = {
      ...fields, amount: Number(fields.amount), event_id: `test_${crypto.randomUUID?.() ?? Date.now()}`, ts: Date.now() / 1000,
      merchant_id: 'm_0001', country: 'US', device_type: 'desktop',
    };
    try {
      const r = await source.score(event);
      const text = r.status !== 'scored' ? 'The model is still learning what is normal. Try again in a few minutes.'
        : r.is_anomaly ? `Flagged, score ${r.score.toFixed(3)}: ${r.reasons.join('; ') || 'unusual combination of values'}.`
          : `Not flagged. Its score is ${r.score.toFixed(3)}, and alerts start at ${r.threshold.toFixed(3)}.`;
      $('tryResult').className = r.is_anomaly ? 'bad' : 'fine';
      $('tryResult').textContent = text;
    } catch (error) {
      $('tryResult').className = 'bad';
      $('tryResult').textContent = error instanceof Refused ? `Not accepted: ${error.message.replaceAll('_', ' ')}.` : 'The service could not be reached.';
    }
  });
}

async function start() {
  listen();
  while (!source) {
    try {
      source = await connect();
    } catch {
      $('source').className = 'source down';
      $('source').querySelector('span').textContent = 'No connection';
      setText('headline', 'No connection to the service');
      setText('subline', 'This page keeps trying.');
      await new Promise((resolve) => setTimeout(resolve, 3000));
    }
  }
  $('try').hidden = source.recorded;
  if (source.recorded) {
    $('notice').hidden = false;
    $('notice').textContent = source.about;
    $('learningLead').append(' The buttons work when you run the service yourself.');
  }
  showDetail();
  repeat(refreshState, STATE_EVERY_MS);
  repeat(async () => takeAlerts(await source.alerts()), ALERTS_EVERY_MS);
  repeat(showLearning, LEARNING_EVERY_MS);
}

start();
