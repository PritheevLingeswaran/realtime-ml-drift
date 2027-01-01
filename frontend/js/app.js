import { TimeChart, timeOf } from './charts.js';
import { connect, KeyNeeded, PAGES, Refused } from './source.js';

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
const percent = (v, digits = 1) => `${(v * 100).toFixed(digits)}%`;
const axisPercent = (v) => `${+(v * 100).toFixed(2)}%`;
const millis = (s) => (s < 0.001 ? '<1 ms' : s < 0.01 ? `${(s * 1000).toFixed(1)} ms` : `${whole.format(Math.round(s * 1000))} ms`);
const capital = (s) => s.charAt(0).toUpperCase() + s.slice(1);
const plural = (n, word) => `${whole.format(n)} ${word}${n === 1 ? '' : 's'}`;

// The time, and the day too if it is not from the last few hours.
const day = new Intl.DateTimeFormat(undefined, { day: 'numeric', month: 'short' });
const when = (t) => (Math.abs(Date.now() / 1000 - t) < 43200 ? timeOf(t) : `${day.format(new Date(t * 1000))}, ${timeOf(t, false)}`);

function ago(unix) {
  if (!unix) return 'not yet';
  const s = Math.max(0, Date.now() / 1000 - unix);
  if (s < 60) return 'less than a minute ago';
  return s < 7200 ? `${plural(Math.round(s / 60), 'minute')} ago` : `${Math.round(s / 3600)} hours ago`;
}

// "fraud" is the name in the API for whatever people report, in every use case.
const MODEL_NAMES = { anomaly: 'anomaly model', fraud: 'learned model' };
const modelName = (kind, version) => `${MODEL_NAMES[kind] ?? kind} (version ${version})`;

let source;
let useCase;
let words; // What to call things: { event, events, entity, entities, problem, problems, confirm, deny }
let samples = [];
let service = {};
let alerts = [];
let waitingAlerts = null;
let selected = null;
let severity = '';
let connected = false;
const answers = new Map(); // What this tab has answered, by event id.

const charts = {
  flagged: new TimeChart($('chartFlagged')),
  rate: new TimeChart($('chartRate')),
  lag: new TimeChart($('chartLag')),
  drift: new TimeChart($('chartDrift')),
  threshold: new TimeChart($('chartThreshold')),
};

/* ---------- Status and charts ---------- */

// "amount:ks" in words: which field, and which check noticed it.
function inWords(reasons) {
  return reasons.map((reason) => {
    const [field, check] = reason.split(':');
    const { plural } = useCase.numbers[field] ?? useCase.categories[field] ?? {};
    if (reason === 'window_features') return `${words.entities} behave differently than before`;
    if (!plural) return reason.replaceAll('_', ' ');
    if (check === 'ks') return `the usual ${plural} are different`;
    if (check === 'tail_ratio') return `there are more very high ${plural}`;
    return `the mix of ${plural} is different`;
  }).join(', and ');
}

function status(s) {
  const shift = [...samples].reverse();
  const calm = shift.findIndex((p) => !p.drift_active);
  if (source.trouble) {
    return ['waiting', `Waiting for ${source.trouble}`, 'There is no answer at the moment. This page tries again every minute and then goes on by itself.'];
  }
  if (s.stream_status === 'failed') {
    return ['changed', `The stream of ${words.events} is down`, 'The service keeps trying to connect again. Scoring through the API still works.'];
  }
  if (!s.model_ready || !s.burn_in_done) {
    return ['waiting', 'Learning what is normal', `The first ${words.events} show the service what normal looks like. Alerts start after that.`];
  }
  if (s.drift_active) {
    const since = calm > 0 ? ` Noticed at ${timeOf(shift[calm - 1].t, false)}.` : '';
    const why = s.drift_reasons.length ? `${capital(inWords(s.drift_reasons))}.` : `${capital(words.events)} no longer look like the ones the model knows.`;
    return ['changed', `${capital(words.events)} have changed`, `${why}${since} The alert threshold stays fixed until this is over.`];
  }
  if (s.small_drift_active) {
    return ['', `${capital(words.events)} are slowly changing`, `${capital(inWords(s.small_drift_reasons))}. This is often natural, and nothing needs to be done right away.`];
  }
  return ['', `${capital(words.events)} look normal`, `${percent(s.anomaly_rate)} of recent ${words.events} were flagged. The service aims for ${percent(s.target_anomaly_rate, 0)}.`];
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
  showSource(true);
  setText('headline', headline);
  setText('subline', subline);
  if (source.about) setText('about', source.about); // A live page gets a new model from time to time.
  $('accept').hidden = !s.drift_active || source.alone;

  // Slow streams are easier to read per minute.
  let speed = rates();
  const recent = speed.slice(-15);
  const average = recent.length ? recent.reduce((a, p) => a + p.v, 0) / recent.length : null;
  const perMinute = average !== null && average < 5;
  if (perMinute) speed = speed.map((p) => ({ t: p.t, v: p.v * 60 }));
  const speedTitle = `${capital(words.events)} per ${perMinute ? 'minute' : 'second'}`;
  setText('rateTitle', speedTitle);
  setText('rateChartTitle', speedTitle);
  setText('figFlagged', s.model_ready ? percent(s.anomaly_rate) : '–');
  setText('figTarget', `target ${percent(s.target_anomaly_rate, 0)}`);
  setText('figRate', average === null ? '–' : whole.format(Math.round(average * (perMinute ? 60 : 1))));
  setText('figTotal', `${whole.format(s.processed_events_total)} so far`);
  setText('figLag', s.model_ready ? millis(s.processing_lag_p95_seconds) : '–');
  setText('figModel', s.model_kind === 'fraud' ? `Learned from ${words.problems}` : 'Finds the unusual');
  setText('figVersion', `version ${s.model_version}`);

  const moments = samples.slice(1).flatMap((p, i) => {
    const before = samples[i];
    if (p.model_version !== before.model_version) {
      return [{ t: p.t, text: `${capital(MODEL_NAMES[p.model_kind])} in use` }];
    }
    return p.drift_active && !before.drift_active ? [{ t: p.t, text: 'Change noticed' }] : [];
  });
  const line = (key) => samples.map((p) => ({
    t: p.t, v: p[key], hot: p.drift_active, note: p.drift_active ? `${capital(words.events)} have changed` : null,
  }));
  charts.flagged.update(line('anomaly_rate'), {
    name: `${capital(words.events)} flagged`,
    format: (v, axis) => (axis ? axisPercent(v) : percent(v, 2)),
    limit: { value: s.target_anomaly_rate, text: `Target ${percent(s.target_anomaly_rate, 0)}` },
    min: 0.025,
    moments,
    empty: s.model_ready ? `Waiting for ${words.events}` : 'The chart starts when the model is ready',
  });
  charts.rate.update(speed, { name: speedTitle, format: (v) => whole.format(Math.round(v)), min: 1 });
  charts.lag.update(line('processing_lag_p95_seconds').filter((p) => p.v !== null).map((p) => ({ t: p.t, v: p.v * 1000 })), {
    name: 'Time to answer',
    format: (v, axis) => (axis ? `${+v.toFixed(2)}` : `${v.toFixed(2)} ms`),
  });
  charts.drift.update(line('drift_score'), {
    name: 'Drift score',
    format: (v, axis) => (axis ? `${+v.toFixed(2)}` : v.toFixed(2)),
    limit: s.drift_score_threshold > 0 ? { value: s.drift_score_threshold, text: `Alarm at ${s.drift_score_threshold.toFixed(2)}` } : null,
    min: 0.5,
  });
  charts.threshold.update(line('threshold').map((p) => ({ t: p.t, v: p.v })), {
    name: 'Alert threshold',
    format: (v, axis) => (axis ? `${+v.toFixed(4)}` : v.toFixed(4)),
    zero: false,
  });
  showFacts(s);
}

function showFacts(s) {
  const facts = {
    'Stream': { stopped: `Off, ${words.events} come through the API` }[s.stream_status] ?? capital(s.stream_status),
    [`${capital(words.entities)} being watched`]: whole.format(s.tracked_entities),
    [`Inputs per ${words.event}`]: whole.format(s.features),
    'Threshold adjusts itself': source.alone ? 'With each new model' : s.adaptation_frozen ? 'Paused by hand or overload' : s.drift_active ? 'Paused during the change' : 'Yes',
    'Waiting in the queue': whole.format(s.queue_depth),
    [`${capital(words.events)} lost`]: whole.format(s.dropped_events_total),
    'Sent twice, counted once': whole.format(s.duplicate_events_total),
    [source.alone ? 'Model made' : 'State saved']: s.last_snapshot_unix ? ago(s.last_snapshot_unix) : 'Not yet, or switched off',
  };
  $('facts').replaceChildren(...Object.entries(facts).map(([k, v]) => h('div', {}, h('dt', {}, k), h('dd', {}, v))));
}

function showTable() {
  if (!document.querySelector('.table-view').open) return;
  const perSecond = new Map(rates().map((p) => [p.t, p.v]));
  const rows = samples.slice(-60).reverse().map((p) => h('tr', {},
    ...[
      timeOf(p.t), percent(p.anomaly_rate, 2), perSecond.has(p.t) ? Math.round(perSecond.get(p.t)) : '–',
      p.processing_lag_p95_seconds === null ? '–' : `${(p.processing_lag_p95_seconds * 1000).toFixed(2)} ms`, p.drift_score.toFixed(2), p.threshold.toFixed(4),
      p.drift_active ? 'Changed' : 'Normal',
    ].map((v) => h('td', {}, String(v)))));
  const names = ['Time', 'Flagged', 'Per second', 'Time to answer', 'Drift score', 'Threshold', 'Status'];
  $('historyTable').replaceChildren(
    h('thead', {}, h('tr', {}, ...names.map((n) => h('th', { scope: 'col' }, n)))), h('tbody', {}, ...rows));
}

/* ---------- Alerts ---------- */

const level = (a) => (a.severity === 'critical' ? 'high' : a.severity);

// What this tab has answered, or else what the service has heard from others.
const answerTo = (a) => answers.get(a.event_id) ?? a.confirmed ?? undefined;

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

// The value of a field that should catch the eye, such as a warning sign. The first value means "nothing".
const highlights = (a) => Object.entries(a.metadata ?? {})
  .filter(([k, v]) => useCase.categories[k]?.highlight && v !== useCase.categories[k].values[0]);

const mainReason = (a) => capital(a.reasons[0]?.text ?? a.reason.replaceAll('_', ' '));

function matching() {
  const wanted = $('search').value.trim().toLowerCase();
  return alerts.filter((a) => (!severity || level(a) === severity) && a.entity_id.toLowerCase().includes(wanted));
}

function showAlerts() {
  const rows = matching().slice(0, 100).map((a) => {
    const answer = answerTo(a);
    const more = a.reasons.length > 1 ? `and ${plural(a.reasons.length - 1, 'more reason')}` : '';
    const button = h('button', { 'data-event': a.event_id },
      h('b', {}, mainReason(a)), h('time', {}, when(a.ts)),
      h('small', {}, ...highlights(a).map(([, v]) => h('mark', {}, capital(v))), [a.entity_id.split('|')[0], more].filter(Boolean).join(', ')),
      answer === undefined ? severityMark(a) : h('small', { className: answer ? 'bad' : 'fine' }, answer ? words.confirm : words.deny));
    if (a.event_id === selected?.event_id) button.setAttribute('aria-current', 'true');
    return h('li', {}, button);
  });
  const nothing = alerts.length ? 'No alert matches this filter.' : service.model_ready ? `No ${words.events} were flagged so far.` : 'Alerts start when the model has learned what is normal.';
  const focused = $('list').contains(document.activeElement) ? document.activeElement.dataset.event : null;
  $('list').replaceChildren(...(rows.length ? rows : [h('li', { className: 'none' }, nothing)]));
  if (focused) [...$('list').querySelectorAll('button')].find((b) => b.dataset.event === focused)?.focus({ preventScroll: true });
}

// Bars start at zero, so they only fit numbers that are not negative.
const comparable = (r) => r.feature !== 'hour' && typeof r.value === 'number' && r.value >= 0 && r.typical >= 0;

function reasonItem(r) {
  const item = h('li', {}, h('p', {}, capital(r.text)));
  if (!comparable(r)) return item;
  const most = Math.max(r.value, r.typical) || 1;
  const row = (name, value, text, className) => {
    const bar = h('i', { className });
    bar.style.width = `calc((100% - 130px) * ${value / most})`;
    return [h('span', {}, name), h('span', { className: 'track' }, bar, text)];
  };
  item.append(h('div', { className: 'pair' }, ...row('Here', r.value, r.value_text, 'this'), ...row('Typical', r.typical, r.typical_text, '')));
  return item;
}

// Only for use cases that say where an event can be looked at.
function link(a) {
  if (!useCase?.link?.startsWith('https://')) return '';
  const href = useCase.link.replace('{event_id}', encodeURIComponent(a.event_id));
  return h('p', { className: 'look' }, h('a', { href, target: '_blank', rel: 'noreferrer' }, `Look at this ${words.event}`));
}

function showDetail() {
  const a = selected;
  if (!a) {
    $('detail').replaceChildren(h('h3', {}, 'No alert selected'), h('p', { className: 'lead' }, `When ${words.events} are flagged, you see here what made them stand out.`));
    return;
  }
  const shown = highlights(a);
  const facts = Object.entries(a.metadata ?? {}).filter(([k, v]) => v !== 'unknown' && !shown.some(([name]) => name === k))
    .map(([k, v]) => `${useCase.categories[k]?.label ?? k}: ${String(v).replaceAll('_', ' ')}`);
  const answer = answerTo(a);
  const answering = answer === undefined && a.learn === false
    ? [h('p', {}, `This service does not find out whether this was a real problem, so no model learns from it.`)]
    : answer === undefined ? [
      h('p', {}, 'Was this a real problem? Your answer teaches the next model.'),
      h('button', { className: 'solid', 'data-answer': 'true' }, words.confirm),
      h('button', { className: 'quiet', 'data-answer': 'false' }, words.deny),
    ]
    : [h('p', { className: 'done' }, `${answers.has(a.event_id) ? 'Your answer' : `Reported as ${words.problem}`}: ${(answer ? words.confirm : words.deny).toLowerCase()}.${source.alone && answers.has(a.event_id) ? ' On this page, answers are not saved.' : ''}`)];
  $('detail').replaceChildren(
    h('h3', {}, `Why ${a.entity_id.split('|')[0]} was flagged`),
    h('div', { className: 'meta' }, severityMark(a), ...shown.map(([k, v]) => h('mark', {}, `${capital(useCase.categories[k].label)}: ${v}`)), ...facts.map((f) => h('span', {}, f)),
      h('span', {}, when(a.ts)), h('span', {}, `score ${a.score.toFixed(3)}, flagged above ${a.threshold.toFixed(3)}`)),
    a.reasons.length
      ? h('ul', { className: 'reasons' }, ...a.reasons.map(reasonItem))
      : h('p', { className: 'lead' }, a.entity_id === 'system' ? `${mainReason(a)}.` : 'No single value stands out. The combination is unusual.'),
    link(a),
    h('div', { className: 'answer' }, ...answering));
}

function takeAlerts(fresh) {
  // Someone, or the stream itself, may have answered the alert that is open.
  const open = fresh.find((a) => a.event_id === selected?.event_id);
  if (open && open.confirmed !== selected.confirmed) {
    selected = open;
    showDetail();
  }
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
    selected = alerts.find((a) => a.reasons.some(comparable)) ?? alerts[0];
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
  h('button', { className, 'data-action': action, disabled: disabled || source.alone }, text);

function steps(model, quality) {
  const reported = quality.models.reduce((n, m) => n + m.known_frauds, 0);
  const needed = service.frauds_needed_to_train;
  const report = h('li', {}, h('h3', {}, 'Report'), big(whole.format(reported), reported < needed ? `of ${needed} reports needed` : `${words.events} reported`),
    meter(Math.min(reported, needed), needed, `${capital(words.events)} reported`), h('p', {}, `Mark alerts, and report every ${words.problem} that was missed.`));

  const ready = reported >= needed;
  const train = h('li', {}, h('h3', {}, 'Train'),
    h('p', {}, model.training ? 'A new model is being trained now.'
      : ready ? `There are enough reports to learn from.` : `To learn, the model needs more reports. An anomaly model only needs recent ${words.events}.`),
    h('div', { className: 'actions' }, act('train?kind=fraud', 'Train on reports', 'solid', !ready || model.training),
      act('train?kind=anomaly', 'Retrain anomaly model', 'quiet', model.training)));

  const compare = h('li', {}, h('h3', {}, 'Compare'));
  if (model.shadow_version === null) {
    compare.append(h('p', {}, `No second model is running. After training, it scores every ${words.event} too, but its scores are not used.`));
  } else {
    compare.append(big(whole.format(model.events_compared), 'scored by both'), meter(Math.min(model.events_compared, model.events_needed), model.events_needed, `${capital(words.events)} compared`));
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
    if (!model.can_promote) change.append(h('p', {}, `Possible once enough ${words.events} were compared.`));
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
      h('span', { className: 'title corner' }), h('span', { className: 'title' }, `Reported ${words.events} it flagged`), h('span', { className: 'title' }, 'Checked alerts that were right'),
      ...rows.flatMap((m) => [
        h('div', { className: 'name' }, h('b', {}, `Version ${m.model_version}`), h('small', {}, `${whole.format(m.events)} ${m.events === 1 ? words.event : words.events}`)),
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
      ['Report', `Mark alerts, and report every ${words.problem} that was missed.`],
      ['Train', `With ${service.frauds_needed_to_train ?? 50} reports, a model can learn what to look for.`],
      ['Compare', `The new model scores every ${words.event} too, but its scores are not used yet.`],
      ['Switch', 'You decide when the new model takes over, and can always go back.'],
    ];
    $('steps').replaceChildren(...text.map(([t, p]) => h('li', {}, h('h3', {}, t), h('p', {}, p))));
    $('quality').replaceChildren();
    return;
  }
  try {
    const current = source;
    const [model, quality] = await Promise.all([current.model(), current.quality()]);
    if (current !== source) return;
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
  $('source').className = `source ${!ok ? 'down' : source.trouble ? '' : 'live'}`;
  $('source').querySelector('span').textContent = !ok ? 'No connection' : source.trouble ? 'Reconnecting' : 'Live';
}

// Everything on the page that depends on what is watched.
function showUseCase() {
  const events = capital(words.events);
  setText('flaggedTitle', `${events} flagged`);
  setText('flaggedNote', `share of recent ${words.events}`);
  setText('alertsTitle', `Flagged ${words.events}, and why`);
  setText('searchLabel', `Find by ${words.entity}`);
  $('search').placeholder = `Find by ${words.entity}`;
  setText('driftNote', `how unlike before the ${words.entities} behave`);
  setText('tryTitle', `Try a ${words.event}`.replace(/ a (?=[aeiou])/, ' an '));

  const field = (label, control) => h('label', {}, capital(label), control);
  const input = (name, value, more = {}) => h('input', { id: `try_${name}`, name, value, required: true, maxLength: 128, ...more });
  const choice = (name, values, value) => h('select', { id: `try_${name}`, name }, ...values.map((v) => h('option', { selected: v === value }, v)));
  $('tryFields').replaceChildren(
    field(words.entity, input('entity_id', `${words.entity} 001`)),
    ...Object.entries(useCase.numbers).map(([name, n]) => {
      const number = h('input', { id: `try_${name}`, name, type: 'number', step: 'any', required: true });
      Object.assign(number, { min: n.min, max: n.max, value: n.typical ?? Math.max(n.min, 10) });
      return field(n.unit ? `${n.label} (${n.unit})` : n.label, number);
    }),
    ...Object.entries(useCase.categories).map(([name, c]) => field(c.label, c.values ? choice(name, c.values, c.default) : input(name, 'test'))),
    ...Object.entries(useCase.ids).map(([name, i]) => field(i.label, input(name, 'test'))),
  );
}

function useSource(next) {
  source?.close?.();
  source = next;
  if (source.alone) {
    $('notice').hidden = false;
    setText('about', source.about);
    for (const b of $('useCases').children) b.setAttribute('aria-pressed', String(b.dataset.page === source.described.name));
  }
  $('try').hidden = source.alone;
  setText('learningNote', source.alone ? 'The buttons work when you run the service yourself.' : '');
  [samples, alerts, waitingAlerts, selected, words, connected] = [[], [], null, null, null, false];
  $('fresh').hidden = true;
  $('list').scrollTop = 0;
}

async function refreshState() {
  if (!words) {
    const current = source;
    const described = await current.useCase();
    if (current !== source) return; // Another page was chosen in the meantime.
    [useCase, words] = [described, described.words];
    showUseCase();
    showDetail();
  }
  const current = source;
  const state = await current.state();
  const history = current.alone || !connected || !samples.length ? await current.history() : null;
  if (current !== source) return;
  service = state;
  if (history) {
    samples = history;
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

// Both need the words of the use case, which come with the first state.
async function refreshAlerts() {
  if (!words) return;
  const current = source;
  const fresh = await current.alerts();
  if (current === source) takeAlerts(fresh);
}

const refreshLearning = async () => words && showLearning();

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
  $('useCases').addEventListener('click', async (e) => {
    const name = e.target.closest('button')?.dataset.page;
    if (!name || name === source.described.name) return;
    try {
      useSource(await PAGES[name].open());
    } catch {
      toast('This could not be loaded. Please try again.');
      return;
    }
    await refreshState();
    showSource((connected = true));
    refreshAlerts();
    refreshLearning();
  });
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
    if (await asAdmin(() => source.admin('refresh_reference?reason=accepted_in_dashboard'))) toast(`From now on, ${words.events} are compared with the current ones.`);
  });
  $('keyCancel').addEventListener('click', () => $('keyDialog').close());
  document.querySelector('.table-view').addEventListener('toggle', showTable);
  $('try').addEventListener('submit', async (e) => {
    e.preventDefault();
    // Just a test, so no model should learn from it.
    const event = { event_id: `test_${crypto.randomUUID?.() ?? Date.now()}`, ts: Date.now() / 1000, learn: false };
    for (const [name, value] of new FormData(e.target)) event[name] = name in useCase.numbers ? Number(value) : value;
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
      const found = await connect();
      if (found.alone) {
        $('useCases').replaceChildren(...Object.keys(PAGES).map((name) => h('button', { 'data-page': name }, capital(name))));
      }
      useSource(found);
    } catch {
      $('source').className = 'source down';
      $('source').querySelector('span').textContent = 'No connection';
      setText('headline', 'No connection to the service');
      setText('subline', 'This page keeps trying.');
      await new Promise((resolve) => setTimeout(resolve, 3000));
    }
  }
  repeat(refreshState, STATE_EVERY_MS);
  repeat(refreshAlerts, ALERTS_EVERY_MS);
  repeat(refreshLearning, LEARNING_EVERY_MS);
}

start();
