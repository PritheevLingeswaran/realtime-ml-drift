// The learned model and its reasons, as in fraud_model.py, normalization.py and explain.py. The live pages use it to
// score in the browser. tests/test_live_page.py compares the results with those of the service.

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

export const near = (value, digits) => Number(rounded(value, digits));

function numberText(number, value, average = false) {
  const [whole, rest] = rounded(value, average ? Math.max(1, number.decimals) : number.decimals).split('.');
  const grouped = whole.replace(/\B(?=(\d{3})+$)/g, ',') + (rest ? `.${rest}` : '');
  return number.unit ? `${grouped} ${number.unit}` : grouped;
}

// "0.0167", "24.8" or "1.23e+03", like Python's :.3g
function short(value) {
  const [digits, power] = value.toPrecision(3).split('e');
  return Number(digits) + (power ? `e${power[0]}${power.slice(1).padStart(2, '0')}` : '');
}

function span(seconds) {
  for (const [unit, length] of [['day', 86400], ['hour', 3600], ['minute', 60]]) {
    if (seconds >= 2 * length || seconds === length) {
      const n = rounded(seconds / length, 0);
      return `${n} ${unit}${n === '1' ? '' : 's'}`;
    }
  }
  const n = rounded(seconds, 0);
  return `${n} second${n === '1' ? '' : 's'}`;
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

function describe(name, row, typical, windowSeconds, useCase) {
  const [value, usual] = [row[name], typical[name]];
  const { numbers, categories, ids, words } = useCase;
  if (categories[name]) return `${categories[name].label} is ${value}`;
  const window = span(windowSeconds).replace(/^1 /, '');
  if (numbers[name]) {
    const n = numbers[name];
    const [earlier, mean] = [row.count ?? 0, row[`${name}_mean`] ?? 0];
    if (n.min >= 0 && earlier >= 3 && mean > 0 && value >= 2 * mean) {
      return `${n.label} ${numberText(n, value)} is ${rounded(value / mean, 0)} times this ${words.entity}'s average of ${numberText(n, mean, true)}`;
    }
    return `${n.label} ${numberText(n, value)}, usually about ${numberText(n, usual)}`;
  }
  if (name === 'time_since_last') {
    return value >= windowSeconds ? `no other ${words.event} of this ${words.entity} in the last ${window}`
      : `${span(value)} after the previous ${words.event}, usually ${span(usual)}`;
  }
  if (name === 'count') return `${rounded(value, 0)} earlier ${value === 1 ? words.event : words.events} in the last ${window}, usually ${rounded(usual, 0)}`;
  if (name === 'rate_per_min') return `${short(value)} ${words.events} per minute in the last ${window}, usually ${short(usual)}`;
  if (name.startsWith('unique_')) {
    const field = ids[name.slice(7)] ?? categories[name.slice(7)];
    return `${rounded(value, 0)} different ${value === 1 ? field.label : field.plural} in the last ${window}, usually ${rounded(usual, 0)}`;
  }
  const [, field, part] = name.match(/^(.*)_(sum|mean|std|change)$/);
  const n = numbers[field];
  if (part === 'change') return `${n.label} is ${numberText(n, Math.abs(value), true)} ${value > 0 ? 'above' : 'below'} this ${words.entity}'s average`;
  const start = {
    sum: `${n.label} adds up to ${numberText(n, value)}`,
    mean: `average ${n.label} ${numberText(n, value, true)}`,
    std: `${n.plural} vary by ${numberText(n, value, true)}`,
  }[part];
  return `${start} in the last ${window}, usually ${numberText(n, usual, part !== 'sum')}`;
}

function valueText(name, value, useCase) {
  if (typeof value === 'string') return value;
  if (name === 'time_since_last') return span(value);
  if (useCase.numbers[name]) return numberText(useCase.numbers[name], value);
  const [, field, part] = name.match(/^(.*)_(sum|mean|std|change)$/) ?? [];
  if (useCase.numbers[field]) return numberText(useCase.numbers[field], value, part !== 'sum');
  return Number.isInteger(value) ? numberText({ decimals: 0 }, value) : short(value);
}

function explain(model, row, threshold, windowSeconds, useCase) {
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
    score_without: score, text: describe(name, row, typical, windowSeconds, useCase),
  }));
}

const severity = (score, threshold) => (score >= Math.min(0.99, threshold + 0.1) ? 'high' : score >= Math.min(0.95, threshold + 0.05) ? 'medium' : 'low');

/* ---------- Scoring ---------- */

// Keeps the threshold of the last training, and counts what was flagged.
export class Scorer {
  constructor(packed) {
    this.useCase = packed.use_case;
    this.windowSeconds = packed.window_seconds;
    this.model = new Model(packed.model);
    this.threshold = packed.state.threshold;
    this.scores = [...packed.recent_scores];
    this.keep = Math.max(1, this.scores.length);
    this.processed = packed.state.processed_events_total;
  }

  // event: { event_id, ts, entity_id }. The result has an alert if the event is flagged.
  finish(event, row, more = {}) {
    const { score } = this.model.score(row);
    this.processed += 1;
    this.scores.push(score);
    if (this.scores.length > this.keep) this.scores.shift();
    const result = { ...event, score, row, alert: null };
    if (score < this.threshold) return result;
    const reasons = explain(this.model, row, this.threshold, this.windowSeconds, this.useCase);
    result.alert = {
      ...event, score, threshold: this.threshold, severity: severity(score, this.threshold),
      reason: reasons.map((r) => r.text).join('; ') || 'unusual combination of values', reasons,
      metadata: Object.fromEntries(Object.keys(this.useCase.categories).map((name) => [name, row[name]])),
      learn: true, confirmed: null, ...more,
    };
    return result;
  }

  get rate() {
    return this.scores.length ? this.scores.filter((s) => s >= this.threshold).length / this.scores.length : 0;
  }
}
