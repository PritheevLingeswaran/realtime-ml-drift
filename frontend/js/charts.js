// Line charts over time, drawn as SVG. One measure per chart, so that there is only ever one scale.

const NS = 'http://www.w3.org/2000/svg';
const MARGIN = { top: 26, right: 8, bottom: 26, left: 48 };
// A longer pause between two samples means that there was no traffic, so the line stops there.
const GAP_SECONDS = 15;

const clock = new Intl.DateTimeFormat(undefined, { hour: '2-digit', minute: '2-digit', hourCycle: 'h23' });
const clockSeconds = new Intl.DateTimeFormat(undefined, {
  hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23',
});
export const timeOf = (t, seconds = true) => (seconds ? clockSeconds : clock).format(new Date(t * 1000));

function svg(name, attributes = {}, text) {
  const node = document.createElementNS(NS, name);
  for (const [key, value] of Object.entries(attributes)) node.setAttribute(key, value);
  if (text !== undefined) node.textContent = text;
  return node;
}

// Round steps, at most `count` of them, that cover low to high.
function ticks(low, high, count) {
  const rough = (high - low) / count;
  const power = 10 ** Math.floor(Math.log10(rough));
  const step = [1, 2, 2.5, 5, 10].map((m) => m * power).find((s) => s >= rough * 0.999);
  const from = Math.floor(low / step + 1e-9);
  const to = Math.ceil(high / step - 1e-9);
  return Array.from({ length: to - from + 1 }, (_, i) => (from + i) * step);
}

function timeTicks(from, to, width) {
  const wanted = Math.max(2, Math.floor(width / 110));
  const step = [15, 30, 60, 120, 300, 600].find((s) => (to - from) / s <= wanted) ?? 1200;
  const out = [];
  for (let t = Math.ceil(from / step) * step; t <= to; t += step) out.push(t);
  return { step, out };
}

/**
 * name: what the chart shows, for screen readers. format(value): text for axis and tooltip. limit: {value, text} draws a dashed reference line.
 * min and headroom shape the scale. zero: false lets the scale start above zero.
 * moments: [{t, text}] are labelled above the plot. Points with hot: true are drawn as an alarm.
 */
export class TimeChart {
  #host; #tip; #points = []; #options; #x; #y; #hover = null; #size;

  constructor(host) {
    this.#host = host;
    this.#tip = Object.assign(document.createElement('div'), { className: 'tip', hidden: true });
    host.tabIndex = 0;
    host.setAttribute('role', 'img');
    host.addEventListener('pointermove', (e) => this.#point(e.clientX - host.getBoundingClientRect().left));
    host.addEventListener('pointerleave', () => this.#leave());
    host.addEventListener('blur', () => this.#leave());
    host.addEventListener('keydown', (e) => {
      const by = { ArrowLeft: -1, ArrowRight: 1 }[e.key];
      if (!by || !this.#points.length) return;
      e.preventDefault();
      const last = this.#points.length - 1;
      const at = this.#hover === null ? last : this.#points.findIndex((p) => p.t === this.#hover);
      this.#hover = this.#points[Math.min(last, Math.max(0, (at < 0 ? last : at) + by))].t;
      this.#draw();
    });
    new ResizeObserver(() => this.#options && this.#draw()).observe(host);
  }

  update(points, options) {
    this.#points = points;
    this.#options = options;
    this.#draw();
  }

  #leave() {
    this.#hover = null;
    if (this.#options) this.#draw();
  }

  #point(x) {
    if (this.#points.length < 2) return;
    const near = (p) => Math.abs(this.#x(p.t) - x);
    this.#hover = this.#points.reduce((best, p) => (near(p) < near(best) ? p : best)).t;
    this.#draw();
  }

  #draw() {
    const { name, format, limit, moments = [], min = 0, zero = true, empty = 'Waiting for data' } = this.#options;
    const points = this.#points;
    const width = this.#host.clientWidth;
    const height = this.#host.clientHeight;
    this.#host.replaceChildren();
    if (points.length < 2) {
      this.#host.append(Object.assign(document.createElement('p'), { className: 'empty', textContent: empty }));
      this.#host.setAttribute('aria-label', `${name}: ${empty}`);
      return;
    }
    const values = points.map((p) => p.v).concat(limit ? [limit.value] : []);
    const highest = Math.max(...values, min);
    const lowest = zero ? 0 : Math.min(...values);
    const spread = highest - lowest || Math.abs(highest) * 0.1 || 1;
    const scale = ticks(zero ? 0 : lowest - spread * 0.1, highest + spread * 0.04, height > 200 ? 4 : 3);
    const [low, high] = [scale[0], scale.at(-1)];
    const [from, to] = [points[0].t, points.at(-1).t];
    const inner = { right: width - MARGIN.right, bottom: height - MARGIN.bottom };
    this.#x = (t) => MARGIN.left + ((t - from) / (to - from)) * (inner.right - MARGIN.left);
    this.#y = (v) => inner.bottom - ((v - low) / (high - low)) * (inner.bottom - MARGIN.top);
    const [X, Y] = [this.#x, this.#y];

    const root = svg('svg', { viewBox: `0 0 ${width} ${height}`, 'aria-hidden': 'true' });
    for (const v of scale) {
      root.append(svg('line', { class: 'grid', x1: MARGIN.left, x2: inner.right, y1: Y(v), y2: Y(v) }));
      root.append(svg('text', { x: MARGIN.left - 9, y: Y(v) + 4, 'text-anchor': 'end' }, format(v, true)));
    }
    const time = timeTicks(from, to, inner.right - MARGIN.left);
    for (const t of time.out) {
      const anchor = X(t) < MARGIN.left + 24 ? 'start' : X(t) > inner.right - 24 ? 'end' : 'middle';
      root.append(svg('text', { x: X(t), y: height - 5, 'text-anchor': anchor }, timeOf(t, time.step < 60)));
    }

    for (const run of runsOf(points)) {
      const line = run.points.map((p) => `${X(p.t).toFixed(1)},${Y(p.v).toFixed(1)}`).join('L');
      const kind = run.hot ? ' hot' : '';
      const [a, b] = [X(run.points[0].t).toFixed(1), X(run.points.at(-1).t).toFixed(1)];
      // A filled area says "this much", which is only true if the scale starts at zero.
      if (zero) root.append(svg('path', { class: `area${kind}`, d: `M${a},${inner.bottom}L${line}L${b},${inner.bottom}Z` }));
      root.append(svg('path', { class: `curve${kind}`, d: `M${line}` }));
    }
    if (limit) {
      root.append(svg('line', { class: 'limit', x1: MARGIN.left, x2: inner.right, y1: Y(limit.value), y2: Y(limit.value) }));
      root.append(svg('text', { class: 'strong', x: MARGIN.left + 6, y: Y(limit.value) - 7 }, limit.text));
    }
    let free = -Infinity;
    for (const m of moments.filter((m) => m.t >= from && m.t <= to)) {
      const right = X(m.t) > inner.right - 170;
      root.append(svg('line', { class: 'moment', x1: X(m.t), x2: X(m.t), y1: 4, y2: inner.bottom }));
      // A label that would run into the one before it is left out. The tooltip and headline say it too.
      if (X(m.t) - (right ? 170 : 0) < free) continue;
      root.append(svg('text', { class: 'strong', x: X(m.t) + (right ? -7 : 7), y: 14, 'text-anchor': right ? 'end' : 'start' }, m.text));
      free = X(m.t) + (right ? 0 : 170);
    }

    const last = points.at(-1);
    const shown = points.find((p) => p.t === this.#hover) ?? last;
    if (shown !== last || this.#hover !== null) {
      root.append(svg('line', { class: 'cross', x1: X(shown.t), x2: X(shown.t), y1: MARGIN.top, y2: inner.bottom }));
    }
    root.append(svg('circle', { class: `dot${shown.hot ? ' hot' : ''}`, cx: X(shown.t), cy: Y(shown.v), r: 5 }));
    this.#host.append(root);
    this.#host.setAttribute(
      'aria-label',
      `${name}: ${format(shown.v)} at ${timeOf(shown.t)}.${limit ? ` ${limit.text}.` : ''} Use the arrow keys to look back.`,
    );

    this.#tip.hidden = this.#hover === null;
    if (this.#hover !== null) {
      const value = Object.assign(document.createElement('b'), { textContent: format(shown.v) });
      this.#tip.replaceChildren(value, document.createElement('br'), timeOf(shown.t));
      if (shown.note) this.#tip.append(document.createElement('br'), shown.note);
      this.#host.append(this.#tip);
      const w = this.#tip.offsetWidth;
      const x = X(shown.t) + 14 + w > width ? X(shown.t) - 14 - w : X(shown.t) + 14;
      this.#tip.style.left = `${Math.max(0, x)}px`;
      this.#tip.style.top = `${MARGIN.top}px`;
    }
  }
}

// Splits the line where the alarm starts or ends, and where there was no traffic.
function runsOf(points) {
  const runs = [];
  let before = null;
  for (const p of points) {
    const gap = before && p.t - before.t > GAP_SECONDS;
    if (!before || gap || Boolean(p.hot) !== Boolean(before.hot)) {
      if (before && !gap) runs.at(-1).points.push(p);
      runs.push({ hot: Boolean(p.hot), points: [p] });
    } else {
      runs.at(-1).points.push(p);
    }
    before = p;
  }
  return runs;
}
