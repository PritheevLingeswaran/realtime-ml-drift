// Live edits of English Wikipedia without a server. The page reads the list of recent changes, which is small, and
// makes the same fields as `for_page` in scripts/publish_live_wikipedia.py makes from the large streams.

import { load, LivePage } from './page.js';
import { near, Scorer } from './score.js';

const API = 'https://en.wikipedia.org/w/api.php';
// What an editor did in the last hour is a part of the score, so the page reads that much when it is opened.
// Only the end of it is scored, because the hour before has to be known.
const READ_S = 3600;
const SCORE_S = 900;
const CONFIRM_EVERY_S = 120;
const CONFIRM_FOR_S = 6 * 3600;
const UNDONE = 'mw-reverted';

/* ---------- Edits ---------- */

const split = (list, n) => Array.from({ length: Math.ceil(list.length / n) }, (_, i) => list.slice(i * n, (i + 1) * n));

// Accounts are public, but there is no need to show who is behind a flagged edit.
export async function codeOf(name) {
  const hash = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(name || 'hidden'));
  return `editor ${[...new Uint8Array(hash)].slice(0, 4).map((b) => b.toString(16).padStart(2, '0')).join('')}`;
}

// People without an account get a temporary one, with a name such as "~2026-66971-83".
const isTemporary = (change) => !change.userid || /^~\d{4}-/.test(change.user ?? '');

export function toFields(change, account, packed) {
  const temporary = isTemporary(change);
  const ts = Date.parse(change.timestamp) / 1000;
  const comment = (change.comment ?? '').trim();
  const written = comment.split('*/').at(-1).trim(); // "/* History */ fixed a date"
  const grown = change.newlen - change.oldlen;
  const registered = account?.registration ? near(Math.max(0, (ts - Date.parse(account.registration) / 1000) / 86400), 2) : 7300;
  const undoes = change.tags.some((t) => packed.undoing.includes(t));
  return {
    added: Math.max(0, grown), removed: Math.max(0, -grown), page_size: change.oldlen,
    edits_before: temporary ? 0 : account?.editcount ?? 0, account_age: temporary ? 0 : registered,
    editor_type: temporary ? 'temporary' : 'registered',
    summary: written ? 'written' : comment ? 'section only' : 'none',
    kind: undoes ? 'undoes an edit' : change.minor ? 'minor change' : 'change',
    warning: packed.warnings.find(([tag]) => change.tags.includes(tag))?.[1] ?? 'none',
    page: String(change.pageid),
  };
}

/* ---------- Scoring one edit after another ---------- */

// As in window_store.py: everything about an editor comes from the edits of the last hour before this one.
export class WikipediaEngine extends Scorer {
  constructor(packed) {
    super(packed);
    this.followed = packed.numbers.filter((n) => packed.model.numeric.includes(`${n}_sum`));
    this.most = packed.max_events_per_entity;
    this.editors = new Map();
    this.done = new Set();
  }

  get tracked() {
    return this.editors.size;
  }

  // edit: { event_id, ts, entity_id, fields }. With `only` it is remembered, but not scored.
  score(edit) {
    if (this.done.has(edit.event_id)) return null;
    this.done.add(edit.event_id);
    const { ts, fields } = edit;
    const all = this.editors.get(edit.entity_id) ?? [];
    all.push(edit);
    if (all.length > this.most) all.shift();
    while (all[0].ts < ts - this.windowSeconds) all.shift();
    this.editors.set(edit.entity_id, all);
    if (edit.only) return null;
    const before = all.slice(0, -1);
    const n = before.length;
    const row = { ...fields, count: n, unique_page: new Set(before.map((e) => e.fields.page)).size };
    delete row.page;
    for (const name of this.followed) {
      const [sum, squares] = before.reduce(([a, b], e) => [a + e.fields[name], b + e.fields[name] ** 2], [0, 0]);
      row[`${name}_sum`] = sum;
      row[`${name}_mean`] = n ? sum / n : 0;
      row[`${name}_std`] = n ? Math.sqrt(Math.max(0, n * squares - sum * sum)) / n : 0;
    }
    row.time_since_last = n ? Math.min(this.windowSeconds, Math.max(0, ts - before[n - 1].ts)) : this.windowSeconds;
    row.rate_per_min = n ? (n / Math.max(1, ts - before[0].ts)) * 60 : 0;
    return this.finish({ event_id: edit.event_id, ts, entity_id: edit.entity_id }, row);
  }

  // Editors who did nothing for an hour do not matter any more.
  forget(now) {
    for (const [editor, edits] of this.editors) if (edits.at(-1).ts < now - this.windowSeconds) this.editors.delete(editor);
  }
}

/* ---------- The page ---------- */

async function ask(question) {
  const url = `${API}?${new URLSearchParams({ action: 'query', format: 'json', formatversion: 2, origin: '*', ...question })}`;
  let answer;
  try {
    answer = await load(url);
  } catch (error) {
    if (error.status !== 429 || error.wait > 10) throw error;
    // Wikipedia asks for a pause. One more try, and then the page does without.
    await new Promise((resolve) => setTimeout(resolve, 1000 * Math.max(2, error.wait)));
    answer = await load(url);
  }
  const found = await answer.json();
  if (found.error) throw new Error(found.error.code);
  return found;
}

// Newest first. One answer has 500 edits, about eight minutes.
async function changesSince(since) {
  const changes = [];
  let more = {};
  for (let i = 0; i < 12 && more; i += 1) {
    const answer = await ask({
      list: 'recentchanges', rcnamespace: 0, rctype: 'edit', rcshow: '!bot', rclimit: 500, rcend: new Date(since * 1000).toISOString(),
      rcprop: 'ids|sizes|flags|tags|timestamp|user|userid|comment', ...more,
    });
    changes.push(...answer.query.recentchanges);
    more = answer.continue;
  }
  return changes;
}

export class LiveWikipedia extends LivePage {
  static file = 'live-data-wikipedia/wikipedia.json';
  static tooOld = 24 * 3600;
  static renewAfter = 4 * 3600; // A new model is made every three hours at best.

  constructor(packed) {
    super(packed);
    this.engine = new WikipediaEngine(packed);
    this.accounts = new Map();
    this.confirmedAt = 0;
    this.about = `This is live. Your browser reads the recent changes of English Wikipedia about once a minute and scores them itself. The model learned at ${this.madeAt} from edits which other editors undid. A flagged edit needs a look. That does not mean that it is wrong.`;
  }

  async #edits(changes, now, scoreSince) {
    const scored = (c) => Date.parse(c.timestamp) / 1000 >= scoreSince;
    const names = [...new Set(changes.filter((c) => scored(c) && !isTemporary(c)).map((c) => c.user))].filter((n) => !this.accounts.has(n));
    for (const some of split(names, 50)) {
      const { query } = await ask({ list: 'users', ususers: some.join('|'), usprop: 'editcount|registration' });
      for (const user of query.users) this.accounts.set(user.name, user);
    }
    const edits = await Promise.all(changes.map(async (c) => ({
      event_id: String(c.revid), ts: Date.parse(c.timestamp) / 1000, entity_id: await codeOf(c.user),
      fields: toFields(c, this.accounts.get(c.user), this.packed), only: !scored(c), undone: c.tags.includes(UNDONE),
    })));
    return edits.sort((a, b) => a.ts - b.ts || a.event_id - b.event_id);
  }

  async catchUp(now) {
    const edits = await this.#edits(await changesSince(now - READ_S), now, now - SCORE_S);
    this.replay(edits, now - SCORE_S, now);
    this.lastSeen = edits.at(-1)?.ts ?? now;
    await this.#undone(now).catch(() => {});
  }

  async fetch(now) {
    // A bit more than what is new, because some edits show up late.
    const changes = await changesSince(Math.max(now - READ_S, this.lastSeen - 60));
    const waiting = new Set(this.waiting.map((e) => e.event_id));
    const fresh = changes.filter((c) => !this.engine.done.has(String(c.revid)) && !waiting.has(String(c.revid)));
    const edits = await this.#edits(fresh, now, 0);
    this.queue([...this.waiting, ...edits]);
    this.lastSeen = Math.max(this.lastSeen, ...edits.map((e) => e.ts));
    this.engine.forget(now);
    if (now - this.confirmedAt > CONFIRM_EVERY_S) await this.#undone(now);
  }

  // Which of the flagged edits have been undone by now?
  async #undone(now) {
    this.confirmedAt = now;
    const open = this.found.filter((a) => a.confirmed === null && a.ts > now - CONFIRM_FOR_S).slice(-50);
    if (!open.length) return;
    const { query } = await ask({ prop: 'revisions', revids: open.map((a) => a.event_id).join('|'), rvprop: 'ids|tags' });
    const undone = new Set((query.pages ?? []).flatMap((p) => p.revisions ?? []).filter((r) => r.tags.includes(UNDONE)).map((r) => String(r.revid)));
    for (const a of open) if (undone.has(a.event_id)) a.confirmed = true;
  }
}
