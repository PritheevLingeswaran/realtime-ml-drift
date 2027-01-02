// Live edits of English Wikipedia without a server. The page reads the list of recent changes, which is small, or
// else listens to the streams. From both it makes the same fields as `for_page` in scripts/publish_live_wikipedia.py makes from the large streams.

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
// Wikipedia limits how much one address may ask, and a whole office can have the same one. Then the page listens to
// the official streams instead. They have the edits of all Wikipedias, 1 to 3 MB per minute, so they are not the first choice.
const STREAMS = 'https://stream.wikimedia.org/v2/stream/mediawiki.page_change.v1,mediawiki.revision_tags_change.v1';
const STREAM_BACK_S = 360;
const TAGS_WITHIN_S = 20; // The tags of an edit arrive a bit later.
const SILENT_S = 60;
const ACCOUNTS_FOR_S = 3600; // New editors soon have more edits than when they were looked up.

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

// An edit in the stream as the list would describe it, and its account. Null for everything that the list leaves out.
export function fromStream(event) {
  const { page, performer = {}, revision, prior_state: before } = event;
  const size = before?.revision?.rev_size;
  if (event.wiki_id !== 'enwiki' || page.namespace_id !== 0 || event.page_change_kind !== 'edit' || performer.is_bot || performer.is_system) return null;
  if (size === undefined || revision.rev_size === undefined) return null;
  return {
    change: {
      revid: revision.rev_id, pageid: page.page_id, oldlen: size, newlen: revision.rev_size, timestamp: revision.rev_dt, tags: [],
      user: performer.user_text, userid: performer.is_temp ? 0 : performer.user_id, comment: revision.comment, minor: revision.is_minor_edit,
    },
    account: { editcount: performer.edit_count, registration: performer.registration_dt },
  };
}

export class EditStream {
  constructor(since) {
    this.edits = [];
    this.tags = new Map();
    this.heardAt = Date.now() / 1000;
    this.reached = { edits: 0, tags: 0 };
    // The browser connects again by itself, and goes on where it was.
    this.events = new EventSource(`${STREAMS}?since=${new Date(since * 1000).toISOString()}`);
    this.events.onmessage = ({ data }) => this.#hear(JSON.parse(data));
  }

  #hear(event) {
    this.heardAt = Date.now() / 1000;
    const areTags = event.meta.stream.includes('tags');
    this.reached[areTags ? 'tags' : 'edits'] = Date.parse(event.meta.dt) / 1000;
    if (event.wiki_id !== 'enwiki') return;
    if (areTags) {
      const id = event.revision.rev_id;
      this.tags.set(id, new Set([...this.tags.get(id) ?? [], ...(event.tags ?? []).map((t) => t.tag_name)]));
      if (this.tags.size > 20000) this.tags.delete(this.tags.keys().next().value);
      return;
    }
    const edit = fromStream(event);
    if (edit) this.edits.push(edit);
  }

  // Waits until everything up to now has arrived. The older tags all come before the first edit.
  async ready() {
    for (let i = 0; i < 60; i += 1) {
      const now = Date.now() / 1000;
      if (now - this.heardAt > SILENT_S) break;
      if (now - Math.min(this.reached.edits, this.reached.tags) < 15) return;
      await new Promise((resolve) => setTimeout(resolve, 500));
    }
    throw new Error('the stream is silent');
  }

  take(now) {
    const old = this.edits.filter(({ change }) => Date.parse(change.timestamp) / 1000 < now - TAGS_WITHIN_S);
    this.edits = this.edits.filter((e) => !old.includes(e));
    for (const { change } of old) change.tags = [...this.tags.get(change.revid) ?? []];
    return old;
  }

  wasUndone = (id) => this.tags.get(Number(id))?.has(UNDONE) ?? false;
  close = () => this.events.close();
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
  static from = 'Wikipedia';
  static renewAfter = 4 * 3600; // A new model is made every three hours at best.

  constructor(packed) {
    super(packed);
    this.engine = new WikipediaEngine(packed);
    this.accounts = new Map();
    this.confirmedAt = this.askAgainAt = this.lastSeen = this.accountsAt = 0;
    this.stream = null;
    this.about = `This is live. Your browser reads the recent changes of English Wikipedia about once a minute and scores them itself. The model learned ${this.madeAt} from edits which other editors undid. A flagged edit needs a look. That does not mean that it is wrong.`;
  }

  async #edits(changes, scoreSince) {
    const scored = (c) => Date.parse(c.timestamp) / 1000 >= scoreSince;
    const names = [...new Set(changes.filter((c) => scored(c) && !isTemporary(c)).map((c) => c.user))].filter((n) => !this.accounts.has(n));
    for (const some of split(names, 50)) {
      const { query } = await ask({ list: 'users', ususers: some.join('|'), usprop: 'editcount|registration' });
      for (const user of query.users) this.accounts.set(user.name, user);
    }
    const edits = await Promise.all(changes.map(async (c) => ({
      event_id: String(c.revid), ts: Date.parse(c.timestamp) / 1000, entity_id: await codeOf(c.user),
      fields: toFields(c, this.accounts.get(c.user), this.packed), only: !scored(c),
    })));
    return edits.sort((a, b) => a.ts - b.ts || a.event_id - b.event_id);
  }

  async #newest(now, since, scoreSince) {
    if (now - this.accountsAt > ACCOUNTS_FOR_S) {
      this.accounts.clear();
      this.accountsAt = now;
    }
    if (!this.stream && now >= this.askAgainAt) {
      try {
        return await this.#edits(await changesSince(since), scoreSince);
      } catch (error) {
        this.askAgainAt = now + Math.max(600, error.wait ?? 0);
      }
    }
    this.stream ??= new EditStream(Math.max(now - STREAM_BACK_S, this.lastSeen - 60));
    const { stream } = this; // The page can be paused while this waits.
    try {
      await stream.ready();
    } catch (error) {
      this.pause();
      this.askAgainAt = Math.min(this.askAgainAt, now + 120);
      throw error;
    }
    const heard = stream.take(now);
    for (const { change, account } of heard) this.accounts.set(change.user, account);
    return this.#edits(heard.map(({ change }) => change), 0);
  }

  pause() {
    this.stream?.close();
    this.stream = null;
  }

  async catchUp(now) {
    const edits = await this.#newest(now, now - READ_S, now - SCORE_S);
    this.replay(edits, now - SCORE_S, now);
    this.lastSeen = edits.at(-1)?.ts ?? now;
    await this.#undone(now).catch(() => {});
  }

  async fetch(now) {
    // A bit more than what is new, because some edits show up late.
    const edits = await this.#newest(now, Math.max(now - READ_S, this.lastSeen - 60), 0);
    const known = new Set([...this.engine.done, ...this.waiting.map((e) => e.event_id)]);
    const fresh = edits.filter((e) => !known.has(e.event_id));
    this.queue([...this.waiting, ...fresh]);
    this.lastSeen = Math.max(this.lastSeen, ...fresh.map((e) => e.ts));
    this.engine.forget(now);
    if (now - this.confirmedAt > CONFIRM_EVERY_S) await this.#undone(now).catch(() => {});
  }

  // Which of the flagged edits have been undone by now?
  async #undone(now) {
    this.confirmedAt = now;
    const open = this.found.filter((a) => a.confirmed === null && a.ts > now - CONFIRM_FOR_S).slice(-50);
    if (!open.length) return;
    if (this.stream) {
      for (const a of open) if (this.stream.wasUndone(a.event_id)) a.confirmed = true;
      return;
    }
    const { query } = await ask({ prop: 'revisions', revids: open.map((a) => a.event_id).join('|'), rvprop: 'ids|tags' });
    const undone = new Set((query.pages ?? []).flatMap((p) => p.revisions ?? []).filter((r) => r.tags.includes(UNDONE)).map((r) => String(r.revid)));
    for (const a of open) if (undone.has(a.event_id)) a.confirmed = true;
  }
}
