// Runs the code of the live pages outside of a browser, for tests/test_live_page.py.
import { readFileSync } from 'node:fs';

const [, , folder, page, input] = process.argv;
const given = JSON.parse(readFileSync(input, 'utf8'));
if (page === 'connect') {
  globalThis.sessionStorage = { getItem: () => null };
  const { connect, LiveSource, PAGES } = await import(`${folder}/source.js`);
  PAGES.weather.open = async () => 'page';
  globalThis.fetch = async () => new Response('', { status: given.status, headers: { 'content-type': given.kind } });
  const opens = await connect().then((found) => (found instanceof LiveSource ? 'service' : found), () => 'asks again');
  console.log(JSON.stringify({ opens }));
  process.exit();
}
if (page === 'stream') {
  let source;
  globalThis.EventSource = class { constructor() { source = this; } close() {} };
  const { EditStream } = await import(`${folder}/live_wikipedia.js`);
  const stream = new EditStream(0);
  const waits = async () => Promise.race([stream.ready().then(() => false), new Promise((resolve) => setTimeout(() => resolve(true), 700))]);
  const answer = [];
  for (const events of [given.tags, given.edits]) {
    for (const event of events) source.onmessage({ data: JSON.stringify(event) });
    answer.push(await waits());
  }
  const [edit] = stream.take(Date.now() / 1000);
  console.log(JSON.stringify({ waits: answer, revision: edit.change.revid, tags: edit.change.tags, undone: stream.wasUndone(String(edit.change.revid)) }));
  process.exit();
}
let engine;
let events;
if (page === 'weather') {
  const { WeatherEngine, readingsBefore, readingsNow } = await import(`${folder}/live_weather.js`);
  engine = new WeatherEngine(given.packed, given.opened);
  events = [...readingsBefore(given.archive, engine.stations), ...readingsNow(given.newest)];
} else {
  const { WikipediaEngine, codeOf, fromStream, toFields } = await import(`${folder}/live_wikipedia.js`);
  engine = new WikipediaEngine(given.packed);
  events = [...given.before.map((e) => ({ ...e, only: true }))];
  const heard = (given.heard ?? []).map((e) => [fromStream(e.event), e.tags]).filter(([edit]) => edit).map(([edit, tags]) => ({ ...edit, change: { ...edit.change, tags } }));
  for (const { change, account } of [...given.changes, ...heard]) {
    const fields = toFields(change, account, given.packed);
    events.push({ event_id: String(change.revid), ts: Date.parse(change.timestamp) / 1000, entity_id: await codeOf(change.user), fields });
  }
}
const scored = events.map((e) => engine.score(e, given.now)).filter(Boolean);
console.log(JSON.stringify({ scored, processed: engine.processed, stations: engine.stations }));
