// Runs the code of the live pages outside of a browser, for tests/test_live_page.py.
import { readFileSync } from 'node:fs';

const [, , folder, page, input] = process.argv;
const given = JSON.parse(readFileSync(input, 'utf8'));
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
