// Runs frontend/js/live.js outside of a browser, for tests/test_live_page.py.
import { readFileSync } from 'node:fs';

const [, , code, input] = process.argv;
const { Engine, readingsBefore, readingsNow } = await import(code);
const { packed, archive, newest, now } = JSON.parse(readFileSync(input, 'utf8'));
const engine = new Engine(packed);
const readings = [...readingsBefore(archive, engine.stations), ...readingsNow(newest)];
const scored = readings.map((r) => engine.score(r, now)).filter(Boolean);
console.log(JSON.stringify({ scored, processed: engine.processed, rate: engine.rate }));
