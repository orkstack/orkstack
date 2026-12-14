// Twin of the site half of TestWebhookEvents_DocsTablesCoverKnownEvents
// (internal/docscheck/webhook_events_test.go): the site how-to's events table
// names every event the reference doc's tables name. The Go test holds
// that table equal to webhooks.KnownEvents, so the site is held to the code
// transitively; the site may name more (a superset), as the Go test allows.
// Contract with the producer: every table row (first column `EVENT`) of the
// whole of docs/WEBHOOKS.md, as the Go test reads it.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { ork, site } from './helpers/roots.mjs';

const SITE_PAGE = 'content/how-to/webhooks.md';
const ROW = /^\| `([A-Z_]+)` \|/gm;

/** The events named in the first column of every table row of text. */
export function tableEvents(text) {
	return [...text.matchAll(ROW)].map((m) => m[1]);
}

export const missing = (want, have) => [...new Set(want)].filter((e) => !have.includes(e)).sort();

test("the site's events table covers every event docs/WEBHOOKS.md names", () => {
	const want = tableEvents(ork('docs/WEBHOOKS.md'));
	assert.ok(want.length >= 10, `docs/WEBHOOKS.md's table rows yielded ${want.length} events: the row shape has drifted`);
	const have = tableEvents(site(SITE_PAGE));
	assert.deepEqual(missing(want, have), [], `${SITE_PAGE} has no events-table row for these`);
});

test('bites on planted text', () => {
	const table = '| Event | When |\n|---|---|\n| `RUN_STARTED` | x |\n| `RUN_FAILED` | y |\n';
	assert.deepEqual(tableEvents(table), ['RUN_STARTED', 'RUN_FAILED']);
	assert.deepEqual(missing(['RUN_STARTED', 'RUN_FAILED'], tableEvents(table)), []);
	assert.deepEqual(missing(['RUN_STARTED', 'RUN_FAILED', 'RUN_PAUSED'], tableEvents(table)), ['RUN_PAUSED']);
	// a superset passes; a lower-case or prose mention is no row
	assert.deepEqual(missing(['RUN_STARTED'], tableEvents(`${table}| \`EXTRA\` | z |\n`)), []);
	assert.deepEqual(missing(['RUN_FAILED'], tableEvents('RUN_FAILED is sent\n| `run_failed` | x |\n')), ['RUN_FAILED']);
});
