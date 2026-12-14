// The site's examples page, held to examples/README.md. JavaScript twin of the
// site halves of internal/dsl/examples_test.go (TestExamples_AskNothingOfAReader):
// this repository's Go tests hold examples/README.md equal to the compiled
// examples, so a page equal to the README is equal to them, transitively.
//   - the needs column: every example has a row on both pages, with the same
//     words, and neither page has a row the other lacks (both directions);
//   - a composing example's two `orkctl orkflow create` commands appear on the
//     page; the composing set and the "run through" set are read from the
//     README's needs column, not named here;
//   - the pages that teach building an image link the custom-image recipe.
// Reads only through test/helpers/roots.mjs. A missing input fails.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { ork, site } from './helpers/roots.mjs';

const ROW = /^\| \[([a-z0-9-]+)\]\([^)]*\) \|.*\| ([^|]+) \|$/;

/** A table's last column, keyed by the name its first column links (as the Go needsColumn). */
export function needsColumn(doc) {
	const cells = new Map();
	for (const line of doc.split('\n')) {
		const m = ROW.exec(line);
		if (m) cells.set(m[1], m[2]);
	}
	return cells;
}

/** composing: name -> block ("`block` created first"); parents: block -> name ("run through `name`"). */
export function composition(readmeNeeds) {
	const composing = new Map();
	const parents = new Map();
	for (const [name, cell] of readmeNeeds) {
		for (const part of cell.split('; ')) {
			let m = /^`([a-z0-9-]+)` created first$/.exec(part);
			if (m) composing.set(name, m[1]);
			m = /^run through `([a-z0-9-]+)`$/.exec(part);
			if (m) parents.set(name, m[1]);
		}
	}
	return { composing, parents };
}

/** Every problem of a page's needs column against the README's. */
export function needsProblems(pageName, readmeNeeds, pageNeeds) {
	const bad = [];
	for (const [name, want] of readmeNeeds) {
		if (!pageNeeds.has(name)) bad.push(`${pageName} has no row for ${name}`);
		else if (pageNeeds.get(name) !== want) bad.push(`${pageName} says ${name} needs ${JSON.stringify(pageNeeds.get(name))}, want ${JSON.stringify(want)}`);
	}
	for (const name of pageNeeds.keys()) {
		if (!readmeNeeds.has(name)) bad.push(`${pageName} has a row for ${name}, which examples/README.md does not list`);
	}
	return bad;
}

/** The commands a composing example's page must state. */
export function commandProblems(pageName, page, composing) {
	const bad = [];
	for (const [name, block] of composing) {
		for (const command of [`orkctl orkflow create examples/${block}.ork.yaml`, `orkctl orkflow create examples/${name}.ork.yaml`]) {
			if (!page.includes(command)) bad.push(`${pageName} does not state ${JSON.stringify(command)}`);
		}
	}
	return bad;
}

/** The composing set and the run-through set must agree: each block run through P is composed by P. */
export function compositionProblems({ composing, parents }) {
	const bad = [];
	for (const [block, parent] of parents) {
		if (composing.get(parent) !== block) bad.push(`${parent} is named as the example that runs ${block}, but it composes ${JSON.stringify(composing.get(parent))}`);
	}
	return bad;
}

export const RECIPE = 'custom-image/custom-image.ork.yaml';
export function recipeProblems(docs) {
	const bad = [];
	for (const [name, text] of docs) {
		if (!text.includes(RECIPE)) bad.push(`${name} teaches building an image and does not link the recipe`);
	}
	return bad;
}

const PAGE = 'site/content/examples.md';
const readme = () => ork('examples/README.md');
const page = () => site('content/examples.md');

test('the examples page states each example\'s needs in the README\'s words, with no row either lacks', () => {
	const r = needsColumn(readme());
	const s = needsColumn(page());
	// empty-scan guards: a changed row shape must not pass with nothing read
	assert.ok(r.size >= 30, `examples/README.md: ${r.size} needs rows read, want at least 30 (the row shape has drifted)`);
	assert.ok(s.size >= 30, `${PAGE}: ${s.size} needs rows read, want at least 30 (the row shape has drifted)`);
	assert.deepEqual(needsProblems(PAGE, r, s), []);
});

test('a composing example\'s commands are stated on the page and in the README', () => {
	const r = needsColumn(readme());
	const comp = composition(r);
	assert.ok(comp.composing.size >= 3, `${comp.composing.size} composing examples found in the README's needs column, want at least 3`);
	assert.ok(comp.parents.size >= 1, 'no example is marked "run through" a parent');
	assert.deepEqual(compositionProblems(comp), []);
	assert.deepEqual(commandProblems(PAGE, page(), comp.composing), []);
	assert.deepEqual(commandProblems('examples/README.md', readme(), comp.composing), []);
});

test('every page that teaches building an image links the custom-image recipe', () => {
	const docs = [
		[PAGE, page()],
		['site/content/how-to/build-an-activity-image.md', site('content/how-to/build-an-activity-image.md')],
		['site/content/tutorials/first-activity.md', site('content/tutorials/first-activity.md')],
		['examples/README.md', readme()],
		['examples/custom-image/README.md', ork('examples/custom-image/README.md')],
	];
	assert.deepEqual(recipeProblems(docs), []);
});

// ---- the checks bite: planted text -----------------------------------------

const README_ROWS = [
	'| name | what | uses | needs |',
	'| [a](a.ork.yaml) | does a | `json` | `blk` created first |',
	'| [blk](blk.ork.yaml) | a block | `json` | run through `a` |',
	'| [c](c.ork.yaml) | does c | `json` | nothing |',
	'| [custom-image/](custom-image/) | not a row | x | Docker |',
].join('\n');
const PAGE_ROWS = [
	'| [a](/docs/a/) | does a | `blk` created first |',
	'| [blk](/docs/blk/) | a block | run through `a` |',
	'| [c](/docs/c/) | does c | nothing |',
].join('\n');

test('planted: the needs column reader takes linked rows only, last column', () => {
	const m = needsColumn(README_ROWS);
	assert.deepEqual([...m.keys()], ['a', 'blk', 'c']);
	assert.equal(m.get('a'), '`blk` created first');
});

test('planted: equal columns pass', () => {
	assert.deepEqual(needsProblems('p', needsColumn(README_ROWS), needsColumn(PAGE_ROWS)), []);
});

test('planted: a changed cell, a missing row and an extra row are each refused', () => {
	const r = needsColumn(README_ROWS);
	assert.match(needsProblems('p', r, needsColumn(PAGE_ROWS.replace('nothing', 'a token'))).join('\n'), /c needs "a token", want "nothing"/);
	assert.match(needsProblems('p', r, needsColumn(PAGE_ROWS.split('\n').slice(0, 2).join('\n'))).join('\n'), /no row for c/);
	assert.match(needsProblems('p', r, needsColumn(PAGE_ROWS + '\n| [d](/docs/d/) | new | nothing |')).join('\n'), /row for d, which examples\/README\.md does not list/);
});

test('planted: composition is read from the cells, and a block run through a non-composer is refused', () => {
	const comp = composition(needsColumn(README_ROWS));
	assert.deepEqual([...comp.composing], [['a', 'blk']]);
	assert.deepEqual([...comp.parents], [['blk', 'a']]);
	assert.deepEqual(compositionProblems(comp), []);
	const bad = composition(needsColumn(README_ROWS.replace('`blk` created first', 'nothing')));
	assert.match(compositionProblems(bad).join('\n'), /a is named as the example that runs blk/);
});

test('planted: a page without a composing command is refused', () => {
	const composing = new Map([['a', 'blk']]);
	const ok = 'orkctl orkflow create examples/blk.ork.yaml\norkctl orkflow create examples/a.ork.yaml\n';
	assert.deepEqual(commandProblems('p', ok, composing), []);
	assert.match(commandProblems('p', ok.replace('blk.ork', 'other.ork'), composing).join('\n'), /examples\/blk\.ork\.yaml/);
	assert.match(commandProblems('p', 'nothing', composing).join('\n'), /examples\/a\.ork\.yaml/);
});

test('planted: a page that does not link the recipe is refused', () => {
	assert.deepEqual(recipeProblems([['p', `see ${RECIPE}`]]), []);
	assert.match(recipeProblems([['p', 'see custom-image']]).join('\n'), /p teaches building an image/);
});
