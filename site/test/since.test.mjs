// `since: vX.Y.Z`: a page whose release is newer than the pinned one is hidden
// (not built, not in the sidebar, not cited); with no pin every page shows.
// The version compare is numeric. Pure pieces are tested on planted values,
// the sync is run for real on planted trees.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { parseSemver, compareSemver, isHidden, withoutHidden } from '../site.config.mjs';
import { uncitedDocs } from '../scripts/citations.mjs';
import { sync, basic, page, plant, BLOB } from './helpers/sync-fixture.mjs';

const SHA = 'b'.repeat(40);
const PIN = { ORKSTACK_REF: 'v0.4.0', ORKSTACK_SHA: SHA };
const hiddenRoutes = (t) => JSON.parse(readFileSync(path.join(t.site, 'src/styles/generated/hidden-routes.json'), 'utf8'));

// ------------------------------------------------------------ semver

test('parseSemver reads vX.Y.Z as numbers and nothing else', () => {
	assert.deepEqual(parseSemver('v0.10.2'), [0, 10, 2]);
	for (const bad of ['0.4.0', 'v1.2', 'v1.2.3.4', 'v1.2.3-rc1', 'main', '', 'v1.2.x', undefined, 4]) assert.equal(parseSemver(bad), null, String(bad));
});

test('compareSemver is numeric: v0.10.0 is after v0.9.0 and v1.0.0 after v0.99.99, which a string compare gets wrong', () => {
	assert.ok('v0.10.0' < 'v0.9.0', 'the string order is the wrong one');
	assert.ok(compareSemver('v0.10.0', 'v0.9.0') > 0);
	assert.ok(compareSemver('v0.9.0', 'v0.10.0') < 0);
	assert.ok(compareSemver('v1.0.0', 'v0.99.99') > 0);
	assert.ok(compareSemver('v0.4.10', 'v0.4.9') > 0);
	assert.equal(compareSemver('v0.4.0', 'v0.4.0'), 0);
	assert.throws(() => compareSemver('v0.4', 'v0.4.0'), /not a vX\.Y\.Z tag/);
});

// ------------------------------------------------------------ isHidden

test('isHidden: newer than the pin hides; equal, older and unpinned show', () => {
	assert.equal(isHidden('v0.5.0', 'v0.4.0'), true);
	assert.equal(isHidden('v0.10.0', 'v0.9.0'), true);
	assert.equal(isHidden('v0.4.0', 'v0.4.0'), false);
	assert.equal(isHidden('v0.3.9', 'v0.4.0'), false);
	assert.equal(isHidden('v9.0.0', undefined), false, 'the next build shows every page');
	assert.equal(isHidden('v9.0.0', ''), false);
	assert.equal(isHidden(undefined, 'v0.4.0'), false, 'a page with no since always shows');
});

test('isHidden refuses a since that is not a tag, pinned or not', () => {
	for (const bad of ['next', 'v0.5', '0.5.0', 5, 'v0.5.0-rc1', '', null]) {
		assert.throws(() => isHidden(bad, 'v0.4.0'), /since must be a vX\.Y\.Z tag/, String(bad));
		assert.throws(() => isHidden(bad, undefined), /since must be a vX\.Y\.Z tag/, String(bad));
	}
});

// ------------------------------------------------------------ withoutHidden

test('withoutHidden drops the page, its alias, its featured card and an emptied group, and changes nothing else', () => {
	const manifest = {
		groups: [
			{ label: 'One', featured: ['x/a', 'x/b', 'x/c'], pages: [{ route: 'x/a', aliases: ['old-a'] }, { route: 'x/b', aliases: ['old-b'] }, { route: 'x/c' }] },
			{ label: 'Two', featured: ['y/d'], pages: [{ route: 'y/d' }] },
		],
	};
	const copy = JSON.parse(JSON.stringify(manifest));
	const out = withoutHidden(manifest, new Set(['x/b', 'y/d']));
	assert.deepEqual(manifest, copy, 'the manifest is not mutated');
	assert.deepEqual(out.groups.map((g) => g.label), ['One']);
	assert.deepEqual(out.groups[0].pages.map((p) => p.route), ['x/a', 'x/c']);
	assert.deepEqual(out.groups[0].featured, ['x/a', 'x/c']);
	assert.deepEqual(withoutHidden(manifest, new Set()).groups, manifest.groups);
});

test('withoutHidden reaches pages nested in a page group', () => {
	const m = { groups: [{ label: 'G', pages: [{ route: 'g', pages: [{ route: 'g/a' }, { route: 'g/b' }] }] }] };
	assert.deepEqual(withoutHidden(m, new Set(['g/b'])).groups[0].pages[0].pages.map((p) => p.route), ['g/a']);
});

// ------------------------------------------------------------ the sync, for real

const newer = '---\nsince: v0.5.0\n---\n\n';

test('pinned older than since: the page is not built, the others are, and the hidden route is recorded', () => {
	const t = basic({ b: { front: newer } });
	const r = sync(t, PIN);
	assert.equal(r.status, 0, r.stderr);
	assert.equal(r.out('docs/b'), null);
	assert.ok(r.out('docs/a') && r.out('docs/c'));
	assert.deepEqual(hiddenRoutes(t), ['docs/b']);
	assert.match(r.stdout, /3 pages/);
});

test('pinned at or past since: the page is built, with no front matter of its own left in it', () => {
	for (const ref of ['v0.5.0', 'v0.10.0']) {
		const t = basic({ b: { front: newer } });
		const r = sync(t, { ORKSTACK_REF: ref });
		assert.equal(r.status, 0, r.stderr);
		const b = r.out('docs/b');
		assert.ok(b, ref);
		assert.doesNotMatch(b, /since:/, ref);
		assert.deepEqual(hiddenRoutes(t), [], ref);
	}
});

test('v0.9.0 pinned is older than since v0.10.0: hidden (numeric compare in the sync too)', () => {
	const t = basic({ b: { front: '---\nsince: v0.10.0\n---\n\n' } });
	const r = sync(t, { ORKSTACK_REF: 'v0.9.0' });
	assert.equal(r.status, 0, r.stderr);
	assert.equal(r.out('docs/b'), null);
});

test('no pin (the next build): every page shows, since or not', () => {
	const t = basic({ b: { front: newer } });
	const r = sync(t);
	assert.equal(r.status, 0, r.stderr);
	assert.ok(r.out('docs/b'));
	assert.doesNotMatch(r.out('docs/b'), /since:/);
	assert.deepEqual(hiddenRoutes(t), []);
});

test('since in the manifest hides a page the same way', () => {
	const t = basic({ b: { manifest: { since: 'v0.5.0' } } });
	const r = sync(t, PIN);
	assert.equal(r.status, 0, r.stderr);
	assert.equal(r.out('docs/b'), null);
	assert.deepEqual(hiddenRoutes(t), ['docs/b']);
});

test('a since that is not a tag fails the build, in front matter and in the manifest', () => {
	for (const t of [
		basic({ b: { front: '---\nsince: next\n---\n\n' } }),
		basic({ b: { front: '---\nsince:\n---\n\n' } }),
		basic({ b: { front: "---\nsince: ''\n---\n\n" } }),
		basic({ b: { manifest: { since: '0.5.0' } } }),
		basic({ b: { manifest: { since: null } } }),
		basic({ b: { manifest: { since: '' } } }),
	]) {
		const r = sync(t, PIN);
		assert.notEqual(r.status, 0);
		assert.match(r.stderr, /docs\/b/);
		assert.match(r.stderr, /since must be a vX\.Y\.Z tag/);
	}
});

test('a hidden page is not cited: its dead citation and missing See also do not fail the pinned build, and do fail the shown one', () => {
	const broken = `${newer}# Page B\n\nNo See also here, and ${BLOB}/docs/FUTURE.md#nope.\n`;
	const hidden = sync(basic({ b: { text: broken } }), PIN);
	assert.equal(hidden.status, 0, hidden.stderr);
	const shown = sync(basic({ b: { text: broken } }));
	assert.notEqual(shown.status, 0);
	assert.match(shown.stderr, /site\/content\/b\.md has no "## See also"/);
});

test('sole citer: a doc cited only by a hidden page does not fail the every-doc-is-cited rule', () => {
	const docs = { 'NEWDOC.md': '# New\n\n## Only here\n' };
	const t = basic({ docs, b: { text: page('Page B', 'Newer.', ['docs/DEPLOY.md', 'docs/NEWDOC.md'], newer) } });
	const r = sync(t, PIN);
	assert.equal(r.status, 0, r.stderr);
	assert.equal(r.out('docs/b'), null);
});

test('control: a doc nobody cites still fails, hidden pages or not, pinned or not', () => {
	for (const env of [PIN, {}]) {
		const t = basic({ docs: { 'ORPHAN.md': '# Orphan\n' }, b: { front: newer } });
		const r = sync(t, env);
		assert.notEqual(r.status, 0);
		assert.match(r.stderr, /docs\/ORPHAN\.md is cited by no page/);
	}
});

test('a doc whose only page is hidden (a ported page) is not reported either', () => {
	const t = plant({
		docs: { 'PORTED.md': '# Ported\n\nBody.\n' },
		content: { 'a.md': page('A', 'x'), 'c.md': page('C', 'x') },
		pages: [
			{ route: 'docs/a', title: 'A', description: 'a', file: 'a.md' },
			{ route: 'docs/c', title: 'C', description: 'c', file: 'c.md' },
			{ route: 'docs/ported', title: 'Ported', description: 'p', parts: [{ source: 'docs/PORTED.md' }], since: 'v0.5.0' },
		],
		featured: ['docs/a', 'docs/c'],
	});
	const pinned = sync(t, PIN);
	assert.equal(pinned.status, 0, pinned.stderr);
	assert.equal(pinned.out('docs/ported'), null);
	assert.ok(sync(t).out('docs/ported'));
});

test('a hidden page among the featured pages: its card entry goes, the others stay, and the group still needs three in the manifest', () => {
	const t = basic({ b: { front: newer } });
	const r = sync(t, PIN);
	assert.equal(r.status, 0, r.stderr);
	const home = r.out('docs');
	assert.match(home, /docs\/a\//);
	assert.match(home, /docs\/c\//);
	assert.doesNotMatch(home, /docs\/b\//);
	const two = basic({ b: { front: newer } });
	const m = path.join(two.site, 'docs.manifest.json');
	writeFileSync(m, readFileSync(m, 'utf8').replace('"docs/b",\n\t\t\t\t"docs/c"', '"docs/c"'));
	const r2 = sync(two, PIN);
	assert.notEqual(r2.status, 0);
	assert.match(r2.stderr, /three featured pages/);
});

test('every page of the content tree must still be listed in the manifest, hidden or not', () => {
	const t = basic({ b: { front: newer } });
	writeFileSync(path.join(t.site, 'content', 'stray.md'), '# Stray\n');
	const r = sync(t, PIN);
	assert.notEqual(r.status, 0);
	assert.match(r.stderr, /site\/content\/stray\.md is not a page of docs\.manifest\.json/);
});

test('uncitedDocs ignores a non-markdown entry and takes the exempt set as cited', () => {
	assert.deepEqual(uncitedDocs(new Set(['docs/A.md']), ['docs/A.md', 'docs/B.md', 'docs/images']), ['docs/B.md']);
});
