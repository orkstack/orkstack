// Twin of the README media check (internal/docscheck/readme_media_test.go),
// extended to docs/GETTING_STARTED.md. The README and the getting-started
// guide show diagrams and recordings as <picture> elements, so GitHub serves
// the light or the dark file by the reader's colour scheme. A picture's source
// is either a path in the checkout (docs/images/..., before the media move) or
// a Pages URL under https://orkstack.github.io/media/readme/ (after it), which
// is the file of the same name under site/public/media/readme/. What every
// reader downloads stays small: a diagram is at most 64 KiB, an animation
// 3 MiB, all of one document's together 10 MiB. Read by the site repository's tests.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { statSync } from 'node:fs';
import path from 'node:path';
import { ork, orkstackRoot, siteRoot } from './helpers/roots.mjs';
import { assertNoSymlink } from '../scripts/roots.mjs';

export const PAGES_PREFIX = 'https://orkstack.github.io/media/readme/';
const MEDIA_EXT = ['.svg', '.gif', '.webp'];
const SVG_MAX = 64 << 10;
const ANIMATION_MAX = 3 << 20;
const TOTAL_MAX = 10 << 20;

const pictureRE = /<picture>([\s\S]*?)<\/picture>/g;
const darkSrcRE = /<source media="\(prefers-color-scheme: dark\)" srcset="([^"]+)">/;
const lightImgRE = /<img alt="([^"]+)" src="([^"]+)"/;

/** Each <picture>'s [light, dark, alt], plus the problems of malformed ones. */
export function pictures(doc) {
	const out = [];
	const problems = [];
	for (const m of doc.matchAll(pictureRE)) {
		const dark = darkSrcRE.exec(m[1]);
		const light = lightImgRE.exec(m[1]);
		if (!dark || !light) {
			problems.push(`a <picture> lacks a dark <source> or a light <img alt src>:\n${m[0]}`);
			continue;
		}
		out.push([light[2], dark[1], light[1]]);
	}
	return { pictures: out, problems };
}

/**
 * Where a picture's source lies, as [root, path under it]: a Pages URL under
 * the media prefix is the same-named file of site/public/media/readme/, a
 * relative path is read from the document's own directory. Anything else (an
 * other host, a path that leaves its root) throws.
 */
export function locate(ref, docRel) {
	if (ref.startsWith(PAGES_PREFIX)) {
		const name = ref.slice(PAGES_PREFIX.length);
		if (!/^[A-Za-z0-9][A-Za-z0-9._-]*$/.test(name)) throw new Error(`${ref} is not a file directly under ${PAGES_PREFIX}`);
		return [siteRoot, `public/media/readme/${name}`];
	}
	if (/^[A-Za-z][A-Za-z0-9+.-]*:|^\/\//.test(ref)) throw new Error(`${ref} is remote and not under ${PAGES_PREFIX}`);
	if (ref.startsWith('/') || ref.includes('\\') || ref.includes('?') || ref.includes('#')) throw new Error(`${ref} is not a plain relative path`);
	const rel = path.posix.normalize(path.posix.join(path.posix.dirname(docRel), ref));
	if (rel === '..' || rel.startsWith('../')) throw new Error(`${ref} leaves the repository`);
	return [orkstackRoot, rel];
}

function statSize([root, rel]) {
	return statSync(assertNoSymlink(root, rel)).size;
}

/** The light/dark twin of a light file: -light. or -light-2x. becomes -dark. / -dark-2x. */
export const darkOf = (light) => light.replace(/-light(?=[-.])/, '-dark');

/**
 * Every problem a document's pictures have. sizeOf(ref) returns a file's size
 * or throws; mode 'readme' also holds alt text, mode 'guide' the webp rule.
 */
export function check(docRel, doc, { sizeOf, webpOnly = false }) {
	const { pictures: pics, problems } = pictures(doc);
	let total = 0;
	if (pics.length === 0) problems.push(`${docRel} has no <picture>`);
	for (const [light, dark, alt] of pics) {
		const want = darkOf(light);
		if (dark !== want || dark === light) problems.push(`the dark source of ${light} is ${dark}, want ${want}`);
		if (alt.length < 20) problems.push(`${light} has alt text ${JSON.stringify(alt)}: describe what it shows`);
		for (const f of [light, dark]) {
			let size;
			try {
				size = sizeOf(f, docRel);
			} catch (e) {
				problems.push(`${docRel} shows ${f}, which cannot be used: ${e.message}`);
				continue;
			}
			total += size;
			const limit = f.endsWith('.svg') ? SVG_MAX : ANIMATION_MAX;
			if (size > limit) problems.push(`${f} is ${size} bytes, over its ${limit}`);
			if (!MEDIA_EXT.some((e) => f.endsWith(e))) problems.push(`${f} is not one of ${MEDIA_EXT}`);
			if (webpOnly && !f.endsWith('.webp')) problems.push(`${f} is not .webp: the guide's pictures are webp`);
		}
	}
	if (total > TOTAL_MAX) problems.push(`${docRel}'s media are ${total} bytes in all, over ${TOTAL_MAX}`);
	return problems;
}

const realSize = (ref, docRel) => statSize(locate(ref, docRel));

for (const [doc, opts] of [
	['README.md', {}],
	['docs/GETTING_STARTED.md', { webpOnly: true }],
]) {
	test(`${doc}: every picture has a dark source, its files exist and fit the budget`, () => {
		const text = ork(doc);
		assert.ok(pictures(text).pictures.length > 0, `${doc} has no <picture>`);
		assert.deepEqual(check(doc, text, { sizeOf: realSize, ...opts }), []);
	});
}

test('the checks bite on planted pictures', () => {
	const pic = (light, dark, alt = 'A long enough description of the picture') =>
		`<picture>\n  <source media="(prefers-color-scheme: dark)" srcset="${dark}">\n  <img alt="${alt}" src="${light}">\n</picture>\n`;
	const sizes = (m) => (ref) => {
		if (!(ref in m)) throw new Error('does not exist');
		return m[ref];
	};
	const URL = (n) => `${PAGES_PREFIX}${n}`;
	const run = (doc, m, opts = {}) => check('README.md', doc, { sizeOf: sizes(m), ...opts });

	// Both forms pass.
	assert.deepEqual(run(pic('docs/images/a-light.svg', 'docs/images/a-dark.svg'), { 'docs/images/a-light.svg': 10, 'docs/images/a-dark.svg': 10 }), []);
	assert.deepEqual(run(pic(URL('a-light.webp'), URL('a-dark.webp')), { [URL('a-light.webp')]: 10, [URL('a-dark.webp')]: 10 }), []);
	assert.deepEqual(run(pic('x-light-2x.webp', 'x-dark-2x.webp'), { 'x-light-2x.webp': 1, 'x-dark-2x.webp': 1 }, { webpOnly: true }), []);

	const ok = { 'a-light.svg': 1, 'a-dark.svg': 1 };
	const bites = [
		['no picture', 'text', ok],
		['no dark source', '<picture>\n<img alt="A long enough description of the picture" src="a-light.svg">\n</picture>', ok],
		['wrong dark twin', pic('a-light.svg', 'b-dark.svg'), { ...ok, 'b-dark.svg': 1 }],
		['dark equals light', pic('a.svg', 'a.svg'), { 'a.svg': 1 }],
		['short alt', pic('a-light.svg', 'a-dark.svg', 'short'), ok],
		['missing file', pic('a-light.svg', 'a-dark.svg'), { 'a-light.svg': 1 }],
		['svg over 64 KiB', pic('a-light.svg', 'a-dark.svg'), { ...ok, 'a-light.svg': SVG_MAX + 1 }],
		['animation over 3 MiB', pic('a-light.gif', 'a-dark.gif'), { 'a-light.gif': ANIMATION_MAX + 1, 'a-dark.gif': 1 }],
		['unlisted extension', pic('a-light.png', 'a-dark.png'), { 'a-light.png': 1, 'a-dark.png': 1 }],
		['over 10 MiB together', pic('a-light.gif', 'a-dark.gif') + pic('b-light.gif', 'b-dark.gif') + pic('c-light.gif', 'c-dark.gif') + pic('d-light.gif', 'd-dark.gif'),
			Object.fromEntries(['a', 'b', 'c', 'd'].flatMap((n) => [[`${n}-light.gif`, 2800000], [`${n}-dark.gif`, 2800000]]))],
	];
	for (const [name, doc, m] of bites) assert.notDeepEqual(run(doc, m), [], `not refused: ${name}`);
	assert.notDeepEqual(run(pic('a-light.gif', 'a-dark.gif'), { 'a-light.gif': 1, 'a-dark.gif': 1 }, { webpOnly: true }), [], 'not refused: guide picture that is not webp');

	// The URL form: locate refuses what is not a file under the Pages prefix, and
	// maps one that is to the site's own media directory.
	assert.deepEqual(locate(URL('a-light.webp'), 'README.md'), [siteRoot, 'public/media/readme/a-light.webp']);
	assert.deepEqual(locate('docs/images/a.svg', 'README.md'), [orkstackRoot, 'docs/images/a.svg']);
	assert.deepEqual(locate('../site/public/media/a.webp', 'docs/GETTING_STARTED.md'), [orkstackRoot, 'site/public/media/a.webp']);
	for (const bad of [
		'https://example.com/media/readme/a.svg',
		'https://orkstack.github.io/media/other/a.svg',
		'https://orkstack.github.io/media/readme/sub/a.svg',
		'https://orkstack.github.io/media/readme/../a.svg',
		'http://orkstack.github.io/media/readme/a.svg',
		'//orkstack.github.io/media/readme/a.svg',
		'../../etc/passwd',
		'/etc/passwd',
	]) assert.throws(() => locate(bad, 'README.md'), undefined, `not refused: ${bad}`);
	assert.notDeepEqual(run(pic('https://example.com/a-light.svg', 'https://example.com/a-dark.svg'), {}), [], 'a remote picture is accepted');
	// A real stat of a missing file fails rather than skips.
	assert.throws(() => realSize('docs/images/does-not-exist.svg', 'README.md'));
});
