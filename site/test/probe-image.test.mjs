// Twin of internal/docscheck/probe_image_test.go. orker.profiles.probe_image
// is optional on a release Orker, which defaults to its own release image, and
// required only on one built from source. No sentence, list item or table row
// of the reference docs, the site or the examples may say it is required
// without naming that case. Read by the site repository's tests.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { ork, site, tracked, orkstackRoot, siteRoot } from './helpers/roots.mjs';

const required = /\brequired\b|\bmust be set\b|\bmandatory\b/i;
// A unit is one sentence, list item or table row: what one claim can span.
const units = /\.\s+|\n\s*\n|\n\s*(?:[-*|]|\d+\.)\s/;
const wanted = /\.(?:md|mdx|yaml)$/;

/** The units of text that call probe_image required without naming a source build. */
export function violations(text) {
	return text
		.split(units)
		.filter((u) => u.includes('probe_image') && required.test(u) && !u.includes('from source'));
}

function scan(root, read, ...dirs) {
	const files = tracked(root, ...dirs).filter((f) => wanted.test(f));
	assert.ok(files.length > 0, `no .md/.mdx/.yaml file found under ${dirs.join(', ')}`);
	let mentions = 0;
	for (const f of files) {
		const text = read(f);
		mentions += text.split(units).filter((u) => u.includes('probe_image')).length;
		for (const unit of violations(text)) {
			assert.fail(`${f} says probe_image is required without naming an Orker built from source:\n${unit}`);
		}
	}
	return mentions;
}

test('no doc says probe_image is required', () => {
	const docs = scan(orkstackRoot, ork, 'docs', 'examples');
	const content = scan(siteRoot, site, 'content');
	// The scan reads something that talks about probe_image, or it proves nothing.
	assert.ok(docs > 0, 'no unit of docs/ or examples/ mentions probe_image');
	assert.ok(content > 0, 'no unit of site/content mentions probe_image');
});

test('the check bites on planted text', () => {
	for (const bad of [
		'The probe_image setting is required.',
		'- `probe_image` must be set on every Orker\n- other',
		'| probe_image | Mandatory |\n',
		'Set it. REQUIRED: probe_image names the image.',
		'Intro.\n\nprobe_image is required on an Orker built from source. Also probe_image is required elsewhere.',
	]) {
		assert.ok(violations(bad).length > 0, `not refused: ${JSON.stringify(bad)}`);
	}
	for (const ok of [
		'probe_image is required on an Orker built from source.',
		'probe_image is optional. Another setting is required.',
		'The setting is required.\n\nprobe_image is optional.',
		'- probe_image: optional\n- image: required',
		'no mention at all, required or not.',
	]) {
		assert.deepEqual(violations(ok), [], `refused: ${JSON.stringify(ok)}`);
	}
});
