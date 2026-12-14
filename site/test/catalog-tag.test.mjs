// Twin of the site half of TestDocs_NameTheBuiltinCatalogTag
// (internal/docscheck/catalog_tag_test.go): every built-in activity or source
// image a site page writes with a tag carries the catalog's tag. The tag is
// read from deploy/orkstack.defaults.yaml, which the Go test holds equal to
// dist.BuiltinCatalogTag() (catalog_tag_test.go). Pages are the tracked *.md
// files of the site, never ported or generated ones.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { ork, site, siteRoot, tracked } from './helpers/roots.mjs';

// The same pattern as the Go activityImageMention.
const MENTION = /ghcr\.io\/orkstack\/(?:activity|source)-([A-Za-z0-9*<>_-]+):([A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?)/g;

export function catalogTagMismatches(path, text, tag) {
	const bad = [];
	text.split('\n').forEach((line, i) => {
		for (const m of line.matchAll(MENTION)) {
			if (m[2] !== tag) {
				bad.push(`${path}:${i + 1}: ${m[0]} names :${m[2]}, but the built-in activity catalog is at :${tag}`);
			}
		}
	});
	return bad;
}

const mentionCount = (text) => [...text.matchAll(MENTION)].length;

function catalogTag() {
	const defaults = ork('deploy/orkstack.defaults.yaml');
	const tags = new Set([...defaults.matchAll(MENTION)].map((m) => m[2]));
	assert.equal(tags.size, 1, `deploy/orkstack.defaults.yaml names ${tags.size} catalog tags (${[...tags]}), want exactly one`);
	return [...tags][0];
}

test("the site's pages name the builtin catalog's tag", () => {
	const tag = catalogTag();
	const files = tracked(siteRoot, '*.md');
	assert.ok(files.length > 0, 'no tracked site markdown found');
	const bad = [];
	let mentions = 0;
	for (const rel of files) {
		const text = site(rel);
		mentions += mentionCount(text);
		bad.push(...catalogTagMismatches(`site/${rel}`, text, tag));
	}
	assert.ok(mentions > 0, 'the scan found no mention of a built-in image in the site: the pattern or the file list has drifted');
	assert.deepEqual(bad, [], `mention(s) disagree with the catalog's tag :${tag}. Write a placeholder as <tag>.`);
});

test('bites on planted text', () => {
	const tag = '0.1';
	const cases = [
		["the catalog's own tag", 'uses: ghcr.io/orkstack/activity-shell:0.1\n', []],
		['a wildcard at the right tag', 'ORK_ACTIVITY_CATALOG: ghcr.io/orkstack/activity-*:0.1/x\n', []],
		['an older series', 'pull ghcr.io/orkstack/activity-shell:0.0\n', ['x.md:1: ghcr.io/orkstack/activity-shell:0.0 names :0.0']],
		['a newer series', 'see `ghcr.io/orkstack/activity-http:0.2` for more\n', ['x.md:1: ghcr.io/orkstack/activity-http:0.2']],
		['a full version is not the series', 'ghcr.io/orkstack/activity-file:0.1.0\n', ['names :0.1.0']],
		['a source image at the right tag', 'uses: ghcr.io/orkstack/source-nats:0.1\n', []],
		['a source image at another series', 'uses: ghcr.io/orkstack/source-sqs:0.4\n', ['x.md:1: ghcr.io/orkstack/source-sqs:0.4']],
		['a floating tag', 'ghcr.io/orkstack/activity-json:latest\n', ['names :latest']],
		['a wildcard at the wrong tag', '\n\nghcr.io/orkstack/activity-*:0.4\n', ['x.md:3: ghcr.io/orkstack/activity-*:0.4']],
		['two wrong among three', 'a ghcr.io/orkstack/activity-git:0.1 b ghcr.io/orkstack/activity-git:0.9 c ghcr.io/orkstack/activity-git:1.0\n', ['activity-git:0.9', 'activity-git:1.0']],
		['a full stop ends a sentence, not a tag', 'It is ghcr.io/orkstack/activity-template:0.1.\n', []],
		['a digest has no tag', 'ghcr.io/orkstack/activity-shell@sha256:9ab2\n', []],
		['a placeholder is no tag', 'ghcr.io/orkstack/activity-shell:<tag>\n', []],
		["another image is not the catalog's", 'ghcr.io/orkstack/orkctl:0.7\n', []],
		["another registry is not the catalog's", 'registry.example/orkstack/activity-shell:0.7\n', []],
	];
	for (const [name, text, want] of cases) {
		const got = catalogTagMismatches('x.md', text, tag);
		assert.equal(got.length, want.length, `${name}: ${got.length} mismatches ${JSON.stringify(got)}, want ${want.length}`);
		want.forEach((w, i) => assert.ok(got[i].includes(w), `${name}: ${got[i]} does not carry ${w}`));
	}
});
