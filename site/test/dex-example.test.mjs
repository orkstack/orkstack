// Twin of the site half of internal/docscheck/dex_example_test.go
// (TestAuthenticationDoc_SitePageShowsTheDocumentedDex): the site how-to shows
// the same two configurations docs/AUTHENTICATION.md does, and the same pinned
// image deploy/dex-image.txt names. The Go test holds the doc's example
// together and Dex itself judges it, so the site is held to the code
// transitively. Contract with the producers: the `<!-- dex-example: NAME -->`
// markers in docs/AUTHENTICATION.md (internal/testsupport/dextest) and the
// image pin file. Comment lines and the expiry.signingKeys line are not
// compared.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { unified } from 'unified';
import remarkParse from 'remark-parse';
import remarkGfm from 'remark-gfm';
import { visit } from 'unist-util-visit';
import { ork, site } from './helpers/roots.mjs';

const SITE_PAGE = 'content/how-to/passwords-with-dex.md';
const DOC_FILE = 'docs/AUTHENTICATION.md';
const IMAGE_FILE = 'deploy/dex-image.txt';
const PINNED = /^ghcr\.io\/dexidp\/dex:v[0-9]+\.[0-9]+\.[0-9]+@sha256:[0-9a-f]{64}$/;

/** The first line of the pin file that is neither blank nor a comment, which must be a digest-pinned Dex. */
export function imageFrom(data) {
	for (let line of data.split('\n')) {
		line = line.trim();
		if (line === '' || line.startsWith('#')) continue;
		assert.match(line, PINNED, `${IMAGE_FILE} names ${JSON.stringify(line)}, not ghcr.io/dexidp/dex:vX.Y.Z@sha256:<64 hex>`);
		return line;
	}
	assert.fail(`${IMAGE_FILE} names no image`);
}

/** The body of the yaml block right after the marker named name (dextest's docBlock). */
export function docBlock(doc, name) {
	const marker = `<!-- dex-example: ${name} -->\n`;
	const n = doc.split(marker).length - 1;
	assert.equal(n, 1, `${DOC_FILE} holds the marker ${marker.trim()} ${n} times, want once`);
	const rest = doc.slice(doc.indexOf(marker) + marker.length);
	const open = '```yaml\n';
	assert.ok(rest.startsWith(open), `${DOC_FILE}: the marker ${marker.trim()} is not followed by a yaml block`);
	const end = rest.indexOf('```\n', open.length);
	assert.notEqual(end, -1, `${DOC_FILE}: the yaml block after ${marker.trim()} does not close`);
	return rest.slice(open.length, end);
}

/** The yaml code blocks of a page, in order, as the markdown parser reads them (each ends in a newline). */
export function yamlBlocks(markdown) {
	const tree = unified().use(remarkParse).use(remarkGfm).parse(markdown);
	const out = [];
	visit(tree, 'code', (node) => {
		if (node.lang === 'yaml') out.push(node.value + '\n');
	});
	return out;
}

/** A yaml block without its comment lines and its expiry.signingKeys line. */
export function comparable(block) {
	return block
		.split('\n')
		.filter((line) => {
			const t = line.trim();
			return !t.startsWith('#') && !t.startsWith('signingKeys:');
		})
		.join('\n');
}

test("the site's Dex how-to shows the documented configurations and the pinned image", () => {
	const image = imageFrom(ork(IMAGE_FILE));
	const doc = ork(DOC_FILE);
	assert.ok(doc.includes('`' + image + '`'), `${DOC_FILE} does not name the pinned Dex \`${image}\``);
	const want = ['dex', 'orkstack'].map((n) => docBlock(doc, n));
	const page = site(SITE_PAGE);
	assert.ok(page.includes(image), `${SITE_PAGE} does not name the pinned Dex ${image}`);
	const blocks = yamlBlocks(page);
	assert.equal(blocks.length, 2, `${SITE_PAGE} holds ${blocks.length} yaml blocks, want 2: Dex's configuration, then OrkStack's`);
	want.forEach((w, i) => {
		assert.equal(comparable(blocks[i]), comparable(w), `${SITE_PAGE}'s yaml block ${i + 1} differs from ${DOC_FILE}'s`);
	});
});

test('bites on planted text', () => {
	const pin = 'ghcr.io/dexidp/dex:v2.45.1@sha256:' + 'a'.repeat(64);
	assert.equal(imageFrom(`# c\n\n${pin}\n`), pin);
	assert.throws(() => imageFrom('# only a comment\n'));
	assert.throws(() => imageFrom('ghcr.io/dexidp/dex:latest\n'));
	assert.throws(() => imageFrom('ghcr.io/dexidp/dex:v2.45.1\n'));

	const doc = 'x\n<!-- dex-example: dex -->\n```yaml\na: 1\n```\nmore\n';
	assert.equal(docBlock(doc, 'dex'), 'a: 1\n');
	assert.throws(() => docBlock(doc, 'orkstack'));
	assert.throws(() => docBlock(doc + doc, 'dex'));
	assert.throws(() => docBlock('<!-- dex-example: dex -->\n```bash\na\n```\n', 'dex'));
	assert.throws(() => docBlock('<!-- dex-example: dex -->\n```yaml\na: 1\n', 'dex'));

	// the site's blocks: only yaml fences count, in order; a fence inside another is not one
	const page = '```text\nt\n```\n\n```yaml\na: 1\n```\n\n````md\n```yaml\nnested: 1\n```\n````\n\n```yaml\nb: 2\n```\n';
	assert.deepEqual(yamlBlocks(page), ['a: 1\n', 'b: 2\n']);

	// comments and signingKeys are not compared; any other difference is
	const a = '# note\nexpiry:\n  signingKeys: 6h\n  idTokens: 1h\n';
	assert.equal(comparable(a), comparable('expiry:\n  idTokens: 1h\n'));
	assert.notEqual(comparable(a), comparable('expiry:\n  idTokens: 2h\n'));
	assert.notEqual(comparable('a: 1\nb: 2\n'), comparable('a: 1\n'));
	assert.notEqual(comparable('a: 1\n'), comparable('a:  1\n'));
});
