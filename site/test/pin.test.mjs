// The pin: a build against one orkstack release (ORKSTACK_REF, ORKSTACK_SHA)
// links the tag, never the branch; SITE_REPO moves only the site's own links;
// and every read of an orkstack file refuses a symlink. Pure functions are
// tested on planted strings; the sync and the libraries are run for real
// against planted trees.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, mkdirSync, writeFileSync, symlinkSync, rmSync, readFileSync, readdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { REPO, pinLinks, readPin, repoUrl, siteRepoFrom, resolveSource, editUrl } from '../site.config.mjs';
import { plant, sync, basic, BLOB, TREE, page } from './helpers/sync-fixture.mjs';

const siteHere = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const SHA = 'a'.repeat(40);

// ------------------------------------------------------------ pinLinks

test('pinLinks rewrites blob/main and tree/main to the tag, keeping path, anchor and query', () => {
	const t = `[a](${BLOB}/docs/DSL.md#fan-out) [b](${TREE}/docs) ${BLOB}/x.go?plain=1#L3-L9 <${TREE}/examples/>`;
	assert.equal(
		pinLinks(t, 'v0.4.0'),
		`[a](${REPO}/blob/v0.4.0/docs/DSL.md#fan-out) [b](${REPO}/tree/v0.4.0/docs) ${REPO}/blob/v0.4.0/x.go?plain=1#L3-L9 <${REPO}/tree/v0.4.0/examples/>`,
	);
});

test('pinLinks with no ref leaves the branch (the next build)', () => {
	const t = `[a](${BLOB}/docs/DSL.md)`;
	assert.equal(pinLinks(t, undefined), t);
	assert.equal(pinLinks(t, ''), t);
});

test('pinLinks leaves every URL that is not orkstack main: other repos, branches, kinds, longer names', () => {
	const keep = [
		'https://github.com/orkstack/orkstack-site/blob/main/x',
		'https://github.com/other/orkstack/blob/main/x',
		'https://github.com/orkstack/orkstack/blob/mainline/x',
		'https://github.com/orkstack/orkstack/blob/main-2/x',
		'https://github.com/orkstack/orkstack/blob/v0.3.0/x',
		'https://github.com/orkstack/orkstack/edit/main/x',
		'https://github.com/orkstack/orkstack/releases/tag/main',
		'https://example.com/orkstack/orkstack/blob/main/x',
	];
	for (const u of keep) assert.equal(pinLinks(`[x](${u})`, 'v0.4.0'), `[x](${u})`, u);
});

test('pinLinks takes a bare URL at the end of a sentence and of the text', () => {
	assert.equal(pinLinks(`See ${TREE}/docs.`, 'v1.2.3'), `See ${REPO}/tree/v1.2.3/docs.`);
	assert.equal(pinLinks(`${TREE}`, 'v1.2.3'), `${REPO}/tree/v1.2.3`);
});

test('pinLinks skips the matches skip() names, by offset', () => {
	const t = `a ${BLOB}/x b ${BLOB}/y`;
	const second = t.lastIndexOf(BLOB);
	assert.equal(pinLinks(t, 'v0.4.0', { skip: (at) => at === second }), `a ${REPO}/blob/v0.4.0/x b ${BLOB}/y`);
});

test('pinLinks refuses a ref that is not a tag, so nothing odd reaches a URL or $-pattern', () => {
	for (const bad of ['main', 'v1.2', 'v1.2.3/../x', '$&', 'v1.2.3-rc1', ' v1.2.3']) {
		assert.throws(() => pinLinks(`${BLOB}/x`, bad), /not a vX\.Y\.Z tag/, bad);
	}
});

test('repoUrl is the branch by default and the tag when given one', () => {
	assert.equal(repoUrl('docs/A.md', { ref: 'main' }), `${REPO}/blob/main/docs/A.md`);
	assert.equal(repoUrl('/docs', { dir: true, ref: 'v0.4.0' }), `${REPO}/tree/v0.4.0/docs`);
});

// ------------------------------------------------------------ readPin

test('readPin: none, a tag, a tag with its commit', () => {
	assert.equal(readPin({}), null);
	assert.deepEqual(readPin({ ORKSTACK_REF: 'v0.4.0' }), { ref: 'v0.4.0', sha: null });
	assert.deepEqual(readPin({ ORKSTACK_REF: 'v0.4.0', ORKSTACK_SHA: SHA }), { ref: 'v0.4.0', sha: SHA });
});

test('readPin refuses a branch name, a prerelease, a short or upper-case sha, and a sha with no ref', () => {
	assert.throws(() => readPin({ ORKSTACK_REF: 'main' }), /vX\.Y\.Z/);
	assert.throws(() => readPin({ ORKSTACK_REF: 'v0.4.0-rc1' }), /vX\.Y\.Z/);
	assert.throws(() => readPin({ ORKSTACK_REF: 'v0.4.0', ORKSTACK_SHA: 'abc123' }), /40 lowercase hex/);
	assert.throws(() => readPin({ ORKSTACK_REF: 'v0.4.0', ORKSTACK_SHA: 'A'.repeat(40) }), /40 lowercase hex/);
	assert.throws(() => readPin({ ORKSTACK_SHA: SHA }), /without ORKSTACK_REF/);
});

// ------------------------------------------------------------ SITE_REPO and resolveSource

test('SITE_REPO: unset keeps the site inside orkstack under site/; set moves it to the root of its own repository', () => {
	assert.deepEqual(siteRepoFrom({}), { url: REPO, prefix: 'site/' });
	assert.deepEqual(siteRepoFrom({ SITE_REPO: 'https://github.com/orkstack/orkstack.github.io' }), {
		url: 'https://github.com/orkstack/orkstack.github.io',
		prefix: '',
	});
});

test('SITE_REPO refuses anything but an https github.com owner/repo', () => {
	for (const bad of ['http://github.com/a/b', 'https://evil.example/a/b', 'https://github.com/a', 'https://github.com/a/b/c', 'https://github.com/a/b/', 'javascript:alert(1)', 'https://github.com/a/b?x=1', 'https://github.com/./b', 'https://github.com/a/..', 'https://github.com/../b', 'https://github.com/a/.']) {
		assert.throws(() => siteRepoFrom({ SITE_REPO: bad }), /SITE_REPO/, bad);
	}
});

test('resolveSource: site/ is the site side, anything else is orkstack, and REPO stays orkstack for orkstack files', () => {
	const moved = { siteRepo: { url: 'https://github.com/o/site', prefix: '' } };
	assert.deepEqual(resolveSource('site/content/a.md', moved), { side: 'site', rel: 'content/a.md', repoUrl: 'https://github.com/o/site', repoPath: 'content/a.md' });
	assert.deepEqual(resolveSource('docs/DSL.md', moved), { side: 'orkstack', rel: 'docs/DSL.md', repoUrl: REPO, repoPath: 'docs/DSL.md' });
	assert.deepEqual(resolveSource('site/content/a.md', { siteRepo: { url: REPO, prefix: 'site/' } }).repoPath, 'site/content/a.md');
});

test('resolveSource refuses a path that leaves its tree', () => {
	for (const bad of ['../etc/passwd', 'site/../ui/x', '/etc/passwd', '', 'a\\b', 'docs/../../x']) {
		assert.throws(() => resolveSource(bad), /not a path inside a tree/, JSON.stringify(bad));
	}
});

test('editUrl names the repository that holds the page', () => {
	const moved = { siteRepo: { url: 'https://github.com/o/site', prefix: '' } };
	assert.equal(editUrl('site/content/a.md', moved), 'https://github.com/o/site/edit/main/content/a.md');
	assert.equal(editUrl('docs/A.md', moved), `${REPO}/edit/main/docs/A.md`);
});

// ------------------------------------------------------------ the sync, for real

test('sync with no pin keeps the branch in every link', () => {
	const r = sync(basic());
	assert.equal(r.status, 0, r.stderr);
	const a = r.out('docs/a');
	assert.match(a, new RegExp(`\\(${BLOB}/docs/GUIDE.md#part\\)`));
	assert.doesNotMatch(a, /blob\/v\d/);
});

test('sync with a pin links the tag in link targets and bare URLs, and leaves code alone', () => {
	const r = sync(basic(), { ORKSTACK_REF: 'v0.4.0', ORKSTACK_SHA: SHA });
	assert.equal(r.status, 0, r.stderr);
	const a = r.out('docs/a');
	assert.match(a, new RegExp(`\\(${REPO}/blob/v0.4.0/docs/GUIDE.md#part\\)`));
	assert.match(a, new RegExp(`\\(${REPO}/tree/v0.4.0/docs\\)`));
	assert.match(a, new RegExp(`Bare ${REPO}/blob/v0.4.0/docs/GUIDE.md here`));
	// A fence and a code span show the URL as written.
	assert.match(a, new RegExp(`# an example: ${BLOB}/docs/GUIDE.md`));
	assert.match(a, new RegExp(`\`${BLOB}/docs/GUIDE.md\``));
	// The See also citation too; and a page never ends up half pinned.
	assert.match(a, new RegExp(`${REPO}/blob/v0.4.0/docs/DEPLOY.md`));
	assert.equal([...a.matchAll(/blob\/main/g)].length, 2, 'only the two code examples keep main');
});

test('sync with a malformed pin fails before writing anything', () => {
	const r = sync(basic(), { ORKSTACK_REF: 'main' });
	assert.notEqual(r.status, 0);
	assert.match(r.stderr, /ORKSTACK_REF must be a vX\.Y\.Z tag/);
});

test('sync with SITE_REPO: a site page is edited in the site repository, a ported doc in orkstack', () => {
	const t = basic();
	const r = sync(t, { SITE_REPO: 'https://github.com/orkstack/orkstack.github.io' });
	assert.equal(r.status, 0, r.stderr);
	assert.match(r.out('docs/a'), /editUrl: https:\/\/github\.com\/orkstack\/orkstack\.github\.io\/edit\/main\/content\/a\.md/);
});

test('sync refuses a relative link in a site page that leaves content/', () => {
	const t = basic({ a: page('Page A', 'See [the doc](../docs/GUIDE.md).', ['docs/DEPLOY.md', 'docs/GUIDE.md']) });
	const r = sync(t);
	assert.notEqual(r.status, 0);
	assert.match(r.stderr, /site\/content\/a\.md: link to \.\.\/docs\/GUIDE\.md leaves content\//);
});

// ------------------------------------------------------------ symlinks: planted

const linkInto = (ork, rel, target) => {
	rmSync(path.join(ork, rel), { force: true });
	symlinkSync(target, path.join(ork, rel));
};
const outside = () => {
	const d = mkdtempSync(path.join(tmpdir(), 'outside-'));
	writeFileSync(path.join(d, 'secret'), 'SECRET-OUTSIDE');
	return path.join(d, 'secret');
};

for (const rel of ['ui/src/tokens.css', 'ui/src/lib/tooltip.ts', 'ui/static/favicon-light.svg', 'ui/src/lib/icons.ts', 'docs/GUIDE.md', 'docs/DEPLOY.md', 'internal/config/config.go']) {
	test(`sync refuses ${rel} as a symlink out of the checkout`, () => {
		const t = basic();
		const target = outside();
		linkInto(t.ork, rel, target);
		const r = sync(t);
		assert.notEqual(r.status, 0, `${rel} followed`);
		assert.match(r.stderr, /symlink/);
		assert.doesNotMatch(r.stdout + r.stderr, /SECRET-OUTSIDE/);
	});
}

test('sync refuses a symlinked directory in the middle of a path (docs -> elsewhere)', () => {
	const t = basic();
	const elsewhere = mkdtempSync(path.join(tmpdir(), 'elsewhere-'));
	mkdirSync(path.join(elsewhere, 'x'));
	rmSync(path.join(t.ork, 'ui/static'), { recursive: true });
	symlinkSync(elsewhere, path.join(t.ork, 'ui/static'));
	const r = sync(t);
	assert.notEqual(r.status, 0);
	assert.match(r.stderr, /symlink/);
});

test('sync refuses a content page that is a symlink (the content loader)', () => {
	const t = basic();
	linkInto(t.site, 'content/c.md', outside());
	const r = sync(t);
	assert.notEqual(r.status, 0);
	assert.match(r.stderr, /symlink/);
});

test('sync refuses a symlinked entry in docs/ listed for the uncited-doc rule', () => {
	const t = basic();
	symlinkSync(outside(), path.join(t.ork, 'docs', 'LINK.md'));
	const r = sync(t);
	assert.notEqual(r.status, 0);
	assert.match(r.stderr, /symlink/);
});

test('sync refuses a citation that names a symlink', () => {
	const t = basic({ docs: {} });
	symlinkSync(outside(), path.join(t.ork, 'docs', 'EVIL.md'));
	writeFileSync(path.join(t.site, 'content', 'c.md'), page('Page C', 'x', ['docs/DEPLOY.md', 'docs/EVIL.md']));
	const r = sync(t);
	assert.notEqual(r.status, 0);
	assert.match(r.stderr, /symlink/);
});

// ------------------------------------------------------------ src/lib read through the roots

// A child's environment with the build's own settings cleared, as sync-fixture does.
const cleanEnv = () => {
	const e = { ...process.env };
	for (const k of ['ORKSTACK_REF', 'ORKSTACK_SHA', 'SITE_REPO', 'ORKSTACK_DIR', 'SITE_DIR']) delete e[k];
	return e;
};

const lib = (name, ork, extra = {}) =>
	spawnSync(
		process.execPath,
		['--input-type=module', '-e', `const m = await import(${JSON.stringify(path.join(siteHere, 'src/lib', name))}); console.log(JSON.stringify(m));`],
		{ cwd: siteHere, env: { ...cleanEnv(), ORKSTACK_DIR: ork, ...extra }, encoding: 'utf8' },
	);

function orkWith(files) {
	const ork = mkdtempSync(path.join(tmpdir(), 'lib-ork-'));
	for (const [rel, text] of Object.entries(files)) {
		mkdirSync(path.dirname(path.join(ork, rel)), { recursive: true });
		writeFileSync(path.join(ork, rel), text);
	}
	return ork;
}

test('quickstart.ts reads the README of ORKSTACK_DIR, not of the working directory\'s parent', () => {
	const ork = orkWith({ 'README.md': '# R\n\n## Quickstart\n\n```bash\nmake up\norkctl x\n```\n' });
	const r = lib('quickstart.ts', ork);
	assert.equal(r.status, 0, r.stderr);
	assert.deepEqual(JSON.parse(r.stdout).quickstartCommands, ['make up', 'orkctl x']);
});

test('release.ts and example.ts read ORKSTACK_DIR', () => {
	const changelog = '# C\n\n## [Unreleased]\n\n## [9.8.7] - 2030-01-01\n';
	const r = lib('release.ts', orkWith({ 'CHANGELOG.md': changelog }));
	assert.equal(r.status, 0, r.stderr);
	assert.equal(JSON.parse(r.stdout).releasedVersion, '9.8.7');
	const yaml = 'apiVersion: orkstack/v1\nkind: Orkflow\nname: planted\nversion: "1"\ntasks:\n  - id: render\n    with:\n      src: |\n        hi\n';
	const e = lib('example.ts', orkWith({ 'examples/config-from-git.ork.yaml': yaml }));
	assert.equal(e.status, 0, e.stderr);
	assert.equal(JSON.parse(e.stdout).example.name, 'planted');
});

test('quickstart.ts, release.ts and example.ts refuse a symlinked file', () => {
	for (const [name, rel] of [['quickstart.ts', 'README.md'], ['release.ts', 'CHANGELOG.md'], ['example.ts', 'examples/config-from-git.ork.yaml']]) {
		const ork = orkWith({ 'x': '' });
		mkdirSync(path.dirname(path.join(ork, rel)), { recursive: true });
		symlinkSync(outside(), path.join(ork, rel));
		const r = lib(name, ork);
		assert.notEqual(r.status, 0, name);
		assert.match(r.stderr, /symlink/, name);
		assert.doesNotMatch(r.stdout + r.stderr, /SECRET-OUTSIDE/, name);
	}
});

test('a lib reading from a checkout that lacks its file says which and where', () => {
	const r = lib('quickstart.ts', orkWith({ 'x': '' }));
	assert.notEqual(r.status, 0);
	assert.match(r.stderr, /README\.md/);
	assert.match(r.stderr, /ORKSTACK_DIR/);
});

test('the diagrams script refuses to write through a symlinked docs/images', () => {
	const real = (rel) => readFileSync(path.join(siteHere, '..', rel), 'utf8');
	const ork = orkWith({
		'ui/src/tokens.css': real('ui/src/tokens.css'),
		'examples/each-fan-out.ork.yaml': real('examples/each-fan-out.ork.yaml'),
		'docs/.keep': '',
	});
	const elsewhere = mkdtempSync(path.join(tmpdir(), 'images-'));
	symlinkSync(elsewhere, path.join(ork, 'docs', 'images'));
	const r = spawnSync(process.execPath, [path.join(siteHere, 'scripts/readme-diagrams.mjs')], {
		cwd: siteHere,
		env: { ...cleanEnv(), ORKSTACK_DIR: ork },
		encoding: 'utf8',
	});
	assert.notEqual(r.status, 0, r.stdout);
	assert.match(r.stderr, /symlink/);
	assert.deepEqual(readdirSync(elsewhere), []);
});

// ------------------------------------------------------------ non-markdown site sources and links

const withContent = (extra) =>
	plant({
		content: { 'a.md': page('Page A', 'Body.', ['docs/DEPLOY.md']), ...extra },
		pages: [{ route: 'docs/a', title: 'Page A', description: 'a', file: 'a.md' }],
	});

test('accepts.yaml is read as YAML, never split as a page with front matter', () => {
	const t = withContent({});
	writeFileSync(path.join(t.site, 'content/configuration/accepts.yaml'), '---\n{}\n');
	const r = sync(t);
	assert.equal(r.status, 0, r.stderr);
});

test('sync refuses accepts.yaml as a symlink', () => {
	const t = withContent({});
	rmSync(path.join(t.site, 'content/configuration/accepts.yaml'));
	symlinkSync(outside(), path.join(t.site, 'content/configuration/accepts.yaml'));
	const r = sync(t);
	assert.notEqual(r.status, 0);
	assert.match(r.stderr, /symlink/);
});

test('a site page links a non-markdown file of content/ against the site tree, and to the site repository', () => {
	const t = withContent({ 'a.md': page('Page A', 'See [the data](configuration/accepts.yaml).', ['docs/DEPLOY.md']) });
	const r = sync(t);
	assert.equal(r.status, 0, r.stderr);
	assert.match(r.out('docs/a'), new RegExp(`\\(${REPO}/blob/main/site/content/configuration/accepts\\.yaml\\)`));
	const moved = sync(t, { SITE_REPO: 'https://github.com/o/site', ORKSTACK_REF: 'v0.4.0' });
	assert.equal(moved.status, 0, moved.stderr);
	assert.match(moved.out('docs/a'), /\(https:\/\/github\.com\/o\/site\/blob\/main\/content\/configuration\/accepts\.yaml\)/);
});

test('a site page linking a file missing from the site tree is refused', () => {
	const t = withContent({ 'a.md': page('Page A', 'See [x](configuration/nope.yaml).', ['docs/DEPLOY.md']) });
	const r = sync(t);
	assert.notEqual(r.status, 0);
	assert.match(r.stderr, /nope\.yaml, which does not exist/);
});
