// The two roots the site reads: its own (SITE_DIR) and the orkstack checkout it
// is built against (ORKSTACK_DIR). Every read under a root is contained in it,
// and a symlink is refused, so a checkout cannot lead a read outside itself.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, mkdirSync, writeFileSync, symlinkSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { resolveRoots, readUnder, containedPath } from '../scripts/roots.mjs';

const tmp = () => mkdtempSync(path.join(tmpdir(), 'roots-'));

test('defaults: the site is its own directory, orkstack is its parent', () => {
	const r = resolveRoots({ env: {}, siteRoot: '/a/b/site' });
	assert.equal(r.siteRoot, '/a/b/site');
	assert.equal(r.orkstackRoot, '/a/b');
});

test('ORKSTACK_DIR and SITE_DIR override the defaults', () => {
	const r = resolveRoots({ env: { ORKSTACK_DIR: '/x/ork', SITE_DIR: '/x/site' }, siteRoot: '/a/b/site' });
	assert.equal(r.orkstackRoot, '/x/ork');
	assert.equal(r.siteRoot, '/x/site');
});

test('a relative override is refused', () => {
	assert.throws(() => resolveRoots({ env: { ORKSTACK_DIR: 'ork' }, siteRoot: '/a/site' }), /absolute/);
});

test('containedPath refuses a path that leaves the root', () => {
	assert.throws(() => containedPath('/r', '../etc/passwd'), /outside/);
	assert.throws(() => containedPath('/r', '/etc/passwd'), /outside/);
	assert.equal(containedPath('/r', 'a/b.md'), '/r/a/b.md');
});

test('readUnder reads a regular file', () => {
	const d = tmp();
	writeFileSync(path.join(d, 'f.txt'), 'hi');
	assert.equal(readUnder(d, 'f.txt'), 'hi');
});

test('readUnder refuses a symlink, a dangling name and a link in the middle of the path', () => {
	const d = tmp();
	const outside = tmp();
	writeFileSync(path.join(outside, 'secret'), 's');
	symlinkSync(path.join(outside, 'secret'), path.join(d, 'link'));
	mkdirSync(path.join(d, 'sub'));
	symlinkSync(outside, path.join(d, 'sub', 'dir'));
	assert.throws(() => readUnder(d, 'link'), /symlink/);
	assert.throws(() => readUnder(d, 'sub/dir/secret'), /symlink/);
	assert.throws(() => readUnder(d, 'missing'), /ENOENT/);
});
