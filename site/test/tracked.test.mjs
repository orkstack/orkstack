// tracked() lists what git would put in the tree: tracked files and untracked
// files that are not ignored (as Go's treeFiles does), never an ignored file.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { tracked } from './helpers/roots.mjs';

test('tracked lists untracked non-ignored files and skips ignored ones', () => {
	const dir = mkdtempSync(path.join(tmpdir(), 'tracked-'));
	const git = (...a) => execFileSync('git', ['-C', dir, ...a], { stdio: 'pipe' });
	git('init', '-q');
	writeFileSync(path.join(dir, '.gitignore'), 'ignored.md\n');
	writeFileSync(path.join(dir, 'committed.md'), 'a');
	git('add', '.gitignore', 'committed.md');
	writeFileSync(path.join(dir, 'untracked.md'), 'b');
	writeFileSync(path.join(dir, 'ignored.md'), 'c');
	assert.deepEqual(tracked(dir, '*.md').sort(), ['committed.md', 'untracked.md']);
});
