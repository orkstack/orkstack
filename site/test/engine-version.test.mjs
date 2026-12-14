// A capture takes a release-shaped engine version or none. JavaScript twin of
// internal/docscheck/site_media_test.go (TestSiteMedia_RefusesADevelopmentBuild):
// the UI's sidebar shows the engine's version on every frame the site records,
// and `make up` builds with git describe unless told otherwise, so the demo
// once showed v0.1.0-276-g9970b2c. media/check-engine-version.sh refuses such a
// version with exit 77 and says how to get a release's, and media/run.sh runs
// it, before any work, for every run with a UI capture.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { chmodSync, mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { siteRoot, site } from './helpers/roots.mjs';
import { assertNoSymlink } from '../scripts/roots.mjs';

const CASES = [
	['v0.2.0', true],
	['v12.34.56', true],
	['', false],
	['dev', false],
	['e1d32bd8', false],
	['v0.1.0-276-g9970b2c', false],
	['v0.2.0-dirty', false],
	['v0.2.0-rc.1', false],
	['0.2.0', false],
];

/** Problems of running `bash script version`, as the Go test judges it. */
export function runProblems(script, version, pass) {
	const r = spawnSync('bash', [script, version], { encoding: 'utf8' });
	const out = (r.stdout ?? '') + (r.stderr ?? '');
	if (r.error) return [`${JSON.stringify(version)}: bash did not run: ${r.error.message}`];
	if (pass) return r.status === 0 ? [] : [`${JSON.stringify(version)} refused (exit ${r.status}):\n${out}`];
	const bad = [];
	if (r.status !== 77) bad.push(`${JSON.stringify(version)}: exit ${r.status}, want 77, the missing-prerequisite status\n${out}`);
	if (!out.includes('VERSION=vX.Y.Z')) bad.push(`${JSON.stringify(version)}: the refusal does not say how to get a release's version:\n${out}`);
	return bad;
}

/** The capture must run the check, before it starts work, and skip it only for a terminal-only run. */
export function wiringProblems(run) {
	const bad = [];
	const call = run.indexOf('check-engine-version.sh"');
	const work = run.indexOf('mkdir -p "$WORK"');
	if (call < 0) return ['site/media/run.sh does not run check-engine-version.sh'];
	if (work < 0 || call > work) bad.push(`site/media/run.sh runs the check at ${call}, after it starts work at ${work}`);
	const line = run.slice(run.lastIndexOf('\n', call - 1) + 1, call);
	if (!line.includes('[ "$ONLY" = terminal ] ||')) bad.push(`the check is not skipped only for a terminal-only run: ${JSON.stringify(line)}`);
	return bad;
}

const script = () => assertNoSymlink(siteRoot, 'media/check-engine-version.sh');

for (const [version, pass] of CASES) {
	test(`check-engine-version.sh ${pass ? 'accepts' : 'refuses'} ${JSON.stringify(version)}`, () => {
		assert.deepEqual(runProblems(script(), version, pass), []);
	});
}

test('media/run.sh runs the check before any work, skipping it only for a terminal-only run', () => {
	assert.deepEqual(wiringProblems(site('media/run.sh')), []);
});

// ---- the checks bite: planted scripts and a planted run.sh ------------------

function planted(body) {
	const f = path.join(mkdtempSync(path.join(tmpdir(), 'engine-version-')), 'check.sh');
	writeFileSync(f, body);
	chmodSync(f, 0o755);
	return f;
}

test('planted: a script that accepts everything is refused on a development build', () => {
	const bad = runProblems(planted('#!/usr/bin/env bash\nexit 0\n'), 'v0.1.0-276-g9970b2c', false);
	assert.match(bad.join('\n'), /exit 0, want 77/);
});

test('planted: a script that refuses with another status, or without saying how to get a release, is refused', () => {
	assert.match(runProblems(planted('#!/usr/bin/env bash\necho "VERSION=vX.Y.Z" >&2\nexit 1\n'), 'dev', false).join('\n'), /exit 1, want 77/);
	assert.match(runProblems(planted('#!/usr/bin/env bash\nexit 77\n'), 'dev', false).join('\n'), /does not say how/);
});

test('planted: a script that refuses a release version is refused', () => {
	assert.match(runProblems(planted('#!/usr/bin/env bash\nexit 77\n'), 'v0.2.0', true).join('\n'), /refused/);
});

test('planted: a run.sh that never runs the check, runs it late, or runs it for every run is refused', () => {
	const good = 'a\n[ "$ONLY" = terminal ] || "$SITE/media/check-engine-version.sh" "$v" || exit $?\nmkdir -p "$WORK"\n';
	assert.deepEqual(wiringProblems(good), []);
	assert.match(wiringProblems('mkdir -p "$WORK"\n').join('\n'), /does not run check-engine-version/);
	assert.match(wiringProblems('mkdir -p "$WORK"\n' + good.split('\n')[1] + '\n').join('\n'), /after it starts work/);
	assert.match(wiringProblems(good.replace('[ "$ONLY" = terminal ] || ', '')).join('\n'), /not skipped only for a terminal-only run/);
});
