// The zero-skip checker bites on TAP text (scripts/run-tests.mjs).
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { tapProblems } from '../scripts/run-tests.mjs';

const tap = (o = {}) => {
	const v = { tests: 5, skipped: 0, todo: 0, fail: 0, cancelled: 0, ...o };
	return `TAP version 13\nok 1 - a\n1..5\n# tests ${v.tests}\n# suites 0\n# pass 5\n# fail ${v.fail}\n# cancelled ${v.cancelled}\n# skipped ${v.skipped}\n# todo ${v.todo}\n# duration_ms 1\n`;
};

test('a clean run has no problems', () => assert.deepEqual(tapProblems(tap()), []));
test('a skip, a todo, a failure, a cancel and an empty run are each refused', () => {
	assert.deepEqual(tapProblems(tap({ skipped: 1 })), ['1 skipped']);
	assert.deepEqual(tapProblems(tap({ todo: 2 })), ['2 todo']);
	assert.deepEqual(tapProblems(tap({ fail: 3 })), ['3 fail']);
	assert.deepEqual(tapProblems(tap({ cancelled: 1 })), ['1 cancelled']);
	assert.deepEqual(tapProblems(tap({ tests: 0 })), ['no tests ran']);
});
test('output with no summary is refused', () => assert.ok(tapProblems('garbage').length > 0));

test('a stray summary line printed by a test does not mask the real summary', () => {
	const tap = ['# skipped 0', '# tests 0', '# tests 2', '# pass 1', '# fail 0', '# cancelled 0', '# skipped 1', '# todo 0'].join('\n');
	assert.deepEqual(tapProblems(tap), ['1 skipped']);
});
