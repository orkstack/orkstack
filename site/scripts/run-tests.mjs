// Runs the site's tests and holds them to zero skipped, zero todo, zero failed
// and at least one run: a skip is never a pass (AGENTS.md §11.1). Output is
// passed through as TAP. `node scripts/run-tests.mjs [glob]`.
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import path from 'node:path';

/** Problems found in a TAP summary; an empty list means the run is clean. */
export function tapProblems(text) {
	const count = (name) => {
		// The last match: a test's own stdout reaches the stream as `# ...` lines
		// before the real summary, so the first match can be a test's output.
		const all = [...text.matchAll(new RegExp(`^# ${name} (\\d+)\\s*$`, 'gm'))];
		return all.length ? Number(all[all.length - 1][1]) : null;
	};
	const problems = [];
	const tests = count('tests');
	if (tests === null) problems.push('no "# tests" summary line');
	else if (tests === 0) problems.push('no tests ran');
	for (const name of ['skipped', 'todo', 'fail', 'cancelled']) {
		const n = count(name);
		if (n === null) problems.push(`no "# ${name}" summary line`);
		else if (n !== 0) problems.push(`${n} ${name}`);
	}
	return problems;
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
	const glob = process.argv[2] ?? 'test/**/*.test.mjs';
	const child = spawn(process.execPath, ['--test', '--test-reporter=tap', glob], { stdio: ['inherit', 'pipe', 'inherit'] });
	let out = '';
	child.stdout.on('data', (d) => {
		out += d;
		process.stdout.write(d);
	});
	child.on('close', (code) => {
		const problems = tapProblems(out);
		if (problems.length > 0) console.error(`run-tests: ${problems.join('; ')}`);
		process.exit(code !== 0 || problems.length > 0 ? 1 : 0);
	});
}
