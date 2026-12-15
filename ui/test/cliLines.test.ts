import { expect, test } from 'bun:test';
import { inspectCommand } from '../src/lib/activity';
import { resolveCli } from '../src/lib/awaits';
import { planCli, submitCli } from '../src/lib/authoring';
import { evidenceCommand } from '../src/lib/evidence';
import { provenanceCommand } from '../src/lib/provenance';
import { concurrencyGetCli } from '../src/lib/concurrencyLimits';
import { cordonCommand, orkerCommand } from '../src/lib/orkers';
import { releaseCommand, releaseRowCommands } from '../src/lib/releases';
import { resumeCommand } from '../src/lib/resume';
import { retentionSetCli } from '../src/lib/retentionForm';
import { failureFingerprintsCli } from '../src/lib/stats';
import { ReleaseRole } from '../src/lib/gen/orkstack/v1/system_service_pb';
import { scheduleDeleteCli, scheduleFireCli, schedulePauseCli, scheduleResumeCli } from '../src/lib/schedules';
import { triggerUpdateCli, webhookUpdateCli } from '../src/lib/automation';
import { cliLine, rawWord, runCommand, shellQuote, taskRunCommand } from '../src/lib/runDetail';
import { shellWord } from '../src/lib/flakes';
import { shellArg } from '../src/lib/schedules';
import { ArtifactKind } from '../src/lib/gen/orkstack/v1/run_service_pb';

// Round 2, L1 to L4: every builder that takes an id or a name from a page puts
// it through cliLine, so a value that begins with `-` follows a `--` and a
// value with shell syntax is quoted. A safe value keeps today's text.

const FLAG = '--server=https://evil';
const SHELL = 'x; rm -rf ~';
const QUOTED_SHELL = `'${SHELL}'`;

/** The line holds the value only after a bare `--`, with every flag before it. */
function separated(line: string, value: string): void {
	const [before, after] = line.split(' -- ');
	expect(after?.startsWith(value)).toBe(true);
	expect(before).not.toContain(value);
}

test('cliLine: raw words stay raw, every other word is quoted, the dash rule holds', () => {
	expect(cliLine(['orkctl', 'run', 'submit'], ['a'], ['--input-json', rawWord('"$(cat input.json)"')])).toBe('orkctl run submit a --input-json "$(cat input.json)"');
	expect(cliLine(['orkctl', 'run', 'submit'], [FLAG], ['-n', 'x', rawWord('"$(cat input.json)"')])).toBe(`orkctl run submit -n x "$(cat input.json)" -- ${FLAG}`);
	expect(cliLine(['orkctl', 'x'], [SHELL])).toBe(`orkctl x ${QUOTED_SHELL}`);
});

test('submit and plan: the name or the run id is positional', () => {
	const base = { namespace: 'payments', version: '1.0.0', input: {} };
	separated(submitCli({ ...base, name: FLAG }), FLAG);
	separated(submitCli({ ...base, name: 'x', sourceRunId: FLAG }), FLAG);
	separated(planCli({ ...base, name: FLAG }), FLAG);
	expect(submitCli({ ...base, name: SHELL })).toContain(`orkctl run submit ${QUOTED_SHELL} -n payments`);
	expect(submitCli({ ...base, name: 'etl' })).toContain("orkctl run submit etl -n payments --version 1.0.0 --input-json \"$(cat input.json)\"");
	expect(planCli({ ...base, name: 'etl' })).toContain('orkctl run plan etl -n payments --version 1.0.0 --input-json "$(cat input.json)"');
});

test('resolve, evidence, provenance and task run', () => {
	separated(resolveCli({ namespace: 'p', runId: FLAG, taskId: 't' }), FLAG);
	expect(resolveCli({ namespace: 'p', runId: SHELL, taskId: 't' })).toContain(QUOTED_SHELL);
	expect(resolveCli({ namespace: 'p', runId: 'r', taskId: 't', reject: true, reason: 'no' })).toBe('orkctl -n p run resolve r -t t --reject --reason no');
	// The file name the export writes carries the id, so only its position after `--` is held.
	expect(evidenceCommand('p', FLAG, { logs: false, artifacts: true }).split(' -- ')[1]).toBe(FLAG);
	expect(evidenceCommand('p', SHELL, { logs: true, artifacts: true })).toContain(QUOTED_SHELL);
	separated(provenanceCommand('p', FLAG, 't', ArtifactKind.OUTPUT, 'n'), FLAG);
	expect(provenanceCommand('p', SHELL, 't', ArtifactKind.OUTPUT, 'n')).toContain(QUOTED_SHELL);
	expect(taskRunCommand('p', SHELL, 't')).toContain(QUOTED_SHELL);
});

test('schedules: the schedule name is positional', () => {
	for (const build of [scheduleResumeCli, scheduleFireCli, scheduleDeleteCli]) {
		separated(build(FLAG, 'payments'), FLAG);
		expect(build(SHELL, 'payments')).toContain(QUOTED_SHELL);
	}
	separated(schedulePauseCli(FLAG, 'payments', 'why'), FLAG);
	expect(schedulePauseCli('nightly', 'payments', 'why now')).toBe("orkctl schedule pause nightly --reason 'why now' -n payments");
	expect(scheduleFireCli('nightly', 'payments')).toBe('orkctl schedule fire nightly -n payments');
});

test('orkers and releases: ids and builds are positional', () => {
	const orker = (id: string) => ({ orkerId: id, cordonReason: 'r', cordons: [], storeOutage: false, stopping: false, profileCordons: [] }) as never;
	separated(cordonCommand(FLAG, 'why'), FLAG);
	expect(cordonCommand(SHELL, 'why')).toContain(QUOTED_SHELL);
	expect(cordonCommand('o1', 'why now')).toBe("orkctl orker cordon o1 --reason 'why now'");
	separated(orkerCommand(orker(FLAG)), FLAG);
	expect(orkerCommand(orker('o1'))).toBe('orkctl orker uncordon o1');
	separated(orkerCommand({ ...(orker(FLAG) as object), cordonReason: '', storeOutage: true } as never), FLAG);
	for (const verb of ['promote', 'rollback'] as const) {
		separated(releaseCommand(verb, FLAG, undefined, true, true), FLAG);
		expect(releaseCommand(verb, SHELL)).toContain(QUOTED_SHELL);
	}
	separated(releaseCommand('ramp', FLAG, 10), FLAG);
	expect(releaseCommand('ramp', 'b1', 10)).toBe('orkctl release ramp b1 --percent 10');
	expect(releaseCommand('promote', 'b1', undefined, true)).toBe('orkctl release promote b1 --abandon-identity-runs');
	const release = (buildId: string, pinHost = 'o1') =>
		({ buildId, role: ReleaseRole.PREVIOUS, orkers: [{ orkerId: pinHost, pins: [{}] }] }) as never;
	const wait = releaseRowCommands(release(FLAG)).find((c) => c.command.startsWith('orkctl release wait'));
	separated(wait!.command, FLAG);
	const drain = releaseRowCommands(release('b1', FLAG)).find((c) => c.command.startsWith('orkctl orker drain'));
	separated(drain!.command, FLAG);
	expect(releaseRowCommands(release('b1')).map((c) => c.command)).toContain('orkctl release wait b1');
});

test('automation updates: the id is positional', () => {
	separated(triggerUpdateCli(FLAG, 'payments', { name: 'n', version: '', description: '' }), FLAG);
	expect(triggerUpdateCli(SHELL, 'payments', { name: 'n', version: '1', description: 'd' })).toContain(QUOTED_SHELL);
	separated(webhookUpdateCli(FLAG, { name: 'n', url: 'https://x.test', events: [], namespace: 'p', orkflowName: 'o', taskId: 't' }), FLAG);
	expect(triggerUpdateCli('trg1', 'payments', { name: 'n', version: '', description: '' })).toBe("orkctl trigger update trg1 -n payments --name n --follow-current --description ''");
});

test('activity inspect and concurrency get', () => {
	expect(inspectCommand(FLAG)).toBe(`orkctl activity inspect -- ${FLAG}`);
	expect(inspectCommand(SHELL)).toBe(`orkctl activity inspect ${QUOTED_SHELL}`);
	expect(inspectCommand('ghcr.io/acme/x:1')).toBe('orkctl activity inspect ghcr.io/acme/x:1');
	expect(concurrencyGetCli('payments', FLAG)).toBe(`orkctl -n payments concurrency get -- ${FLAG}`);
	expect(concurrencyGetCli('payments', 'k')).toBe('orkctl -n payments concurrency get k');
	expect(concurrencyGetCli('payments', SHELL)).toBe(`orkctl -n payments concurrency get ${QUOTED_SHELL}`);
});

test('one quoting rule: shellWord and shellArg are shellQuote', () => {
	for (const v of ['', 'a', 'a b', "o'k", '=x', '50%', 'a=b', '--x', SHELL, 'a,b', '1.0.0']) {
		expect(shellWord(v)).toBe(shellQuote(v));
		expect(shellArg(v)).toBe(shellQuote(v));
	}
	expect(runCommand('p', ['run', 'get'], ['r'], ['-j'])).toBe('orkctl -n p run get r -j');
});

test('resume: the run id is positional, flags come first', () => {
	separated(resumeCommand('p', FLAG, 't', true, 'why', new Set(['gap']), 7n), FLAG);
	expect(resumeCommand('p', FLAG, '', false)).toContain('-n p -- ');
	expect(resumeCommand('default', 'r1', 't', true, 'why now')).toBe("orkctl run resume r1 --from t --reason 'why now' --acknowledge-unknown-attempts");
	expect(resumeCommand('p', 'r1', '', false, '', new Set(['gap']), 7n)).toBe('orkctl run resume r1 -n p --accept-sequence-gap 7');
});

test('retention set: only a parsed duration is shown, else DURATION', () => {
	expect(retentionSetCli('-5')).toBe('orkctl admin retention set DURATION');
	expect(retentionSetCli('abc')).toBe('orkctl admin retention set DURATION');
	expect(retentionSetCli('')).toBe('orkctl admin retention set DURATION');
	expect(retentionSetCli(' 24 ')).toBe('orkctl admin retention set 24h');
});

test('failure fingerprints: the group-by list is quoted', () => {
	const line = failureFingerprintsCli('p', '7d', ['a b', 'c']);
	expect(line).toBe("orkctl -n p stats failures -s 7d -g 'a b,c'");
	expect(failureFingerprintsCli('p', '7d', ['reason', 'task'])).toBe('orkctl -n p stats failures -s 7d -g reason,task');
});
