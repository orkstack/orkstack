import { expect, test } from 'bun:test';
import { callersCommand, compatCommand, diffCommand, promoteCommand } from '../src/lib/compat';
import { editorCommands, explainCommand, orkflowCliCommands } from '../src/lib/cliCommands';
import { eventSourceCommands } from '../src/lib/eventSources';
import { budgetCommand, holdCommand, namespaceGetCommand } from '../src/lib/namespaceForm';
import { policyCommand } from '../src/lib/namespaceIdentity';
import { releaseHoldCli } from '../src/lib/namespace';
import { composedPlanCommand } from '../src/lib/plan';
import { runDiffCommand, taskCommands } from '../src/lib/runDetail';

// A value that comes from a URL or a form must never become an orkctl flag
// (`--server=https://evil` would send the reader's token to another host) or
// shell syntax. Every builder quotes it and, when it begins with `-`, puts
// `--` before the positionals, flags first.

const FLAG = '--server=https://evil';
const SHELL = 'x; rm -rf ~';
const QUOTED_SHELL = `'${SHELL}'`;

/** The words after a bare `--`, or null when there is none. */
function afterDashes(line: string): string | null {
	const at = line.indexOf(' -- ');
	return at < 0 ? null : line.slice(at + 4);
}

test('a leading dash is separated from the flags, and shell syntax is quoted: orkflow commands', () => {
	for (const build of [
		(v: string) => diffCommand('payments', v, '1.0.0', '2.0.0'),
		(v: string) => compatCommand('payments', v, '1.0.0', '2.0.0'),
		(v: string) => callersCommand('payments', v, true),
		(v: string) => promoteCommand('payments', v, '2.0.0', true)
	]) {
		const flag = build(FLAG);
		expect(afterDashes(flag)?.startsWith(FLAG)).toBe(true);
		expect(flag.split(' -- ')[0]).not.toContain(FLAG);
		expect(build(SHELL)).toContain(QUOTED_SHELL);
		expect(build(SHELL)).not.toContain(' -- ');
	}
	expect(promoteCommand('payments', 'o', '--x', true)).toBe('orkctl -n payments orkflow promote --acknowledge-breaking -- o --x');
	expect(promoteCommand('payments', 'o', '2.0.0', true)).toBe('orkctl -n payments orkflow promote o 2.0.0 --acknowledge-breaking');
});

test('run diff: both ids come from the URL', () => {
	expect(runDiffCommand('payments', FLAG, 'b', [])).toBe(`orkctl -n payments run diff -- ${FLAG} b`);
	expect(runDiffCommand('payments', 'a', 'b', ['x'])).toBe('orkctl -n payments run diff a b --only x');
	expect(runDiffCommand('payments', SHELL, 'b', [])).toContain(QUOTED_SHELL);
	expect(runDiffCommand('payments', 'a', FLAG, ['x'])).toBe(`orkctl -n payments run diff --only x -- a ${FLAG}`);
});

test('task commands: the run id is positional, the flags come first', () => {
	const cmds = taskCommands({ namespace: 'payments', runId: FLAG, taskId: 't', attempt: 0, canLog: true, attempts: 1 });
	expect(cmds.length > 0).toBe(true);
	for (const c of cmds) {
		expect(c.command.split(' -- ')[0]).not.toContain(FLAG);
		expect(afterDashes(c.command)?.startsWith(FLAG)).toBe(true);
	}
	expect(taskCommands({ namespace: 'p', runId: SHELL, taskId: 't', attempt: 0, canLog: true, attempts: 0 })[0].command).toContain(QUOTED_SHELL);
});

test('orkflow page and editor commands', () => {
	expect(orkflowCliCommands('payments', 'etl', 'overview')[0].command).toBe('orkctl -n payments orkflow get etl');
	expect(orkflowCliCommands('payments', FLAG, 'overview')[0].command).toBe(`orkctl -n payments orkflow get -- ${FLAG}`);
	expect(orkflowCliCommands('payments', FLAG, 'schedules')[0].command).toBe(`orkctl -n payments schedule list -F orkflow_name=${FLAG}`);
	expect(orkflowCliCommands('payments', FLAG, 'triggers')[0].command).toBe(`orkctl -n payments trigger list -F orkflow_name=${FLAG}`);
	expect(orkflowCliCommands('payments', FLAG, 'versions')[0].command).toBe(`orkctl -n payments orkflow versions -- ${FLAG}`);
	expect(orkflowCliCommands('payments', 'etl', 'edit')).toEqual([]);
	for (const tab of ['overview', 'schedules', 'triggers', 'versions']) {
		expect(orkflowCliCommands('payments', SHELL, tab)[0].command).toContain(SHELL);
		expect(orkflowCliCommands('payments', SHELL, tab)[0].command).not.toContain(` ${SHELL}`);
	}
	expect(editorCommands('payments', FLAG).map((c) => c.command)).toEqual([
		`orkctl -n payments orkflow validate -- ${FLAG}.ork.yaml`,
		`orkctl -n payments orkflow create -- ${FLAG}.ork.yaml`,
		`orkctl -n payments orkflow edit -- ${FLAG}`
	]);
	expect(editorCommands('payments', SHELL)[2].command).toContain(QUOTED_SHELL);
	expect(editorCommands('payments', 'etl')[0].command).toBe('orkctl -n payments orkflow validate etl.ork.yaml');
});

test('event source commands', () => {
	const flag = eventSourceCommands({ namespace: 'payments', name: FLAG });
	expect(flag.get).toBe(`orkctl -n payments event-source get -- ${FLAG}`);
	expect(flag.restart(true, false)).toBe(`orkctl -n payments event-source restart --in-place -- ${FLAG}`);
	expect(flag.pause('why')).toBe(`orkctl -n payments event-source pause --reason why -- ${FLAG}`);
	expect(eventSourceCommands({ namespace: 'payments', name: SHELL }).delete).toContain(QUOTED_SHELL);
	expect(eventSourceCommands({ namespace: 'payments', name: 'orders' }).pause('why')).toBe('orkctl -n payments event-source pause orders --reason why');
});

test('namespace commands', () => {
	expect(namespaceGetCommand(FLAG)).toBe(`orkctl namespace get -- ${FLAG}`);
	expect(releaseHoldCli(FLAG)).toBe(`orkctl namespace update --release-hold -- ${FLAG}`);
	expect(budgetCommand(FLAG, '', '', '', false)).toBe(`orkctl namespace update --clear-budget -- ${FLAG}`);
	expect(budgetCommand(FLAG, '1', '2', '3', true)).toContain(` -- ${FLAG}`);
	expect(holdCommand(FLAG, 'why')).toBe(`orkctl namespace update --hold why -- ${FLAG}`);
	expect(holdCommand('ops', '')).toBe('orkctl namespace update ops --hold REASON');
	expect(budgetCommand(SHELL, '', '', '', false)).toContain(QUOTED_SHELL);
	// The typed numbers are quoted too.
	expect(budgetCommand('ops', '1; ls', '2', '3', false)).toContain("'1; ls'");
	const edit = { audiences: '', grants: [], identitiesCurrentOnly: false, attemptsExtra: '3; ls' } as unknown as Parameters<typeof policyCommand>[1];
	expect(policyCommand('ops', edit)).toContain("'3; ls'");
	expect(policyCommand(FLAG, edit)).toContain(` -- ${FLAG}`);
});

test('access explain command', () => {
	expect(explainCommand({ principal: FLAG, permission: 'run.submit', namespace: '', orkflow: '', pool: '' })).toBe(`orkctl admin access explain -- ${FLAG} run.submit`);
	expect(explainCommand({ principal: 'user:a b', permission: 'run.submit', namespace: 'x y', orkflow: 'o', pool: "p'q" })).toBe(
		"orkctl admin access explain 'user:a b' run.submit -n 'x y' --orkflow o --pool 'p'\"'\"'q'"
	);
	expect(explainCommand({ principal: '', permission: 'run.submit', namespace: '', orkflow: '', pool: '' })).toBe('orkctl admin access explain PRINCIPAL run.submit');
});

test('the composed-task plan hint', () => {
	expect(composedPlanCommand('etl', '1.0.0')).toBe('orkctl run plan etl --version 1.0.0');
	expect(composedPlanCommand(FLAG, "1'0")).toBe(`orkctl run plan --version '1'"'"'0' -- ${FLAG}`);
	expect(composedPlanCommand(SHELL, '1')).toContain(QUOTED_SHELL);
});
