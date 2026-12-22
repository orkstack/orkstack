import { expect, test, type Page } from './test';
import { mkdirSync } from 'node:fs';
import path from 'node:path';
import {
	bin,
	catalogEnv,
	clusterEnv,
	ensureActivityImages,
	ensureBucket,
	killStarted,
	noteTo,
	orkerEnv,
	ownBucket,
	proofOut,
	removeBucket,
	rpc as callEngine,
	spawnLogged,
	storeEnv,
	tcpOpen,
	temporalAddress,
	temporalNamespace,
	temporalReachable,
	uiDir,
	uiEnv,
	waitFor,
	waitForEngine
} from './harness';
import { selectTask } from './uiHelpers';

// The run page's task panel: one element that opens under the selected row
// and holds everything about that task, so reading a task never means
// scrolling past every other task to its details.
//
// Isolation (AGENTS.md §11.1): its own Temporal namespace, bucket and ports;
// it ends only the processes it started.
const ENGINE_PORT = 18973;
const ENGINE = `http://127.0.0.1:${ENGINE_PORT}`;
const STAMP = Date.now().toString(36);
const TEMPORAL_NAMESPACE = temporalNamespace('run-page-panel');
const BUCKET = ownBucket('run-page-panel');
const ORKFLOW = `panel_${STAMP}`;

const PROOF_DIR = process.env.ORK_PROOF_DIR ? path.join(process.env.ORK_PROOF_DIR, 'run-page-panel') : path.join(uiDir, 'test-results', 'run-page-panel');
const out = proofOut(PROOF_DIR);
const note = noteTo(out('transcript.txt'));
const rpc = <T>(method: string, body: unknown): Promise<T> => callEngine<T>(ENGINE, method, body);

const STEPS = 12;
// A long condition: its row says `condition false`, its panel says all of this.
const SKIP_CONDITION = '{{ and (ne .tasks.prepare.output.result.route "hold") .tasks.prepare.output.result.route }}';
const shell = (id: string, needs: string[], command: string, extra: string[] = []) => [
	`  - id: ${id}`,
	...(needs.length ? [`    needs: [${needs.join(', ')}]`] : []),
	...extra,
	'    uses: shell',
	'    network: none',
	'    with:',
	'      op: exec',
	`      command: [sh, -c, ${JSON.stringify(command)}]`
];
const orkflow = (version: string) =>
	[
		'apiVersion: orkstack/v1',
		'kind: Orkflow',
		`name: ${ORKFLOW}`,
		`version: "${version}"`,
		'description: The task panel.',
		'inputs:',
		'  greeting:',
		'    type: string',
		'    default: hello',
		'tasks:',
		'  - id: prepare',
		'    uses: json',
		'    network: none',
		'    with:',
		'      op: query',
		'      null_input: true',
		`      filter: '{parts: ["a", "b"], route: "hold"}'`,
		...shell('notify_owner', ['prepare'], 'echo telling the owner', [`    condition: '${SKIP_CONDITION}'`]),
		...Array.from({ length: STEPS }, (_, i) => shell(`step_${i}`, ['prepare'], `echo step ${i} says hello`)).flat(),
		'  - id: convert',
		'    needs: [prepare]',
		'    each:',
		"      over: '{{ .tasks.prepare.output.result.parts }}'",
		'      as: part',
		'      max_items: 10',
		'    uses: shell',
		'    network: none',
		'    with:',
		'      op: exec',
		'      command: [sh, -c, echo converting]'
	].join('\n') + '\n';

const SLOW = `panel_slow_${STAMP}`;
const slow =
	[
		'apiVersion: orkstack/v1',
		'kind: Orkflow',
		`name: ${SLOW}`,
		'version: "0.1.0"',
		'description: One task ends while the other runs on.',
		'tasks:',
		...shell('quick', [], 'echo quick'),
		...shell('slowly', ['quick'], 'sleep 20')
	].join('\n') + '\n';

let finished = '';

async function terminal(run: string): Promise<string> {
	let status = '';
	await waitFor(
		`run ${run} ended`,
		async () => {
			const answer = await rpc<{ run?: { status?: string } }>('RunService/GetRun', { runId: run });
			status = answer.run?.status ?? '';
			return ['STATUS_SUCCEEDED', 'STATUS_FAILED', 'STATUS_CANCELED'].includes(status);
		},
		300_000,
		500
	);
	return status;
}

const open = async (page: Page, run: string) => {
	await page.setViewportSize({ width: 1280, height: 800 });
	await page.goto(`${ENGINE}/runs/${run}?ns=default`);
	await expect(page.getByTestId('run-status')).toBeVisible();
};
const top = (page: Page, testid: string) => page.getByTestId(testid).evaluate((el) => el.getBoundingClientRect().top);
// A theme change runs every control's colour transition, so what is read or
// captured before they end is neither theme's colour. Only transitions: a live
// dot's animation never ends.
const settled = (page: Page) =>
	page.evaluate(() => Promise.all(document.getAnimations().filter((a) => a instanceof CSSTransition).map((a) => a.finished.catch(() => undefined))).then(() => undefined));
const shots = async (page: Page, name: string) => {
	for (const scheme of ['light', 'dark'] as const) {
		await page.emulateMedia({ colorScheme: scheme });
		await settled(page);
		await page.screenshot({ path: out(`${name}-${scheme}.png`) });
	}
	await page.emulateMedia({ colorScheme: 'light' });
};

test.describe.configure({ mode: 'serial' });

test.beforeAll(async () => {
	test.setTimeout(10 * 60_000);
	mkdirSync(PROOF_DIR, { recursive: true });
	if (!(await temporalReachable())) throw new Error(`Temporal is not reachable on ${temporalAddress()}`);
	if (!(await tcpOpen(9000))) throw new Error('The object store is not reachable on 127.0.0.1:9000');
	if (await tcpOpen(ENGINE_PORT)) throw new Error(`port ${ENGINE_PORT} already in use (stray process?)`);
	ensureActivityImages();
	ensureBucket(BUCKET);
	const cluster = clusterEnv(TEMPORAL_NAMESPACE);
	spawnLogged(out('engine.log'), bin('ork'), [], { ...catalogEnv, ...cluster, ...storeEnv(BUCKET), ...uiEnv(), ORK_HTTP_ADDR: `127.0.0.1:${ENGINE_PORT}` });
	spawnLogged(out('orker.log'), bin('orker'), [], { ...cluster, ...storeEnv(BUCKET), ...orkerEnv('run-page-panel') });
	await waitForEngine(ENGINE);
	await waitFor('the default pool reports a live Orker', async () => {
		const answer = await rpc<{ pools?: { liveOrkerCount?: number }[] }>('NamespaceService/ListPools', {});
		return (answer.pools ?? []).some((p) => (p.liveOrkerCount ?? 0) > 0);
	});
	await rpc('OrkflowService/ApplyOrkflow', { yaml: orkflow('0.1.0') });
	finished = (await rpc<{ run: { id: string } }>('RunService/SubmitRun', { orkflowName: ORKFLOW, input: { data: { greeting: 'hi there' } } })).run.id;
	expect(await terminal(finished)).toBe('STATUS_SUCCEEDED');
	note(`${finished} finished`);
});

test.afterAll(async () => {
	await killStarted();
	removeBucket(BUCKET, note);
});

test('the selected task opens under its own row, and a row never moves under the pointer', async ({ page }) => {
	await open(page, finished);
	// No choice yet on a finished run: no panel and no log at the card's foot.
	await expect(page.getByTestId('task-panel')).toHaveCount(0);

	await page.getByTestId('task-deep-link-step_1').click();
	const panel = page.getByTestId('task-panel');
	await expect(panel).toHaveCount(1);
	// Directly under its row, and everything about the task is in it.
	const under = (id: string) => page.evaluate((id) => document.querySelector(`[data-testid="task-${id}"]`)!.nextElementSibling?.getAttribute('data-testid'), id);
	expect(await under('step_1')).toBe('task-panel');
	await expect(panel.getByTestId('item-card')).toBeVisible();
	await expect(panel.getByTestId('task-step_1-label')).toHaveText('Task step_1');
	await expect(panel.getByTestId('task-log-step_1')).toContainText('step 1 says hello', { timeout: 30_000 });
	await shots(page, 'panel-open');

	// A row further down: the panel leaves the row above it, and the row stays
	// where the pointer is; only one panel ever exists.
	await page.evaluate(() => window.scrollTo(0, 0));
	await page.getByTestId('task-step_3').scrollIntoViewIfNeeded();
	const before = await top(page, 'task-step_3');
	await page.getByTestId('task-deep-link-step_3').click();
	await expect(panel.getByTestId('task-log-step_3')).toContainText('step 3 says hello', { timeout: 30_000 });
	expect(await under('step_3')).toBe('task-panel');
	await expect(panel).toHaveCount(1);
	await expect(page.getByTestId('task-log-step_1')).toHaveCount(0);
	// The row kept its place, or moved up only as far as showing the panel asked.
	const after = await top(page, 'task-step_3');
	expect(after).toBeLessThanOrEqual(before + 1);
	const bar = await page.locator('header').first().evaluate((el) => el.getBoundingClientRect().bottom);
	expect(after).toBeGreaterThanOrEqual(bar - 1);
	await expect(page.getByTestId('task-deep-link-step_3')).toBeFocused();

	// Row and panel read together: the panel's end is on screen, or the row is
	// right under the bar with the panel taking the rest.
	const box = await panel.boundingBox();
	const fits = box!.y + box!.height <= 801;
	expect(fits || Math.abs(after - bar) <= 1).toBe(true);

	// Inspect opens inside the panel.
	await page.getByTestId('task-inspect-toggle-step_3').click();
	await expect(panel.getByTestId('task-step_3-inspect')).toBeVisible();
	await page.getByTestId('task-inspect-toggle-step_3').click();

	// In dark, once its transition ends, Inspect reads in the secondary ink.
	const inspect = page.getByTestId('task-inspect-toggle-step_3');
	const inkOf = () => inspect.evaluate((el) => getComputedStyle(el).color);
	await page.mouse.move(0, 0);
	await page.emulateMedia({ colorScheme: 'dark' });
	const during = await inkOf();
	await settled(page);
	const steady = await inkOf();
	const ink2 = await page.evaluate(() => {
		const probe = document.createElement('i');
		probe.style.color = 'var(--ink-2)';
		document.body.append(probe);
		const color = getComputedStyle(probe).color;
		probe.remove();
		return color;
	});
	note(`Inspect in dark: ${during} right after the switch, ${steady} settled, --ink-2 is ${ink2}`);
	expect(steady).toBe(ink2);
	await page.emulateMedia({ colorScheme: 'light' });
	await settled(page);

	// Pressing the chosen row again lets it go.
	await page.getByTestId('task-deep-link-step_3').click();
	await expect(panel).toHaveCount(0);
});

test('a fan-out keeps its grid under its row, with the panel below the grid', async ({ page }) => {
	await open(page, finished);
	await selectTask(page, 'convert');
	const grid = page.getByTestId('task-convert-each');
	await expect(grid).toBeVisible();
	const order = await page.evaluate(() => {
		const row = document.querySelector('[data-testid="task-convert"]')!;
		const first = row.nextElementSibling!;
		return [!!first.querySelector('[data-testid="task-convert-each"]'), first.nextElementSibling?.getAttribute('data-testid')];
	});
	expect(order).toEqual([true, 'task-panel']);
	await expect(page.getByTestId('task-panel').getByTestId('run-log-pick-item')).toBeVisible();
});

test('the run reads between its graph and its timeline, and the task keeps what is about the task', async ({ page }) => {
	await open(page, finished);
	const inputs = page.getByTestId('run-inputs');
	const outputs = page.getByTestId('run-outputs');
	await expect(inputs).toContainText('hi there');
	await expect(page.getByTestId('run-output-kind')).toHaveText('Outputs');
	// The undeclared case explains itself: in words, to a keyboard and a screen reader, never by colour.
	const mark = page.getByTestId('run-output-mark');
	await expect(mark).toContainText('not declared');
	await expect(mark).toContainText('This Orkflow declares no outputs, so these are the values of the tasks no other task needs.');
	await expect(mark).toHaveAttribute('tabindex', '0');
	await mark.focus();
	await expect(page.locator('.tt')).toHaveText('This Orkflow declares no outputs, so these are the values of the tasks no other task needs.');
	await page.keyboard.press('Escape');
	expect(/leaf/i.test(await page.locator('main#content').innerText())).toBe(false);
	await page.setViewportSize({ width: 1280, height: 800 });
	for (const theme of ['light', 'dark'] as const) {
		await page.emulateMedia({ colorScheme: theme });
		await outputs.screenshot({ path: out(`screenshot-outputs-undeclared-${theme}.png`) });
	}
	await page.emulateMedia({ colorScheme: 'light' });
	const box = async (testid: string) => (await page.getByTestId(testid).boundingBox())!;
	const [graph, tasks, map, inBox, outBox] = [await box('run-drawing'), await page.locator('section.tasks').boundingBox(), await box('run-map-card'), await box('run-inputs'), await box('run-outputs')];
	// Between the graph and the timeline, side by side, the width of the page.
	expect(inBox.y).toBeGreaterThanOrEqual(graph.y + graph.height);
	expect(inBox.y + inBox.height).toBeLessThanOrEqual(tasks!.y);
	expect(outBox.y).toBe(inBox.y);
	expect(outBox.x).toBeGreaterThanOrEqual(inBox.x + inBox.width);
	await expect(outputs).toBeVisible();
	// Task map and Since last run stay in the aside; nothing about one task is there.
	const aside = page.locator('aside[aria-label="Run details"]');
	await expect(aside.getByTestId('run-map-card')).toBeVisible();
	await expect(aside.getByText('Since the last run')).toBeVisible();
	await expect(aside.getByTestId('run-inputs')).toHaveCount(0);
	await expect(aside.getByTestId('run-outputs')).toHaveCount(0);
	expect(map.x).toBeGreaterThanOrEqual(tasks!.x + tasks!.width);

	await selectTask(page, 'step_2');
	await expect(aside.getByTestId('run-image')).toHaveCount(0);
	await expect(aside.getByTestId('item-card')).toHaveCount(0);
	const panel = page.getByTestId('task-panel');
	await expect(panel.getByTestId('run-image')).toContainText('activity-shell');
	await expect(panel.getByTestId('run-image')).toContainText('sha256');
	await shots(page, 'run-values-and-panel');
});

test('a row says its id, its mark, its bar and its status, and its panel says the rest', async ({ page }) => {
	await open(page, finished);
	const row = page.getByTestId('task-notify_owner');
	// No second line: not its activity, not why it ended, not its Orker.
	await expect(row.locator('.tsub')).toHaveCount(0);
	await expect(row).not.toContainText('condition false');
	await expect(row).not.toContainText('shell');
	await expect(page.getByTestId('task-step_5')).not.toContainText('shell');
	await selectTask(page, 'notify_owner');
	await expect(page.getByTestId('task-panel').getByTestId('task-notify_owner-reason')).toHaveText(`task skipped: condition ${JSON.stringify(SKIP_CONDITION)} evaluated false`);
	await selectTask(page, 'step_5');
	await expect(page.getByTestId('task-panel').getByTestId('task-step_5-card-orker')).not.toBeEmpty();
	await expect(page.getByTestId('task-panel').getByTestId('run-image')).toContainText('activity-shell');

	// The axis keeps its marks apart however narrow the timeline is (1184 px sits
	// just above where the aside drops under the column).
	for (const width of [1184, 1280, 1600]) {
		await page.setViewportSize({ width, height: 800 });
		await expect
			.poll(() =>
				page.locator('.tl-axis span').evaluateAll((marks) => {
					const boxes = marks.map((m) => m.getBoundingClientRect());
					return boxes.every((box, i) => i === 0 || box.left >= boxes[i - 1].right);
				})
			)
			.toBe(true);
	}
	await page.setViewportSize({ width: 1280, height: 800 });
	// A row is one line: the rows-chunk and row estimates (contain-intrinsic-size)
	// are set from this height.
	const heights = await page
		.getByTestId('task-list')
		.locator('.trow:not(.thead):not(.pinned)')
		.evaluateAll((rows) => rows.filter((row) => !row.querySelector('.tsub')).map((row) => row.getBoundingClientRect().height));
	note(`one-line row heights at 1280 px: ${[...new Set(heights.map((h) => h.toFixed(2)))].join(', ')} px over ${heights.length} rows`);
	expect(heights.length).toBeGreaterThan(0);
	for (const height of heights) expect(height).toBeLessThan(56);
	// No sideways scroll on a phone.
	await page.setViewportSize({ width: 390, height: 800 });
	await expect.poll(() => page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
	await page.setViewportSize({ width: 1280, height: 800 });
	await page.getByTestId('task-notify_owner').scrollIntoViewIfNeeded();
	await shots(page, 'timeline-rows');
});

// Every kind of task, on one run: its row keeps to its id, its mark, its bar and
// its status, and its panel holds what the row used to say.
const CHILD = `rows_child_${STAMP}`;
const KINDS = `rows_${STAMP}`;
const child =
	[
		'apiVersion: orkstack/v1',
		'kind: Orkflow',
		`name: ${CHILD}`,
		'version: "0.1.0"',
		'description: The child a composed task starts.',
		'tasks:',
		...shell('hello', [], 'echo child says hello')
	].join('\n') + '\n';
const kinds =
	[
		'apiVersion: orkstack/v1',
		'kind: Orkflow',
		`name: ${KINDS}`,
		'version: "0.1.0"',
		'description: One task of every kind.',
		'inputs:',
		'  parts:',
		'    type: array',
		'tasks:',
		...shell('build', [], 'echo built'),
		'  - id: nap',
		'    sleep:',
		'      seconds: 1',
		'  - id: compose',
		`    uses: orkflow:${CHILD}@0.1.0`,
		'  - id: fan',
		'    each:',
		"      over: '{{ .inputs.parts }}'",
		'      as: part',
		'      max_items: 10',
		'      max_parallel: 2',
		'    uses: shell',
		'    network: none',
		'    with:',
		'      op: exec',
		'      command: [sh, -c, echo converting]',
		'  - id: gate',
		'    needs: [build]',
		'    await:',
		'      timeout_seconds: 600',
		...shell('after', ['nap', 'compose'], 'echo after', ['    join: none_failed']),
		...shell('boom', ['gate', 'fan', 'after'], 'exit 1'),
		...shell('handler', ['boom'], 'echo handled', ['    join: any_failed']),
		// Not a failure handler: a failing run never starts it.
		...shell('then', ['boom'], 'echo never'),
		// Nor this sleep: its panel still says how long it would have slept.
		'  - id: rest',
		'    needs: [boom]',
		'    sleep:',
		'      seconds: 30'
	].join('\n') + '\n';

test('every kind of task keeps its row to its id and status, and its panel says the rest', async ({ page }) => {
	await rpc('OrkflowService/ApplyOrkflow', { yaml: child });
	await rpc('OrkflowService/ApplyOrkflow', { yaml: kinds });
	const run = (await rpc<{ run: { id: string } }>('RunService/SubmitRun', { orkflowName: KINDS, input: { data: { parts: ['a', 'b', 'c'] } } })).run.id;
	await open(page, run);

	// Live: a task not yet started says what it waits on, on its panel only.
	await expect(page.getByTestId('task-gate-status')).toHaveText(/Awaiting/i, { timeout: 120_000 });
	await expect(page.getByTestId('task-boom')).not.toContainText('Waiting for');
	await selectTask(page, 'boom');
	await expect(page.getByTestId('task-panel').getByTestId('task-boom-waits-for')).toContainText('gate');
	await rpc('RunService/ResolveAwait', { runId: run, taskId: 'gate', valuesJson: '{}' });
	expect(await terminal(run)).toBe('STATUS_FAILED');
	await page.reload();
	await expect(page.getByTestId('run-status')).toHaveText('Failed');

	// Rows: the id and the status, and nothing under them but `never started`.
	const ids = ['build', 'nap', 'compose', 'fan', 'gate', 'after', 'boom', 'handler'];
	for (const id of ids) {
		await expect(page.getByTestId(`task-${id}`).locator('.tsub'), `${id} has no second line`).toHaveCount(0);
	}
	await expect(page.getByTestId('task-then-status-note')).toHaveText('never started');
	// What a row shows: everything but the words only a screen reader hears.
	const rowsText = (
		await page
			.getByTestId('task-list')
			.locator('.trow')
			.evaluateAll((rows) =>
				rows.map((row) => {
					const shown = row.cloneNode(true) as HTMLElement;
					for (const sr of shown.querySelectorAll('.sr')) sr.remove();
					return shown.textContent ?? '';
				})
			)
	).join('\n');
	for (const words of ['shell', 'awaited task', 'sleeps', 'sleeping task', 'composed task', 'fan-out', CHILD, 'child run', 'items', 'at a time', 'runs unless a need failed', 'failure handler', 'Orker']) {
		expect(rowsText, `no row shows "${words}"`).not.toContain(words);
	}
	// What a screen reader hears of a row: its id, and its kind where the mark is not an activity's.
	for (const [id, kind] of [['gate', 'awaited task'], ['nap', 'sleeping task'], ['compose', 'composed task'], ['fan', 'fan-out']]) {
		const heard = await page.getByTestId(`task-${id}`).ariaSnapshot();
		expect(heard, `${id} is heard by its id`).toContain(`"${id}"`);
		expect(heard, `${id} is heard as ${kind}`).toContain(kind);
	}
	const build = await page.getByTestId('task-build').ariaSnapshot();
	for (const kind of ['awaited task', 'sleeping task', 'composed task', 'fan-out']) {
		expect(build, `an activity task is not heard as ${kind}`).not.toContain(kind);
	}
	await shots(page, 'kinds-rows');

	const panel = page.getByTestId('task-panel');
	// A container task: its image and its Orker.
	await selectTask(page, 'build');
	await expect(panel.getByTestId('run-image')).toContainText('activity-shell');
	await expect(panel.getByTestId('task-build-card-orker')).not.toBeEmpty();
	// A sleeping task: how long it slept.
	await selectTask(page, 'nap');
	await expect(page.getByTestId('task-nap-sleep')).toBeVisible();
	// A sleep that never started: its length, which its state line does not say.
	await selectTask(page, 'rest');
	await expect(page.getByTestId('task-rest-sleep-state')).toHaveText('Canceled before it started sleeping');
	await expect(page.getByTestId('task-rest-sleep-length')).toHaveText('30s');
	// A composed task: the Orkflow it ran, and the child run it started.
	await selectTask(page, 'compose');
	await expect(page.getByTestId('task-compose-child-orkflow')).toHaveText(`${CHILD}@0.1.0`);
	await expect(page.getByTestId('task-compose-child-link')).toHaveAttribute('href', /\/runs\/ork-/);
	// A fan-out: its items, and how many run at a time.
	await selectTask(page, 'fan');
	await expect(page.getByTestId('task-fan-each-parallel')).toHaveText('2 at a time');
	// An awaited task: how it was resolved.
	await selectTask(page, 'gate');
	await expect(page.getByTestId('task-gate-await-state')).toContainText('Completed');
	// A join that is not the default, in words with the needs in its tip.
	await selectTask(page, 'after');
	await expect(panel.getByTestId('task-after-join')).toHaveText('runs unless a need failed');
	await expect(panel.getByTestId('task-after-join')).toHaveAttribute('data-tip', /nap.*compose|compose.*nap/);
	// A failure handler: its join says so.
	await selectTask(page, 'handler');
	await expect(panel.getByTestId('task-handler-join')).toHaveText('failure handler, any need failed');
	await shots(page, 'kinds-panel-handler');
	// The failed task: its panel is the failure's, with its join absent (the default).
	await selectTask(page, 'boom');
	await expect(page.getByTestId('task-boom-error')).toBeVisible();
	await expect(page.getByTestId('task-boom-join')).toHaveCount(0);
	note(`kinds ${run}: every row kept to its id and status; each panel said the rest`);
});

test('Finished is said for the run and for each task, and a live task has it before the run ends', async ({ page }) => {
	await rpc('OrkflowService/ApplyOrkflow', { yaml: slow });
	const run = (await rpc<{ run: { id: string } }>('RunService/SubmitRun', { orkflowName: SLOW })).run.id;
	await open(page, run);
	await expect(page.getByTestId('run-status')).toHaveText('Running');
	// The ring is blue while the run runs.
	const liveRing = await page.getByTestId('run-progress').locator('.val').evaluate((el) => getComputedStyle(el).stroke);
	const runBlue = await page.evaluate(() => {
		const probe = document.createElement('i');
		probe.style.color = 'var(--run)';
		document.body.append(probe);
		const color = getComputedStyle(probe).color;
		probe.remove();
		return color;
	});
	expect(liveRing).toBe(runBlue);
	await expect(page.getByTestId('task-quick-status')).toHaveText('Succeeded', { timeout: 120_000 });
	// Still running, with no reload: the task knows when it finished, the run does not yet.
	await selectTask(page, 'quick');
	await expect(page.getByTestId('task-quick-finished')).toHaveText(/\d\d:\d\d:\d\d/);
	await expect(page.getByTestId('run-status')).toHaveText('Running');
	await expect(page.getByTestId('run-finished')).toHaveCount(0);
	await shots(page, 'finished-live');
	expect(await terminal(run)).toBe('STATUS_SUCCEEDED');
	await expect(page.getByTestId('run-finished')).toBeVisible({ timeout: 30_000 });

	// A finished run: the ring is green here and on the Runs list, which shares it.
	await open(page, run);
	const stroke = (at: ReturnType<Page['getByTestId']>) => at.locator('.val').evaluate((el) => getComputedStyle(el).stroke);
	const token = (name: string) =>
		page.evaluate((name) => {
			const probe = document.createElement('i');
			probe.style.color = `var(${name})`;
			document.body.append(probe);
			const color = getComputedStyle(probe).color;
			probe.remove();
			return color;
		}, name);
	// The ring's stroke follows the scheme once the page has restyled: polled
	// until it equals the token, never read once right after the switch.
	const ringIsOk = async () => {
		const [ring, ok] = [await stroke(page.getByTestId('run-progress')), await token('--ok-mark')];
		return ring === ok ? 'the ok mark' : `${ring}, not --ok-mark ${ok}`;
	};
	await expect.poll(ringIsOk).toBe('the ok mark');
	await page.emulateMedia({ colorScheme: 'dark' });
	await expect.poll(ringIsOk).toBe('the ok mark');
	await page.emulateMedia({ colorScheme: 'light' });

	// A finished run: the header says it, and so does a task's panel.
	await open(page, finished);
	await expect(page.getByTestId('run-finished')).toContainText(/\d\d:\d\d:\d\d/);
	await selectTask(page, 'step_4');
	await expect(page.getByTestId('task-step_4-finished')).toHaveText(/\d\d:\d\d:\d\d/);
	// Not per row: selected or not, a row has no finish of its own.
	await expect(page.getByTestId('task-step_5').getByTestId('task-step_5-finished')).toHaveCount(0);
	// A skipped task has one too, though it never started.
	await selectTask(page, 'notify_owner');
	await expect(page.getByTestId('task-notify_owner-finished')).toHaveText(/\d\d:\d\d:\d\d/);
});

test('Edit goes to the editor on the run\'s version, and is neutral', async ({ page }) => {
	await rpc('OrkflowService/ApplyOrkflow', { yaml: orkflow('0.2.0') });
	await open(page, finished);
	const edit = page.getByTestId('run-edit');
	await expect(edit).toHaveAttribute('data-tip', 'Edit from 0.1.0');
	await expect(edit.locator('use')).toHaveAttribute('href', '#i-edit');
	await expect(edit).toHaveClass(/\bbtn\b/);
	await expect(edit).not.toHaveClass(/btn-(primary|quiet)/);
	await expect(page.locator('.btn-primary:visible')).toHaveCount(1);
	await shots(page, 'run-header');
	await edit.click();
	await expect(page).toHaveURL(new RegExp(`/orkflows/${ORKFLOW}\\?.*tab=edit`));
	expect(new URL(page.url()).searchParams.get('version')).toBe('0.1.0');
	// A newer head shows the editor's existing notice: it forks forward from this version.
	await expect(page.getByTestId('editor-fork-notice')).toContainText('0.1.0');
});

test('the version plate names the run\'s version alone and opens it on the Orkflow\'s page', async ({ page }) => {
	await open(page, finished);
	const plate = page.getByTestId('run-version-link');
	await expect(plate).toContainText('0.1.0');
	await expect(page.getByTestId('run-versions')).toHaveCount(0);
	await plate.click();
	await expect(page).toHaveURL(new RegExp(`/orkflows/${ORKFLOW}\\?version=0\\.1\\.0`));
	await expect(page.getByTestId('orkflow-version')).toContainText('0.1.0');
});
