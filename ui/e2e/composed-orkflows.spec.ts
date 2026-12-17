import { expect, test, type Page } from './test';
import { selectTask } from './uiHelpers';
import { mkdirSync, readFileSync } from 'node:fs';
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
	repoRoot,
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
import { fillYaml } from './yaml';

/** This spec's own bucket (harness.ts ownBucket), created in beforeAll and removed in afterAll. */
const BUCKET = ownBucket('composed-orkflows');

// Composed Orkflows against a real engine, Orker, Temporal and MinIO
// (docs/DSL.md "Composition"): a composed task's card names its pinned child
// and links its child run the moment TASK_STARTED arrives, rolling the
// child's tasks up live from the child's own stream; the child's page names
// its parent and the parent lists its children; declared outputs are the run
// output and a downstream task reads them; a failed child fails the parent's
// task with its reason and a link; cancelling the parent cancels the child;
// the Orkflow page shows the child reference, its digest and the outputs; and
// apply shows composition issues on the fields they concern.
const ENGINE = 'http://127.0.0.1:18631';
// The engine serves the UI (harness.ts uiEnv), so the page's origin is its own.
const UI = ENGINE;
const TEMPORAL_NAMESPACE = temporalNamespace('composed-orkflows');
const STAMP = Date.now().toString(36);
const NS = `compose_${STAMP}`;
const PROOF_DIR = process.env.ORK_PROOF_DIR
	? path.join(process.env.ORK_PROOF_DIR, 'composed-orkflows')
	: path.join(uiDir, 'test-results', 'composed-orkflows');
const out = proofOut(PROOF_DIR);
const note = noteTo(out('transcript.txt'));

const rpc = <T>(method: string, body: unknown): Promise<T> => callEngine<T>(ENGINE, method, body);
const shot = (page: Page, name: string) => page.screenshot({ path: out(name), fullPage: true });

const example = (file: string) => readFileSync(path.join(repoRoot, 'internal', 'dsl', 'testdata', 'orkflows', file), 'utf8');

// The top of a three-level chain: chain_top composes composed_release, which
// composes release_block.
const chainTop = `apiVersion: orkstack/v1
kind: Orkflow
name: chain_top
version: "0.1.0"
tasks:
  - id: release
    uses: orkflow:composed_release@0.1.0
`;
// A child whose one task fails, and a parent composing it.
const failingBlock = `apiVersion: orkstack/v1
kind: Orkflow
name: failing_block
version: "0.1.0"
outputs:
  digest: '{{ .tasks.attest.output.value }}'
tasks:
  - id: attest
    uses: shell
    timeout_seconds: 120
    with:
      op: exec
      command: ["sh", "-c", "echo attest failed >&2; exit 1"]
`;
const failingParent = `apiVersion: orkstack/v1
kind: Orkflow
name: composed_failing
version: "0.1.0"
tasks:
  - id: release
    uses: orkflow:failing_block@0.1.0
`;
// A child that sleeps until it is cancelled, and a parent composing it.
const slowBlock = `apiVersion: orkstack/v1
kind: Orkflow
name: slow_block
version: "0.1.0"
tasks:
  - id: wait
    uses: shell
    timeout_seconds: 600
    with:
      op: exec
      command: ["sh", "-c", "sleep 600"]
`;
const slowParent = `apiVersion: orkstack/v1
kind: Orkflow
name: composed_slow
version: "0.1.0"
tasks:
  - id: release
    uses: orkflow:slow_block@0.1.0
`;

// A child that takes a file and gives one back, and a parent that passes it
// one and uses what it returns (docs/DSL.md "Passing artifacts to a child
// run").
const trainBlock = `apiVersion: orkstack/v1
kind: Orkflow
name: train_block
version: "0.1.0"
inputs:
  dataset:
    type: artifact
    required: true
outputs:
  model:
    artifact: fit/model.bin
tasks:
  - id: fit
    uses: shell
    timeout_seconds: 120
    with:
      op: exec
      command: ["sh", "-c", 'wc -c < {{ artifact "_inputs/dataset" | sh }} > /orkstack/output/artifacts/model.bin']
`;
const artifactParent = `apiVersion: orkstack/v1
kind: Orkflow
name: composed_train
version: "0.1.0"
tasks:
  - id: build
    uses: shell
    timeout_seconds: 120
    with:
      op: exec
      command: ["sh", "-c", "printf dataset > /orkstack/output/artifacts/dataset.tar"]
  - id: train
    uses: orkflow:train_block@0.1.0
    needs: [build]
    artifacts:
      dataset: build/dataset.tar
  - id: publish
    uses: shell
    timeout_seconds: 120
    needs: [train]
    with:
      op: exec
      command: ["sh", "-c", 'cat {{ artifact "train/model" | sh }}']
`;

test.beforeAll(async () => {
	ensureBucket(BUCKET);
	mkdirSync(PROOF_DIR, { recursive: true });
	if (!(await temporalReachable())) throw new Error(`Temporal is not reachable on ${temporalAddress()}`);
	if (!(await tcpOpen(9000))) throw new Error('MinIO is not reachable on 127.0.0.1:9000');
	if (await tcpOpen(18631)) throw new Error('port 18631 already in use');

	ensureActivityImages();

	const cluster = clusterEnv(TEMPORAL_NAMESPACE);
	spawnLogged(out('engine.log'), bin('ork'), [], {
		...catalogEnv, ...cluster, ...storeEnv(BUCKET), ...uiEnv(), ORK_HTTP_ADDR: '127.0.0.1:18631'
	});
	spawnLogged(out('orker.log'), bin('orker'), [], { ...cluster, ...storeEnv(BUCKET), ...orkerEnv('composed-orkflows') });
	await waitForEngine(ENGINE);
	await waitFor('UI', async () => (await fetch(`${UI}/_app/version.json`)).ok);
	await waitFor('the default pool reports a live Orker', async () => {
		const answer = await rpc<{ pools?: { liveOrkerCount?: number }[] }>('NamespaceService/ListPools', {});
		return (answer.pools ?? []).some((pool) => (pool.liveOrkerCount ?? 0) > 0);
	});
	await rpc('NamespaceService/CreateNamespace', { namespace: { name: NS, description: 'composed orkflows' } });
	// The child first: a composed task resolves its child at apply.
	for (const yaml of [example('release_block.ork.yaml'), example('composed_release.ork.yaml'), chainTop, failingBlock, failingParent, slowBlock, slowParent, trainBlock, artifactParent]) {
		await rpc('OrkflowService/ApplyOrkflow', { yaml, namespace: NS });
	}
	note(`namespace ${NS}, orkflows release_block@0.1.0 and composed_release@0.1.0, engine ${ENGINE}, ui ${UI}`);
});

// Cleanup stops exactly the processes this spec started, by handle
// (killStarted), never by name or pattern.
test.afterAll(async () => {
	await killStarted();
	removeBucket(BUCKET);
});

async function submit(name: string): Promise<string> {
	const resp = await rpc<{ run: { id: string } }>('RunService/SubmitRun', { orkflowName: name, namespace: NS });
	return resp.run.id;
}

// A composed task's panel, and the child link in it, stays open while the task
// is live or selected. When the run goes on past it (composed_release's
// announce), the page's own choice follows the next live task and the
// finished task's panel closes, so the task is chosen first: its link then
// stays put whatever the run does next.
async function childRunId(page: Page, taskId: string): Promise<string> {
	await selectTask(page, taskId);
	const link = page.getByTestId(`task-${taskId}-child-link`);
	await expect(link).toBeVisible({ timeout: 120_000 });
	return ((await link.textContent()) ?? '').trim();
}

test('a composed task links to its child run and rolls up its tasks live', async ({ page }) => {
	// F-ui-perf-9: a composed card reads its child and opens its socket only
	// once it is on screen. A short viewport keeps the card below the fold
	// until it is scrolled to.
	await page.setViewportSize({ width: 1280, height: 360 });
	const childReads: string[] = [];
	const childSockets: string[] = [];
	page.on('request', (request) => {
		if (request.url().endsWith('/orkstack.v1.RunService/GetRun')) {
			childReads.push(JSON.parse(request.postData() ?? '{}').runId ?? '');
		}
	});
	page.on('websocket', (socket) => childSockets.push(socket.url()));
	const runId = await submit('composed_release');
	// A short window keeps the child panel below the fold whatever the page
	// above the task list grows to: the graph, the facts and the cards.
	await page.setViewportSize({ width: 1280, height: 400 });
	await page.goto(`${UI}/runs/${runId}?ns=${NS}`);
	await expect(page.getByTestId('task-release-child')).toBeAttached();
	await expect(page.getByTestId('task-release-child-orkflow')).toHaveText('release_block@0.1.0');
	const link = page.getByTestId('task-release-child-link');
	await expect(link).toBeAttached({ timeout: 120_000 });
	const childId = ((await link.textContent()) ?? '').trim();
	expect(childId).toMatch(/^ork-[0-7][0-9a-hjkmnp-tv-z]{25}$/);
	// The panel links to the child; its row stays its id, its bar and its status.
	await expect(link).toHaveAttribute('href', new RegExp(`/runs/${childId}\\?`));
	await expect(page.getByTestId('task-release')).not.toContainText(childId);
	await expect(page.getByTestId('task-release-child')).not.toBeInViewport();
	expect(childReads.filter((id) => id === childId), 'no child read before the card is seen').toHaveLength(0);
	expect(childSockets.filter((url) => url.includes(`/ws/runs/${childId}?`)), 'no child socket before the card is seen').toHaveLength(0);
	await expect(page.getByTestId('task-release-child')).toHaveAttribute('data-following', 'idle');
	await page.getByTestId('task-release-child').scrollIntoViewIfNeeded();
	await expect(page.getByTestId('task-release-child')).toHaveAttribute('data-following', 'read', { timeout: 30_000 });
	expect(childReads.filter((id) => id === childId).length >= 1).toBe(true);
	expect(childSockets.filter((url) => url.includes(`/ws/runs/${childId}?`)).length <= 1).toBe(true);
	note(`composed card below the fold: 0 child reads and 0 child sockets until scrolled to; then ${childReads.filter((id) => id === childId).length} read(s)`);
	await page.setViewportSize({ width: 1280, height: 720 });
	// Chosen, so its panel stays once the page has moved on to the next task.
	await selectTask(page, 'release');
	await page.getByTestId('task-release-child').scrollIntoViewIfNeeded();
	await expect(page.getByTestId('task-release-child-task-sign-status')).toHaveText('Succeeded', { timeout: 120_000 });
	await expect(page.getByTestId('task-release-child-task-publish-status')).toHaveText('Succeeded', { timeout: 120_000 });
	await expect(page.getByTestId('task-release-child-rollup')).toHaveText('2 tasks: 2 succeeded');
	await expect(page.getByTestId('task-release-child-status')).toHaveText('Succeeded', { timeout: 120_000 });
	await expect(page.getByTestId('run-status')).toHaveText('Succeeded', { timeout: 120_000 });
	note(`run ${runId}: release started child ${childId}; the roll-up turned 2 tasks SUCCEEDED`);
	await shot(page, 'screenshot-child-rollup.png');
});

test('the child run names its parent and the parent lists its children', async ({ page }) => {
	const runId = await submit('composed_release');
	await page.goto(`${UI}/runs/${runId}?ns=${NS}`);
	const childId = await childRunId(page, 'release');
	await page.getByTestId('task-release-child-link').click();
	await page.waitForURL(new RegExp(`/runs/${childId}`));
	await expect(page.getByTestId('run-origin-kind')).toHaveText('Parent run');
	// The link names the parent in its short form (first four and last six characters).
	await expect(page.getByTestId('run-origin-link')).toHaveText(`${runId.slice(0, 4)}…${runId.slice(-6)}`);
	await expect(page.getByTestId('run-origin-link')).toHaveAttribute('href', `/runs/${runId}?ns=${NS}`);
	await shot(page, 'screenshot-child-origin.png');
	await page.getByTestId('run-origin-link').click();
	await page.waitForURL(new RegExp(`/runs/${runId}`));
	// O1: Child runs is the runs list filtered to this run's children, and
	// its CLI equivalent is the same two filters. (The run page no longer
	// prints that command; the filtered list's own header popover does.)
	await page.getByTestId('run-children-link').click();
	await page.waitForURL(/\/runs\?/);
	expect(new URL(page.url()).searchParams.getAll('filter')).toEqual([`origin.id=${runId}`, 'origin.kind=PARENT_RUN']);
	await page.getByTestId('runs-cli-trigger').click();
	await expect(page.getByTestId('runs-cli-command-0')).toContainText(`run list`);
	await expect(page.getByTestId('runs-cli-command-0')).toContainText(`-F origin.kind=PARENT_RUN`);
	await expect(page.getByTestId('runs-cli-command-0')).toContainText(`-F origin.id=${runId}`);
	await page.keyboard.press('Escape');
	await expect(page.getByTestId(`run-row-${childId}`)).toBeVisible({ timeout: 30_000 });
	await expect(page.locator('tr[data-testid^="run-row-"]')).toHaveCount(1);
	note(`child ${childId} names parent ${runId}; the parent's Child runs list shows it`);
	await shot(page, 'screenshot-children-list.png');
});

test('a grandchild links its root run beside its parent, and a child of the root only its parent', async ({ page }) => {
	const short = (id: string) => `${id.slice(0, 4)}…${id.slice(-6)}`;
	const rootId = await submit('chain_top');
	await page.goto(`${UI}/runs/${rootId}?ns=${NS}`);
	await expect(page.getByTestId('run-origin-kind')).toHaveText('Submit');
	await expect(page.getByTestId('run-origin-root-link')).toHaveCount(0);

	// The root's own child: its parent is its root, so one link says both.
	const parentId = await childRunId(page, 'release');
	await page.getByTestId('task-release-child-link').click();
	await page.waitForURL(new RegExp(`/runs/${parentId}`));
	await expect(page.getByTestId('run-origin-link')).toHaveText(short(rootId));
	await expect(page.getByTestId('run-origin-root-kind')).toHaveCount(0);
	await expect(page.getByTestId('run-origin-root-link')).toHaveCount(0);
	// The composed task, its Orkflow, and what started the root, whose Orkflow
	// is the parent's and is not named twice.
	await expect(page.getByTestId('run-origin-parent-task')).toHaveText('task release of chain_top@0.1.0');
	await expect(page.getByTestId('run-origin-root-orkflow')).toHaveCount(0);
	await expect(page.getByTestId('run-origin-root-started')).toHaveText('started by submit');

	// The grandchild, three levels down: its parent and, separately, its root.
	// Waiting for the middle run to end before selecting release keeps the
	// click off a task list that is re-laying out as auto-selection moves on
	// to announce; the link is still there to click once the run has ended.
	await expect(page.getByTestId('run-status')).toHaveText('Succeeded', { timeout: 120_000 });
	const leafId = await childRunId(page, 'release');
	await expect(page.getByTestId('task-release-child-link')).toBeVisible();
	await page.getByTestId('task-release-child-link').click();
	await page.waitForURL(new RegExp(`/runs/${leafId}`));
	await expect(page.getByTestId('run-origin-kind')).toHaveText('Parent run');
	await expect(page.getByTestId('run-origin-link')).toHaveText(short(parentId));
	await expect(page.getByTestId('run-origin-link')).toHaveAttribute('href', `/runs/${parentId}?ns=${NS}`);
	await expect(page.getByTestId('run-origin-root-kind')).toHaveText('Root run');
	await expect(page.getByTestId('run-origin-root-link')).toHaveText(short(rootId));
	await expect(page.getByTestId('run-origin-root-link')).toHaveAttribute('href', `/runs/${rootId}?ns=${NS}`);
	await expect(page.getByTestId('run-origin-parent-task')).toHaveText('task release of composed_release@0.1.0');
	await expect(page.getByTestId('run-origin-root-orkflow')).toHaveText('of chain_top@0.1.0');
	await expect(page.getByTestId('run-origin-root-started')).toHaveText('started by submit');
	await shot(page, 'screenshot-root-run.png');
	await page.setViewportSize({ width: 360, height: 800 });
	await expect(page.getByTestId('run-origin-root-link')).toBeVisible();
	expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth), 'no sideways scroll at 360 px').toBe(true);
	await shot(page, 'screenshot-root-run-phone.png');
	// The longest names a child can hold wrap too.
	await page.getByTestId('run-origin-parent-task').evaluate((el) => {
		for (const mono of el.querySelectorAll('span')) mono.textContent = 'n'.repeat(200);
	});
	expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth), 'long names wrap at 360 px').toBe(true);
	await page.setViewportSize({ width: 1280, height: 800 });

	await page.getByTestId('run-origin-root-link').click();
	await page.waitForURL(new RegExp(`/runs/${rootId}`));
	await expect(page.getByTestId('run-origin-kind')).toHaveText('Submit');
	note(`leaf ${leafId} names parent ${parentId} and root ${rootId}`);

	// From the root, Chain runs is one list of every run below it.
	await page.getByTestId('run-chain-link').click();
	await page.waitForURL(/\/runs\?/);
	expect(new URL(page.url()).searchParams.getAll('filter')).toEqual([`origin.root_run_id=${rootId}`]);
	await expect(page.getByTestId(`run-row-${parentId}`)).toBeVisible({ timeout: 30_000 });
	await expect(page.getByTestId(`run-row-${leafId}`)).toBeVisible({ timeout: 30_000 });
	await expect(page.locator('tr[data-testid^="run-row-"]')).toHaveCount(2);
	await shot(page, 'screenshot-chain-list.png');
});

test('declared outputs are the run output and a downstream task read them', async ({ page }) => {
	const runId = await submit('composed_release');
	await page.goto(`${UI}/runs/${runId}?ns=${NS}`);
	await expect(page.getByTestId('run-status')).toHaveText('Succeeded', { timeout: 120_000 });
	await expect(page.getByTestId('run-output-kind')).toHaveText('Outputs');
	const mark = page.getByTestId('run-output-mark');
	await expect(mark).toContainText('declared');
	await expect(mark).not.toContainText('not declared');
	await expect(mark).toContainText('This Orkflow declares its outputs, and these are their values.');
	await page.setViewportSize({ width: 1280, height: 800 });
	for (const theme of ['light', 'dark'] as const) {
		await page.emulateMedia({ colorScheme: theme });
		await page.getByTestId('run-outputs').screenshot({ path: out(`screenshot-outputs-declared-${theme}.png`) });
	}
	await page.emulateMedia({ colorScheme: 'light' });
	await expect(page.getByTestId('run-output')).toContainText('"digest": "sha256:', { timeout: 60_000 });
	const output = (await page.getByTestId('run-output').textContent()) ?? '';
	const digest = /"digest": "(sha256:[0-9a-f]{64})"/.exec(output)?.[1] ?? '';
	expect(digest).not.toBe('');
	await selectTask(page, 'announce');
	await expect(page.getByTestId('task-log-announce')).toContainText(`released ${digest} at https://registry.example/records/${digest}`, {
		timeout: 60_000
	});
	note(`run ${runId}: Run.output digest ${digest}; announce printed it`);
	await shot(page, 'screenshot-declared-outputs.png');
});

test('a failed child fails the parent task with its reason and a link', async ({ page }) => {
	const runId = await submit('composed_failing');
	await page.goto(`${UI}/runs/${runId}?ns=${NS}`);
	await expect(page.getByTestId('run-status')).toHaveText('Failed', { timeout: 120_000 });
	await expect(page.getByTestId('task-release-error')).toContainText('CHILD_RUN_FAILED');
	await expect(page.getByTestId('task-release-error')).toContainText('(failing_block@0.1.0) failed');
	await expect(page.getByTestId('task-release-child-link')).toBeVisible();
	await page.getByTestId('task-release-child').scrollIntoViewIfNeeded();
	await expect(page.getByTestId('task-release-child-task-attest-status')).toHaveText('Failed', { timeout: 60_000 });
	note(`run ${runId}: release FAILED CHILD_RUN_FAILED naming failing_block@0.1.0`);
	await shot(page, 'screenshot-child-failed.png');
});

test('cancelling the parent cancels the child', async ({ page }) => {
	const runId = await submit('composed_slow');
	await page.goto(`${UI}/runs/${runId}?ns=${NS}`);
	const childId = await childRunId(page, 'release');
	await page.getByTestId('task-release-child').scrollIntoViewIfNeeded();
	await expect(page.getByTestId('task-release-child-task-wait-status')).toHaveText('Running', { timeout: 120_000 });
	// A running composed run offers the most actions a run can: at every width
	// its name still shows whole, beside or above them, and nothing covers it.
	for (const width of [390, 1120, 1280, 1366, 1440, 1639, 1640, 1920]) {
		await page.setViewportSize({ width, height: 800 });
		const header = await page.getByTestId('run-header').evaluate((h) => {
			const box = (id: string) => h.querySelector(`[data-testid="${id}"]`)!.getBoundingClientRect();
			const name = h.querySelector<HTMLElement>('[data-testid="pinned-orkflow-link"]')!;
			const status = box('run-status');
			const actions = [...h.querySelectorAll('.rh-actions > *')].map((a) => a.getBoundingClientRect()).filter((a) => a.width > 0 && a.height > 0);
			return {
				name: name.clientWidth || name.getBoundingClientRect().width,
				cut: name.scrollWidth > name.clientWidth && name.clientWidth > 0,
				covered: actions.some((a) => a.left < status.right && a.right > status.left && a.top < status.bottom && a.bottom > status.top)
			};
		});
		expect(header.name, `the run's name is drawn at ${width} px`).toBeGreaterThan(100);
		expect(header.cut, `the run's name is not cut at ${width} px`).toBe(false);
		expect(header.covered, `no action covers the status at ${width} px`).toBe(false);
	}
	await page.setViewportSize({ width: 1280, height: 720 });
	await page.getByTestId('cancel-run').click();
	await expect(page.getByTestId('cancel-run-confirm')).toBeVisible();
	await page.getByTestId('cancel-run-accept').click();
	await expect(page.getByTestId('run-status')).toHaveText('Canceled', { timeout: 120_000 });
	await expect(page.getByTestId('task-release-status')).toHaveText('Canceled');
	const child = await rpc<{ run: { status: string } }>('RunService/GetRun', { runId: childId, namespace: NS });
	expect(child.run.status).toBe('STATUS_CANCELED');
	note(`run ${runId} canceled; child ${childId} ended ${child.run.status}`);
	await shot(page, 'screenshot-cancel-parent.png');
});

test('the Orkflow page shows the child reference, its digest and the outputs', async ({ page }) => {
	await page.goto(`${UI}/orkflows/composed_release?ns=${NS}`);
	await expect(page.getByTestId('task-child-link-release')).toHaveText('orkflow release_block@0.1.0');
	await expect(page.getByTestId('task-child-digest-release')).toHaveText(/^sha256:[0-9a-f]{12}…[0-9a-f]{6}$/);
	// The node's line fits its box: the name gives way, the pinned version
	// stays whole, and the full reference is the line's title.
	const ref = page.getByTestId('dag-node-release-orkflow');
	await expect(ref.locator('title')).toHaveText('orkflow release_block@0.1.0');
	expect(await ref.evaluate((el) => el.lastChild?.textContent)).toBe('orkflow relea…@0.1.0');
	await expect(page.getByTestId('orkflow-output-digest')).toContainText('{{ .tasks.release.output.digest }}');
	await shot(page, 'screenshot-orkflow-page.png');
	await page.getByTestId('task-child-link-release').click();
	await page.waitForURL(/\/orkflows\/release_block/);
	await expect(page.getByTestId('orkflow-output-url')).toBeVisible();
	await page.goto(`${UI}/orkflows/failing_block?ns=${NS}`);
	await expect(page.getByTestId('orkflow-output-digest')).toBeVisible();
	await page.goto(`${UI}/orkflows/slow_block?ns=${NS}`);
	await expect(page.getByTestId('orkflow-outputs-none')).toBeVisible();
});

test('apply shows composition issues on the uses line', async ({ page }) => {
	await page.goto(`${UI}/orkflows/+new?ns=${NS}`);
	await fillYaml(page, 'apply-yaml', `apiVersion: orkstack/v1
kind: Orkflow
name: composed_issues
version: "1.0.0"
tasks:
  - id: release
    uses: orkflow:release_block@9.9.9
`);
	await page.getByTestId('apply-validate').click();
	const unknown = page.locator('[data-testid="apply-validation-issue"][data-field="tasks[0].uses"]');
	await expect(unknown).toHaveAttribute('data-severity', 'error');
	await expect(unknown).toContainText('has no version "9.9.9"');
	await expect(unknown).toContainText('(versions: 0.1.0 (current))');

	await fillYaml(page, 'apply-yaml', `apiVersion: orkstack/v1
kind: Orkflow
name: composed_issues
version: "1.0.0"
tasks:
  - id: release
    uses: orkflow:release_block@0.1.0
    with:
      image: x
      extra: why
  - id: after
    uses: shell
    needs: [release]
    with:
      op: exec
      command: ["echo", "{{ .tasks.release.output.digets }}"]
`);
	await page.getByTestId('apply-validate').click();
	const undeclared = page.locator('[data-testid="apply-validation-issue"][data-field="tasks[0].with.extra"]');
	await expect(undeclared).toHaveAttribute('data-severity', 'warning');
	await expect(undeclared).toContainText('is not an input of release_block@0.1.0');
	const output = page.locator('[data-testid="apply-validation-issue"][data-field="tasks[1].with.command[1]"]');
	await expect(output).toHaveAttribute('data-severity', 'error');
	await expect(output).toContainText('declares no output "digets" (outputs: digest, url)');
	await shot(page, 'screenshot-apply-composition-issues.png');
});

test('a composed task passes its child a file and gets one back, each a download', async ({ page }) => {
	const runId = await submit('composed_train');
	await page.goto(`${UI}/runs/${runId}?ns=${NS}`);
	await expect(page.getByTestId('run-status')).toHaveText('Succeeded', { timeout: 180_000 });
	const childId = await childRunId(page, 'train');
	// The composed row: what it passed, and what its child returned.
	const passedIn = page.getByTestId('task-train-passed-in-dataset');
	await expect(passedIn).toHaveText('dataset');
	await expect(passedIn).toHaveAttribute('data-tip', `from run ${runId}, task build (dataset.tar)`);
	// Downloads once the run's artifact records are read: a button then, by
	// role, so the click never lands on the name shown while they load.
	const returned = page.getByRole('button', { name: `Download model, from run ${childId}, task fit (model.bin)` });
	await expect(returned).toBeEnabled({ timeout: 30_000 });
	await expect(returned).toHaveText('model');
	const [download] = await Promise.all([page.waitForEvent('download'), returned.click()]);
	// The UI's downloadFilename adds an extension from the content type.
	expect(download.suggestedFilename()).toMatch(/^model(\.[a-z0-9]+)?$/);
	await shot(page, 'screenshot-composed-artifacts-parent.png');
	// The child's header: what it received and what it returned.
	await page.goto(`${UI}/runs/${childId}?ns=${NS}`);
	const received = page.getByRole('button', { name: `Download dataset, from run ${runId}, task build (dataset.tar)` });
	await expect(received).toBeEnabled({ timeout: 30_000 });
	await expect(received).toHaveText('dataset');
	const [input] = await Promise.all([page.waitForEvent('download'), received.click()]);
	expect(input.suggestedFilename()).toMatch(/^dataset(\.[a-z0-9]+)?$/);
	await expect(page.getByTestId('run-returned-model')).toHaveText('model');
	await shot(page, 'screenshot-composed-artifacts-child.png');
	note(`run ${runId}: train passed dataset to child ${childId} and got model back; both download`);
});
