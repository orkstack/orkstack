import { expect, test, type Page } from './test';
import type { ChildProcess } from 'node:child_process';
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
import { OP, addListFilter, selectOption } from './uiHelpers';

/** This spec's own bucket (harness.ts ownBucket), created in beforeAll and removed in afterAll. */
const BUCKET = ownBucket('orkflow-schedules');

// Orkflow schedules, against a real engine, Orker, Temporal and MinIO: the
// Schedules tab creates a schedule the cluster keeps (next fire times and
// all), refuses a cron expression with the cluster's own words, pauses and
// resumes, fires now and links the run back to the tab, records a refused
// fire, deletes, and the runs list filters to one schedule's runs.
//
// This spec shares its host with other stacks, so it only ever signals the
// processes it started (killStarted), never a name pattern.
const ENGINE = 'http://127.0.0.1:18094';
// The engine serves the UI (harness.ts uiEnv), so the page's origin is its own.
const UI = ENGINE;
const TEMPORAL_NAMESPACE = `${temporalNamespace('schedules')}-ui-schedules`;
const STAMP = Date.now().toString(36);
const NS = `sched-${STAMP}`;
const NAME = 'hello';
const PROOF_DIR = process.env.ORK_PROOF_DIR
	? path.join(process.env.ORK_PROOF_DIR, 'orkflow-schedules')
	: path.join(uiDir, 'test-results', 'orkflow-schedules');
const out = proofOut(PROOF_DIR);
const note = noteTo(out('transcript.txt'));

const rpc = <T>(method: string, body: unknown): Promise<T> => callEngine<T>(ENGINE, method, body);
const shot = (page: Page, name: string) => page.screenshot({ path: out(name), fullPage: true });

let orker: ChildProcess | undefined;
const cluster = clusterEnv(TEMPORAL_NAMESPACE);

function startOrker(): void {
	orker = spawnLogged(out(`orker-${Date.now()}.log`), bin('orker'), [], {
		...cluster,
		...storeEnv(BUCKET),
		...orkerEnv('orkflow-schedules')
	});
}

async function stopOrker(): Promise<void> {
	const child = orker;
	if (!child) return;
	if (child.exitCode === null && !child.signalCode) child.kill('SIGTERM');
	await waitFor('the Orker this spec started to exit', async () => child.exitCode !== null || child.signalCode !== null, 30_000);
	orker = undefined;
}

// Liveness is asked of this spec's own namespace: its pools are exactly the
// ones its orkflow names (main), whereas the shared `default` namespace's
// listing probes every pool every other suite's orkflows ever named.
async function liveOrkers(): Promise<number> {
	const answer = await rpc<{ pools?: { liveOrkerCount?: number }[] }>('NamespaceService/ListPools', { namespace: NS });
	return (answer.pools ?? []).reduce((sum, pool) => sum + (pool.liveOrkerCount ?? 0), 0);
}

function workflow(): string {
	return `apiVersion: orkstack/v1
kind: Orkflow
name: ${NAME}
version: "0.1.0"
description: Orkflow schedules coverage.
tasks:
  - id: work
    uses: shell
    timeout_seconds: 120
    with:
      op: script
      interpreter: sh
      script: |
        printf '{}' > /orkstack/output/values.json
`;
}

/** createSchedule creates a paused schedule over the API, for the scenarios that are not about the form. */
async function createSchedule(name: string, paused = true): Promise<string> {
	const created = await rpc<{ schedule: { id: string } }>('ScheduleService/CreateSchedule', {
		namespace: NS,
		name,
		orkflowName: NAME,
		spec: { cron: ['0 2 * * *'], timezone: 'Europe/Lisbon' },
		paused
	});
	// Listing reads the cluster's visibility index, which lags a create.
	await waitFor(`schedule ${name} to be listed`, async () => {
		const listed = await rpc<{ schedules?: { name: string }[] }>('ScheduleService/ListSchedules', {
			namespace: NS,
			filters: [{ field: 'orkflow_name', op: 'FILTER_OPERATOR_EQUALS', values: [NAME] }]
		});
		return (listed.schedules ?? []).some((row) => row.name === name);
	});
	note(`created schedule ${name} (${created.schedule.id}) over the API`);
	return created.schedule.id;
}

async function openTab(page: Page): Promise<void> {
	await page.goto(`${UI}/orkflows/${NAME}?ns=${NS}&tab=schedules`);
	await expect(page.getByTestId('schedules-scope')).toBeVisible();
}

test.beforeAll(async () => {
	ensureBucket(BUCKET);
	mkdirSync(PROOF_DIR, { recursive: true });
	if (!(await temporalReachable())) throw new Error(`Temporal is not reachable on ${temporalAddress()}`);
	if (!(await tcpOpen(9000))) throw new Error('MinIO is not reachable on 127.0.0.1:9000');
	if (await tcpOpen(18094)) throw new Error('port 18094 already in use');

	ensureActivityImages();

	spawnLogged(out('engine.log'), bin('ork'), [], {
		...catalogEnv,
		...cluster,
		...storeEnv(BUCKET),
		ORK_HTTP_ADDR: '127.0.0.1:18094',
		ORK_ADMIN_ADDR: '127.0.0.1:0',
		...uiEnv()
	});
	startOrker();
	await waitForEngine(ENGINE);
	await waitFor('UI', async () => (await fetch(`${UI}/_app/version.json`)).ok);
	await rpc('NamespaceService/CreateNamespace', { namespace: { name: NS, description: 'orkflow schedules' } });
	await rpc('OrkflowService/ApplyOrkflow', { yaml: workflow(), namespace: NS });
	await waitFor('the default pool reports a live Orker', async () => (await liveOrkers()) > 0);
	note(`temporal namespace ${TEMPORAL_NAMESPACE}, namespace ${NS}, orkflow ${NAME}@0.1.0, engine and ui ${ENGINE}`);
});

test.afterAll(async () => {
	await killStarted();
	removeBucket(BUCKET);
});

test('the Schedules tab creates a schedule and shows its next fire times', async ({ page }) => {
	await openTab(page);
	await expect(page.getByTestId('schedules-scope')).toContainText(
		`Each schedule starts ${NAME} at the times it names. Temporal keeps the schedule; OrkStack stores nothing else about it.`
	);
	await expect(page.getByTestId('schedules-empty')).toBeVisible();
	await page.getByTestId('schedule-name').fill('nightly');
	await page.getByTestId('schedule-cron').fill('0 2 * * *');
	await page.getByTestId('schedule-timezone').fill('Europe/Lisbon');
	await selectOption(page, 'schedule-overlap', 'skip');
	await page.getByTestId('schedule-create-paused').check();
	await page.getByTestId('schedule-create').click();

	const row = page.getByTestId('schedule-row-nightly');
	await expect(row).toBeVisible();
	await expect(page.getByTestId('schedule-row-state-nightly')).toHaveText('paused');
	await expect(page.getByTestId('schedule-row-next-nightly')).toContainText(/T0[12]:00:00Z/);
	await page.getByTestId('schedule-expand-nightly').click();
	const fires = page.getByTestId('schedule-next-fires-nightly').locator('li');
	await expect(fires).toHaveCount(10);
	// 02:00 in Lisbon is 01:00Z in summer time and 02:00Z in winter.
	for (const text of await fires.allTextContents()) {
		expect(text.trim()).toMatch(/^\d{4}-\d{2}-\d{2}T0[12]:00:00Z$/);
	}
	await page.getByTestId('schedule-cli-nightly-trigger').click();
	await expect(page.getByTestId('schedule-cli-nightly-popover').locator('[data-cli-label="Recreate it"]')).toContainText(
		`orkctl schedule create nightly --orkflow ${NAME} --cron '0 2 * * *' --timezone Europe/Lisbon --overlap skip --paused`
	);
	note(`created nightly from the tab: paused, ${await fires.count()} next fire times, first ${(await fires.first().textContent())?.trim()}`);
	await shot(page, 'screenshot-schedules-paused-next-fires.png');
	await page.getByTestId('schedule-cli-nightly-trigger').click();
});

test("an invalid cron expression shows the cluster's refusal and creates nothing", async ({ page }) => {
	await openTab(page);
	await page.getByTestId('schedule-name').fill('broken');
	await page.getByTestId('schedule-cron').fill('0 2 * *');
	await page.getByTestId('schedule-create').click();
	const error = page.getByTestId('schedule-error');
	await expect(error).toBeVisible();
	await expect(error).toContainText(/cron|invalid/i);
	await expect(page.getByTestId('schedule-row-broken')).toHaveCount(0);
	note(`invalid cron refused: ${(await error.textContent())?.trim()}`);
	await shot(page, 'screenshot-schedules-invalid-cron.png');
});

test('pause with a reason and resume', async ({ page }) => {
	await createSchedule('weekly', false);
	await openTab(page);
	await expect(page.getByTestId('schedule-row-state-weekly')).toHaveText('active');
	await page.getByTestId('schedule-pause-weekly').click();
	await page.getByTestId('schedule-pause-reason').fill('Q3 close');
	await page.getByTestId('schedule-pause-accept').click();
	const state = page.getByTestId('schedule-row-state-weekly');
	await expect(state).toHaveText('paused');
	await state.hover();
	await expect(page.getByRole('tooltip')).toHaveText('Q3 close');
	await expect(page.getByTestId('schedule-row-note-weekly')).toHaveText('Q3 close');
	await shot(page, 'screenshot-schedules-paused-with-note.png');
	await page.getByTestId('schedule-resume-weekly').click();
	await expect(page.getByTestId('schedule-row-state-weekly')).toHaveText('active');
	note('weekly paused with "Q3 close", then resumed to active');
});

test('fire now starts a run that links back to the tab', async ({ page }) => {
	const id = await createSchedule('adhoc');
	await openTab(page);
	await page.getByTestId('schedule-fire-adhoc').click();
	await expect(page.getByTestId('schedule-fire-confirm')).toContainText('repeats its external side effects');
	await page.getByTestId('schedule-fire-accept').click();
	const lastRun = page.getByTestId('schedule-row-last-run-adhoc');
	await expect(async () => {
		await page.reload();
		await expect(lastRun.locator('a')).toBeVisible({ timeout: 2_000 });
	}).toPass({ timeout: 90_000 });
	const runId = ((await lastRun.locator('a').textContent()) ?? '').trim();
	expect(runId).toMatch(/^ork-/);
	await shot(page, 'screenshot-schedules-row-run-link.png');
	await lastRun.locator('a').click();
	await expect(page.getByTestId('run-id')).toContainText(runId);
	await expect(page.getByTestId('run-origin-kind')).toHaveText('Schedule');
	await expect(page.getByTestId('run-origin-description')).toHaveText('(adhoc)');
	const link = page.getByTestId('run-origin-link');
	await expect(link).toHaveText(id);
	await expect(link).toHaveAttribute('href', `/orkflows/${NAME}?tab=schedules&ns=${NS}`);
	await expect(page.getByTestId('run-status')).toHaveText('Succeeded', { timeout: 120_000 });
	// What the fire told the run: by hand, due when it was fired, and the
	// interval between the daily spec's two latest 02:00 (Lisbon) fire times.
	await expect(page.getByTestId('run-fire-value')).toHaveText(/^By hand, due \d{4}-\d{2}-\d{2} \d{2}:\d{2}(:\d{2})? \(Europe\/Lisbon\)$/);
	await expect(page.getByTestId('run-fire-value')).toHaveAttribute('data-tip', /\(Europe\/Lisbon\), fired /);
	await expect(page.getByTestId('run-data-interval-value')).toHaveText(/^\d{4}-\d{2}-\d{2} 02:00 to \d{4}-\d{2}-\d{2} 02:00$/);
	await expect(page.getByTestId('run-context')).toHaveCount(0);
	const told = `fire: ${await page.getByTestId('run-fire-value').textContent()}, data interval: ${await page.getByTestId('run-data-interval-value').textContent()}`;
	await shot(page, 'screenshot-run-origin-schedule.png');
	await link.click();
	await expect(page).toHaveURL(/tab=schedules/);
	await expect(page.getByTestId('schedule-row-adhoc')).toBeVisible();
	note(`fired adhoc (${id}) -> ${runId}; run page origin schedule links to the Schedules tab; ${told}`);
});

test('a refused fire reads refused with its reason', async ({ page }) => {
	await createSchedule('starved');
	await stopOrker();
	note('stopped the Orker this spec started; waiting for the pool to report no live Orker');
	await waitFor('the default pool to report no live Orker', async () => (await liveOrkers()) === 0, 150_000);
	try {
		await openTab(page);
		await page.getByTestId('schedule-fire-starved').click();
		await page.getByTestId('schedule-fire-accept').click();
		await expect(async () => {
			await page.reload();
			await expect(page.getByTestId('schedule-row-last-run-starved')).toHaveText('refused', { timeout: 2_000 });
		}).toPass({ timeout: 90_000 });
		await page.getByTestId('schedule-expand-starved').click();
		const recent = page.getByTestId('schedule-recent-starved');
		await expect(recent).toContainText('refused');
		await expect(recent).toContainText('no live Orker');
		note(`starved fire refused: ${(await recent.textContent())?.replace(/\s+/g, ' ').trim()}`);
		await shot(page, 'screenshot-schedules-refused-fire.png');
	} finally {
		startOrker();
		await waitFor('the default pool to report a live Orker again', async () => (await liveOrkers()) > 0);
		note('restarted the Orker');
	}
});

test('a schedule\'s name opens its edit: every field as stored, a save keeps the rest, and a refusal keeps the draft', async ({ page }) => {
	const created = await rpc<{ schedule: { id: string } }>('ScheduleService/CreateSchedule', {
		namespace: NS,
		name: 'edited',
		orkflowName: NAME,
		description: 'before',
		input: { data: { mode: 'full' } },
		spec: { cron: ['0 2 * * *', '0 3 * * *'], timezone: 'Europe/Lisbon', jitter: '1.500000001s', overlap: 'OVERLAP_POLICY_BUFFER_ONE', pauseOnFailure: true },
		paused: true
	});
	await waitFor('schedule edited to be listed', async () => {
		const listed = await rpc<{ schedules?: { name: string }[] }>('ScheduleService/ListSchedules', {
			namespace: NS,
			filters: [{ field: 'orkflow_name', op: 'FILTER_OPERATOR_EQUALS', values: [NAME] }]
		});
		return (listed.schedules ?? []).some((row) => row.name === 'edited');
	});
	await openTab(page);
	await page.getByTestId('edit-schedule-edited').click();
	await expect(page).toHaveURL(/edit=edited/);
	const dialog = page.getByTestId('schedule-edit-dialog');
	await expect(dialog).toBeVisible();

	// Every field as stored, the ones under Advanced on show because they are set.
	await expect(page.getByTestId('schedule-edit-orkflow')).toHaveText(NAME);
	await expect(page.getByTestId('schedule-edit-cron')).toHaveValue('0 2 * * *\n0 3 * * *');
	await expect(page.getByTestId('schedule-edit-timezone')).toHaveValue('Europe/Lisbon');
	await expect(page.getByTestId('schedule-edit-jitter')).toBeVisible();
	await expect(page.getByTestId('schedule-edit-jitter')).toHaveValue('1s500ms');
	await expect(page.getByTestId('schedule-edit-description')).toHaveValue('before');
	await expect(page.getByTestId('schedule-edit-input')).toHaveValue('{\n  "mode": "full"\n}');
	await expect(page.getByTestId('schedule-edit-pause-on-failure')).toBeChecked();
	await shot(page, 'screenshot-schedule-edit.png');

	// A refusal is the cluster's own, in the dialog, and the draft stays.
	await page.getByTestId('schedule-edit-cron').fill('not a cron');
	await page.getByTestId('schedule-edit-submit').click();
	await expect(page.getByTestId('schedule-edit-error')).toBeVisible();
	await expect(page.getByTestId('schedule-edit-cron')).toHaveValue('not a cron');
	note(`refused edit: ${(await page.getByTestId('schedule-edit-error').textContent())?.replace(/\s+/g, ' ').trim()}`);

	// A field the form cannot read is refused by name before anything is sent.
	await page.getByTestId('schedule-edit-cron').fill('0 4 * * *');
	await page.getByTestId('schedule-edit-interval').fill('soon');
	await page.getByTestId('schedule-edit-submit').click();
	await expect(page.getByTestId('schedule-edit-error')).toContainText('Interval');
	await page.getByTestId('schedule-edit-interval').fill('');

	await page.getByTestId('schedule-edit-description').fill('after');
	await page.getByTestId('schedule-edit-submit').click();
	await expect(dialog).toHaveCount(0);
	await expect(page).not.toHaveURL(/edit=/);
	await expect(page.getByTestId('schedule-row-edited')).toContainText('0 4 * * *');
	await expect(page.getByTestId('schedule-row-edited')).toContainText('after');

	// What was not touched is exactly as stored: its id, its Orkflow, its pause,
	// the input, and a jitter finer than the form spells.
	const got = await rpc<{
		schedule: { id: string; orkflowName: string; paused: boolean; input?: { data?: unknown }; spec: { cron: string[]; jitter?: string; overlap?: string; pauseOnFailure?: boolean; timezone?: string } };
	}>('ScheduleService/GetSchedule', { namespace: NS, name: 'edited' });
	expect(got.schedule.id).toBe(created.schedule.id);
	expect(got.schedule.orkflowName).toBe(NAME);
	expect(got.schedule.paused).toBe(true);
	expect(got.schedule.input?.data).toEqual({ mode: 'full' });
	expect(got.schedule.spec.cron).toEqual(['0 4 * * *']);
	expect(got.schedule.spec.jitter).toBe('1.500000001s');
	expect(got.schedule.spec.overlap).toBe('OVERLAP_POLICY_BUFFER_ONE');
	expect(got.schedule.spec.pauseOnFailure).toBe(true);
	expect(got.schedule.spec.timezone).toBe('Europe/Lisbon');
	note(`edited ${created.schedule.id}: cron and description changed, the rest as stored`);

	// The address opens the edit, emptying a field clears it, and its command says so.
	await page.goto(page.url() + '&edit=edited');
	await expect(dialog).toBeVisible();
	await page.getByTestId('schedule-edit-input').fill('');
	await page.getByTestId('schedule-edit-description').fill('');
	await page.getByTestId('schedule-edit-cli-trigger').click();
	await expect(page.getByTestId('schedule-edit-cli-command')).toContainText('--clear-input');
	await expect(page.getByTestId('schedule-edit-cli-command')).toContainText("--description ''");
	await page.getByTestId('schedule-edit-submit').click();
	await expect(dialog).toHaveCount(0);
	const cleared = await rpc<{ schedule: { description?: string; input?: unknown } }>('ScheduleService/GetSchedule', { namespace: NS, name: 'edited' });
	expect(cleared.schedule.description ?? '').toBe('');
	expect(cleared.schedule.input).toBeUndefined();

	// The fires are their button's, and the name no longer opens them.
	await expect(page.getByTestId('schedule-expand-edited')).toHaveAttribute('aria-expanded', 'false');
});

test('delete removes the row', async ({ page }) => {
	await openTab(page);
	const names = await page.locator('[data-testid^="schedule-row-state-"]').evaluateAll((nodes) =>
		nodes.map((node) => (node.getAttribute('data-testid') ?? '').replace('schedule-row-state-', ''))
	);
	for (const name of names) {
		await expect(page.getByTestId(`schedule-delete-${name}`).locator('svg use')).toHaveAttribute('href', '#i-trash');
		await page.getByTestId(`schedule-delete-${name}`).click();
		await expect(page.getByTestId('schedule-delete-accept').locator('svg use')).toHaveAttribute('href', '#i-trash');
		await page.getByTestId('schedule-delete-accept').click();
		await expect(page.getByTestId(`schedule-row-${name}`)).toHaveCount(0);
	}
	await expect(page.getByTestId('schedules-empty')).toContainText('No schedules exist for');
	note(`deleted ${names.join(', ')}; the empty state reads no schedules exist`);
});

test('the runs list filters to one schedule', async ({ page }) => {
	const id = await createSchedule('listed');
	await rpc('ScheduleService/FireSchedule', { namespace: NS, name: 'listed' });
	let runId = '';
	await waitFor('the fire to name its run', async () => {
		const got = await rpc<{ schedule: { recentFires?: { runId?: string }[] } }>('ScheduleService/GetSchedule', {
			namespace: NS,
			name: 'listed'
		});
		runId = got.schedule.recentFires?.find((fire) => fire.runId)?.runId ?? '';
		return runId !== '';
	});
	const submitted = (await rpc<{ run: { id: string } }>('RunService/SubmitRun', { orkflowName: NAME, namespace: NS })).run.id;

	await page.goto(`${UI}/runs/${runId}?ns=${NS}`);
	await expect(page.getByTestId('run-origin-link')).toHaveText(id);
	await page.goto(`${UI}/runs?ns=${NS}`);
	await expect(page.getByTestId(`run-row-${runId}`)).toBeVisible({ timeout: 60_000 });
	await expect(page.getByTestId(`run-row-${submitted}`)).toBeVisible({ timeout: 60_000 });
	await page.waitForLoadState('networkidle');
	await addListFilter(page, 'run', { field: 'origin.kind', op: OP.equals, select: 'SCHEDULE' });
	await addListFilter(page, 'run', { field: 'origin.id', op: OP.equals, value: id });
	await page.getByTestId('run-filters-apply').click();
	await expect.poll(() => new URL(page.url()).searchParams.getAll('filter')).toEqual([`origin.id=${id}`, 'origin.kind=SCHEDULE']);
	await expect(page.getByTestId(`run-row-${runId}`)).toBeVisible();
	await expect(page.getByTestId(`run-row-${submitted}`)).toHaveCount(0);
	await expect(page.getByTestId(`run-row-origin-${runId}`)).toHaveText(new RegExp(`^Schedule\\s*${id}$`));
	await expect(page.locator('[data-testid^="run-row-origin-"]')).toHaveCount(1);
	await shot(page, 'screenshot-runs-filtered-by-schedule.png');
	note(`list filters origin.kind=SCHEDULE origin.id=${id} -> [${runId}], not the submitted ${submitted}`);
	await rpc('ScheduleService/DeleteSchedule', { namespace: NS, name: 'listed' });
});
