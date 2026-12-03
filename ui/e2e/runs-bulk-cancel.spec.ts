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
	waitForEngine
} from './harness';

/** This spec's own bucket (harness.ts ownBucket), created in beforeAll and removed in afterAll. */
const BUCKET = ownBucket('runs-bulk-cancel');

// Bulk cancel from the runs list, in a browser, against the real stack (E88
// P11):
//
//   B1  an unfiltered list holds "Cancel matching runs", saying why; a
//       filtered one opens the dialog, which holds Preview until a reason is
//       given; a preview bounded below the matches lists that many, says the
//       list was cut, and cancels nothing;
//   B2  a confirm whose digest is not its preview's is refused
//       BULK_CANCEL_PREVIEW_MISMATCH by the server: the dialog says to
//       preview again and drops the preview, and nothing is cancelled;
//       the digest is altered in the browser's request because no real
//       stack sends a confirm of another preview on its own: it is the one
//       fault this spec makes, and the refusal is the real server's;
//   B3  a preview of every match, confirmed, asks each listed run to cancel,
//       shows each outcome, and the runs end Canceled.
//
// Ports and a Temporal namespace of this spec's own (AGENTS.md §11.1).

const ENGINE = 'http://127.0.0.1:18443';
const TEMPORAL_NAMESPACE = temporalNamespace('runs-bulk-cancel');
const STAMP = Date.now().toString(36);
const SLOW = `bulk-slow-${STAMP}`;
const RUNS = 3;

const PROOF_DIR = process.env.ORK_PROOF_DIR
	? path.join(process.env.ORK_PROOF_DIR, 'runs-bulk-cancel')
	: path.join(uiDir, 'test-results', 'runs-bulk-cancel');
const outPath = proofOut(PROOF_DIR);
const note = noteTo(path.join(PROOF_DIR, 'runs-bulk-cancel-session.txt'));

function shot(page: Page, name: string) {
	return page.screenshot({ path: outPath(name), fullPage: true });
}

const rpc = <T>(method: string, body: unknown): Promise<T> => callEngine<T>(ENGINE, method, body);

// slow runs until it is stopped, and stops at once when asked.
const slow = `apiVersion: orkstack/v1
kind: Orkflow
name: ${SLOW}
version: "0.1.0"
tasks:
  - id: slow
    uses: shell
    timeout_seconds: 600
    with:
      op: exec
      command: ["sh", "-c", "trap 'exit 0' TERM; sleep 500 & wait"]
`;

const byName = [{ field: 'orkflow_name', op: 'FILTER_OPERATOR_EQUALS', values: [SLOW] }];
const listHref = `${ENGINE}/runs?ns=default&filter=${encodeURIComponent(`orkflow_name=${SLOW}`)}`;

test.beforeAll(async () => {
	ensureBucket(BUCKET);
	mkdirSync(PROOF_DIR, { recursive: true });
	// Prerequisites are failures, never skips (AGENTS.md §11.1).
	if (!(await temporalReachable())) throw new Error(`Temporal is not reachable on ${temporalAddress()}`);
	if (!(await tcpOpen(9000))) throw new Error('the object store is not reachable on 127.0.0.1:9000');
	if (await tcpOpen(18443)) throw new Error('port 18443 already in use (stray process?)');
	ensureActivityImages();
	spawnLogged(outPath('engine.log'), bin('ork'), [], {
		...catalogEnv,
		...clusterEnv(TEMPORAL_NAMESPACE),
		...storeEnv(BUCKET),
		ORK_HTTP_ADDR: '127.0.0.1:18443',
		...uiEnv()
	});
	await waitForEngine(ENGINE);
	spawnLogged(outPath('orker.log'), bin('orker'), [], {
		...clusterEnv(TEMPORAL_NAMESPACE),
		...storeEnv(BUCKET),
		...orkerEnv('runs-bulk-cancel'),
		ORK_ORKER_ID: 'orker-e2e-bulk-cancel'
	});
	await rpc('OrkflowService/ApplyOrkflow', { yaml: slow });
	note(`applied ${SLOW}`);
});

test.afterAll(async () => {
	await killStarted();
	removeBucket(BUCKET);
});

interface RunView {
	run: { status?: string; taskRuns?: { status?: string }[] };
}
const read = (runId: string) => rpc<RunView>('RunService/GetRun', { runId });
interface Preview {
	matched?: number;
}

test('the open runs a filter matches are cancelled from the runs list', async ({ page }) => {
	// Longer than every wait below, so a late one fails by its own name.
	test.setTimeout(600_000);
	const runs: string[] = [];
	for (let i = 0; i < RUNS; i++) {
		const submitted = await rpc<{ run: { id: string } }>('RunService/SubmitRun', { orkflowName: SLOW, allowEmptyPool: true });
		runs.push(submitted.run.id);
	}
	note(`submitted ${runs.join(', ')}`);
	for (const run of runs) {
		await expect.poll(async () => (await read(run)).run.taskRuns?.[0]?.status, { timeout: 120_000 }).toBe('STATUS_RUNNING');
	}
	// A preview reads the cluster's index, which lags a start.
	await expect
		.poll(async () => (await rpc<Preview>('RunService/CancelRuns', { namespace: 'default', filters: byName, reason: 'probe' })).matched ?? 0, {
			timeout: 60_000
		})
		.toBe(RUNS);

	// B1: an unfiltered list holds the action and says why.
	await page.setViewportSize({ width: 1280, height: 800 });
	await page.goto(`${ENGINE}/runs?ns=default`);
	const action = page.getByTestId('runs-bulk-cancel');
	await expect(action).toHaveAttribute('aria-disabled', 'true');
	await expect(action).toHaveAttribute('title', /Filter the list first/);
	// Playwright waits for an aria-disabled control to enable before it
	// clicks: the event itself shows the held action opens nothing.
	await action.dispatchEvent('click');
	await expect(page.getByTestId('runs-heading')).toBeVisible();
	await expect(page.getByTestId('bulk-cancel')).toHaveCount(0);

	// B1: filtered, the dialog holds Preview until a reason is given.
	await page.goto(listHref);
	await expect(page.getByTestId('runs-bulk-cancel')).not.toHaveAttribute('aria-disabled', 'true');
	await page.getByTestId('runs-bulk-cancel').click();
	const dialog = page.getByTestId('bulk-cancel');
	await expect(dialog).toBeVisible();
	await expect(page.getByTestId('bulk-cancel-filters')).toContainText(SLOW);
	await expect(page.getByTestId('bulk-cancel-preview')).toHaveAttribute('aria-disabled', 'true');
	await page.getByTestId('bulk-cancel-reason').fill('drain before the roll');
	await page.getByTestId('bulk-cancel-max').fill('2');
	await page.getByTestId('bulk-cancel-preview').click();
	await expect(page.getByTestId('bulk-cancel-summary')).toContainText('2 runs would be asked to cancel');
	await expect(page.getByTestId('bulk-cancel-truncated')).toContainText('stops at 2 runs');
	await expect(page.getByTestId('bulk-cancel-row')).toHaveCount(2);
	await expect(page.getByTestId('bulk-cancel-confirm')).toHaveText('Cancel 2 runs');
	await expect(page.getByTestId('bulk-cancel-confirm')).toBeFocused();
	// Editing what was previewed drops the preview: no confirm of another ask.
	await page.getByTestId('bulk-cancel-reason').fill('drain before the roll.');
	await expect(page.getByTestId('bulk-cancel-confirm')).toHaveCount(0);
	await page.getByTestId('bulk-cancel-reason').fill('drain before the roll');
	await page.getByTestId('bulk-cancel-preview').click();
	await expect(page.getByTestId('bulk-cancel-confirm')).toHaveText('Cancel 2 runs');
	await shot(page, 'b1-preview-cut.png');
	await page.emulateMedia({ colorScheme: 'dark' });
	await shot(page, 'b1-preview-cut-dark.png');
	await page.emulateMedia({ colorScheme: 'light' });
	for (const run of runs) expect((await read(run)).run.status).toBe('STATUS_RUNNING');

	// B2: the server refuses a confirm that is not of its preview.
	let tampered = 0;
	await page.route('**/orkstack.v1.RunService/CancelRuns', async (route) => {
		const body = route.request().postDataJSON() as { confirm?: boolean; previewDigest?: string };
		if (body.confirm) {
			body.previewDigest = 'sha256:' + '0'.repeat(64);
			tampered++;
		}
		await route.continue({ postData: JSON.stringify(body) });
	});
	try {
		await page.getByTestId('bulk-cancel-confirm').click();
		await expect(page.getByTestId('bulk-cancel-error')).toContainText('Preview again');
		expect(tampered).toBe(1);
		await expect(page.getByTestId('bulk-cancel-confirm')).toHaveCount(0);
		await expect(page.getByTestId('bulk-cancel-preview')).toHaveText('Preview');
		await expect(page.getByTestId('bulk-cancel-preview')).toBeFocused();
		await shot(page, 'b2-mismatch.png');
	} finally {
		await page.unroute('**/orkstack.v1.RunService/CancelRuns');
	}
	for (const run of runs) expect((await read(run)).run.status).toBe('STATUS_RUNNING');

	// B3: every match, confirmed.
	await page.getByTestId('bulk-cancel-max').fill('');
	await page.getByTestId('bulk-cancel-preview').click();
	await expect(page.getByTestId('bulk-cancel-summary')).toContainText(`${RUNS} runs would be asked to cancel`);
	await expect(page.getByTestId('bulk-cancel-truncated')).toHaveCount(0);
	await page.getByTestId('bulk-cancel-confirm').click();
	await expect(page.getByTestId('bulk-cancel-done')).toContainText(`${RUNS} runs were asked to cancel`);
	await expect(page.getByTestId('bulk-cancel-outcome')).toHaveText(Array(RUNS).fill('Cancel requested'));
	await shot(page, 'b3-done.png');
	await page.setViewportSize({ width: 390, height: 844 });
	await shot(page, 'b3-done-phone.png');
	expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
	await page.getByTestId('bulk-cancel-finish').click();
	await expect(dialog).toHaveCount(0);
	for (const run of runs) {
		await expect.poll(async () => (await read(run)).run.status, { timeout: 120_000 }).toBe('STATUS_CANCELED');
	}
	note('all canceled');
});
