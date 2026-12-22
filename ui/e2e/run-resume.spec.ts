import { expect, test, type Page } from './test';
import { mkdirSync } from 'node:fs';
import { createServer, type Server } from 'node:http';
import path from 'node:path';
import {
	bin,
	catalogEnv,
	clusterEnv,
	containerHost,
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
const BUCKET = ownBucket('run-resume');

// Resuming a failed run from its page, in a browser, against the real stack
// (E85):
//
//   R1  a failed run offers Resume at once: its Orker reported the failed
//       task's end, so no container of it can still be stopping. Its dialog
//       asks the engine first (a dry run) and shows what runs again and what
//       is kept; Keep the run as it is closes it and sends nothing;
//   R2  confirming from a second page resumes the run under the same id:
//       the failed task and the one that needs it run again, the task that
//       succeeded is kept, the run succeeds, and its page says Resume 1;
//   R3  a first page left hidden on the failed run, whose stream ended with
//       the run, does not learn of the resume while hidden (no polling), and
//       catches up when it is shown again: one read, and its stream reopens.
//
// Ports and a Temporal namespace of this spec's own (AGENTS.md §11.1).

const ENGINE = 'http://127.0.0.1:18771';
const UI_ORIGIN = ENGINE;
const TEMPORAL_NAMESPACE = temporalNamespace('run-resume');
const STAMP = Date.now().toString(36);
const ORKFLOW = `run_resume_${STAMP}`;

const PROOF_DIR = process.env.ORK_PROOF_DIR
	? path.join(process.env.ORK_PROOF_DIR, 'run-resume')
	: path.join(uiDir, 'test-results', 'run-resume');
const outPath = proofOut(PROOF_DIR);
const note = noteTo(path.join(PROOF_DIR, 'run-resume-session.txt'));

function shot(page: Page, name: string) {
	return page.screenshot({ path: outPath(name), fullPage: true });
}

const rpc = <T>(method: string, body: unknown): Promise<T> => callEngine<T>(ENGINE, method, body);

// The flaky stub: hermetic, on a port the OS picks. While `failing` it drops
// every connection, which the http activity reports as a failure to perform
// the request; once the spec clears it, every request is answered.
let stub: Server | undefined;
let stubUrl = '';
let failing = true;

// first succeeds and is kept; flaky fails until the stub answers; after needs
// it, so it never starts in the failed run and runs on the resume.
function orkflow(url: string): string {
	return `apiVersion: orkstack/v1
kind: Orkflow
name: ${ORKFLOW}
version: "0.1.0"
description: A run that fails once and is resumed.

tasks:
  - id: first
    uses: shell
    with:
      op: exec
      command: ["sh", "-c", "echo first"]
  - id: flaky
    uses: http
    needs: [first]
    with:
      op: get
      url: "${url}"
      timeout_seconds: 10
  - id: after
    uses: shell
    needs: [flaky]
    with:
      op: exec
      command: ["sh", "-c", "echo after"]
`;
}

/** Makes the page report itself hidden or visible, as a tab switched away from and back. */
function setVisibility(page: Page, state: 'hidden' | 'visible') {
	return page.evaluate((s) => {
		Object.defineProperty(document, 'visibilityState', { configurable: true, get: () => s });
		Object.defineProperty(document, 'hidden', { configurable: true, get: () => s === 'hidden' });
		document.dispatchEvent(new Event('visibilitychange'));
	}, state);
}

test.beforeAll(async () => {
	ensureBucket(BUCKET);
	mkdirSync(PROOF_DIR, { recursive: true });
	// Prerequisites are failures, never skips (AGENTS.md §11.1).
	if (!(await temporalReachable())) throw new Error(`Temporal is not reachable on ${temporalAddress()}`);
	if (!(await tcpOpen(9000))) throw new Error('the object store is not reachable on 127.0.0.1:9000');
	if (await tcpOpen(18771)) throw new Error('port 18771 already in use (stray process?)');
	stub = createServer((req, res) => {
		if (failing) {
			req.socket.destroy();
			return;
		}
		res.writeHead(200, { 'content-type': 'application/json' });
		res.end('{"ok":true}');
	});
	await new Promise<void>((resolve) => stub!.listen(0, '0.0.0.0', resolve));
	const addr = stub.address();
	if (!addr || typeof addr === 'string') throw new Error('stub server has no port');
	stubUrl = `http://${containerHost}:${addr.port}/flaky`;
	ensureActivityImages();
	spawnLogged(outPath('engine.log'), bin('ork'), [], {
		...catalogEnv,
		...clusterEnv(TEMPORAL_NAMESPACE),
		...storeEnv(BUCKET),
		ORK_HTTP_ADDR: '127.0.0.1:18771',
		...uiEnv()
	});
	await waitForEngine(ENGINE);
	spawnLogged(outPath('orker.log'), bin('orker'), [], {
		...clusterEnv(TEMPORAL_NAMESPACE),
		...storeEnv(BUCKET),
		...orkerEnv('run-resume'),
		ORK_ORKER_ID: 'orker-e2e-resume'
	});
	await rpc('OrkflowService/ApplyOrkflow', { yaml: orkflow(stubUrl) });
	note(`applied ${ORKFLOW}; stub ${stubUrl}`);
});

test.afterAll(async () => {
	await killStarted();
	stub?.close();
	removeBucket(BUCKET);
});

test('a failed run is resumed from its page, and a hidden page catches up when shown', async ({ page, context }) => {
	// The Orker may still be booting: the run waits for it rather than being
	// refused, and the wait for the run's Failed below bounds that.
	const submitted = await rpc<{ run: { id: string } }>('RunService/SubmitRun', {
		orkflowName: ORKFLOW,
		allowEmptyPool: true
	});
	const run = submitted.run.id;
	note(`submitted ${run}`);
	const url = `${UI_ORIGIN}/runs/${run}?ns=default`;
	await page.goto(url);
	await expect(page.getByTestId('run-status')).toHaveText('Failed', { timeout: 180_000 });
	await expect(page.getByTestId('task-first-status')).toHaveText('Succeeded');
	await expect(page.getByTestId('task-flaky-status')).toHaveText('Failed');

	// R1 — the dialog previews the resume, and its back button sends nothing.
	const resume = page.getByTestId('run-resume');
	await expect(resume).toBeVisible();
	await resume.click();
	const dialog = page.getByTestId('resume-dialog');
	await expect(dialog).toBeVisible();
	// No wait: the http task's failure was its Orker's report.
	const asked = page.getByTestId('resume-section-asked');
	await expect(asked).toBeVisible({ timeout: 30_000 });
	await expect(page.getByTestId('resume-refusal')).toHaveCount(0);
	await expect(asked).toContainText('flaky');
	await expect(asked).toContainText('after');
	await expect(page.getByTestId('resume-section-kept')).toContainText('first');
	await expect(page.getByTestId('resume-confirm')).not.toHaveAttribute('aria-disabled', 'true');
	await shot(page, 'resume-dialog.png');
	await page.getByTestId('resume-back').click();
	await expect(dialog).toHaveCount(0);
	await expect(page.getByTestId('run-status')).toHaveText('Failed');
	note('R1 previewed and dismissed');

	// R3's setup — this first page is left hidden on the failed run.
	await setVisibility(page, 'hidden');

	// R2 — resume from a second page, once the stub answers.
	failing = false;
	const second = await context.newPage();
	await second.goto(url);
	await expect(second.getByTestId('run-status')).toHaveText('Failed', { timeout: 30_000 });
	await second.getByTestId('run-resume').click();
	await second.getByTestId('resume-reason').fill('the endpoint is back');
	const confirm = second.getByTestId('resume-confirm');
	await expect(confirm).not.toHaveAttribute('aria-disabled', 'true', { timeout: 30_000 });
	await confirm.click();
	await expect(second.getByTestId('resume-dialog')).toHaveCount(0, { timeout: 60_000 });
	await expect(second.getByTestId('run-status')).toHaveText('Succeeded', { timeout: 120_000 });
	await expect(second.getByTestId('task-flaky-status')).toHaveText('Succeeded');
	await expect(second.getByTestId('task-after-status')).toHaveText('Succeeded');
	await expect(second.getByTestId('task-first-status')).toHaveText('Succeeded');
	// The run says which resume it is. The browser asserts no principal, so
	// it names nobody who made it.
	await expect(second.getByTestId('run-resume-count')).toHaveText('1');
	await expect(second.getByTestId('run-resumed')).toHaveText('Resume 1');
	await shot(second, 'resumed-succeeded.png');
	note(`R2 ${run} succeeded after its resume`);

	// R3 — the hidden page did not learn of it while hidden: the second
	// page's success above is the progress that window is observed against.
	await expect(page.getByTestId('run-status')).toHaveText('Failed');
	await expect(page.getByTestId('task-after-status')).not.toHaveText('Succeeded');
	// Shown again, it reads the run once, sees the newer resume, and its
	// reopened stream brings it to the run's end.
	await setVisibility(page, 'visible');
	await expect(page.getByTestId('run-status')).toHaveText('Succeeded', { timeout: 60_000 });
	await expect(page.getByTestId('task-after-status')).toHaveText('Succeeded');
	await expect(page.getByTestId('run-resume-count')).toHaveText('1');
	await shot(page, 'hidden-page-caught-up.png');
	note('R3 the hidden page caught up when shown');
	await second.close();
});
