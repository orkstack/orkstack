import { expect, test, type Page } from './test';
import { execFileSync } from 'node:child_process';
import { mkdirSync } from 'node:fs';
import path from 'node:path';
import {
	bin,
	catalogEnv,
	clusterEnv,
	ensureBucket,
	killStarted,
	ownBucket,
	proofOut,
	removeBucket,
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

// The Admin page's warning about the cluster's retention (docs/DEPLOY.md, "A
// cluster OrkStack does not administer"): the archive sweep checks, on every
// pass, that the cluster keeps finished runs at least as long as the maximum
// run retention needs, and Maximum run retention says so while it does not.
// The cluster's retention is lowered and raised with the temporal CLI, behind
// the engine's back, as a cluster admin would; this file has an engine of its
// own, so its short sweep interval touches no other spec.

/** This spec's own bucket (harness.ts ownBucket), created in beforeAll and removed in afterAll. */
const BUCKET = ownBucket('retention-warning');
const PORT = 18901;
const ENGINE = `http://127.0.0.1:${PORT}`;
// The engine serves the UI (harness.ts uiEnv), so the page's origin is its own.
const UI = ENGINE;
const TEMPORAL_NAMESPACE = temporalNamespace('retention-warning');
const proof = proofOut(
	process.env.ORK_PROOF_DIR
		? path.join(process.env.ORK_PROOF_DIR, 'admin-retention-warning')
		: path.join(uiDir, 'test-results', 'admin-retention-warning')
);
const shot = (page: Page, name: string) => page.screenshot({ path: proof(name), fullPage: true });

/** setClusterRetention sets the cluster's own retention, as its admin would. */
function setClusterRetention(retention: string): void {
	execFileSync(
		'temporal',
		[
			'operator',
			'namespace',
			'update',
			'--namespace',
			TEMPORAL_NAMESPACE,
			'--retention',
			retention,
			'--address',
			temporalAddress()
		],
		{ stdio: 'pipe' }
	);
}

/** warningShows reloads the page until the warning is shown, or not. */
async function warningShows(page: Page, shown: boolean): Promise<void> {
	await waitFor(shown ? 'the retention warning' : 'the retention warning to clear', async () => {
		await page.reload();
		await expect(page.getByTestId('retention-current')).toBeVisible();
		return (await page.getByTestId('retention-cluster-warning').count()) === (shown ? 1 : 0);
	});
}

test.beforeAll(async () => {
	ensureBucket(BUCKET);
	mkdirSync(proof('..'), { recursive: true });
	if (!(await temporalReachable())) throw new Error(`Temporal is not reachable on ${temporalAddress()}`);
	if (!(await tcpOpen(9000))) throw new Error('the object store is not reachable on 127.0.0.1:9000');
	if (await tcpOpen(PORT)) throw new Error(`port ${PORT} already in use`);
	spawnLogged(proof('engine.log'), bin('ork'), [], {
		...catalogEnv,
		...clusterEnv(TEMPORAL_NAMESPACE),
		...storeEnv(BUCKET),
		...uiEnv(),
		ORK_HTTP_ADDR: `127.0.0.1:${PORT}`,
		// The archive sweep, and so the retention check, passes this often.
		ORK_CLEANUP_INTERVAL: '2s'
	});
	await waitForEngine(ENGINE);
	await waitFor('built UI', async () => (await fetch(`${UI}/_app/version.json`)).ok);
});

test.afterAll(async () => {
	await killStarted();
	removeBucket(BUCKET);
});

test('the Admin page says when the cluster keeps finished runs for less than OrkStack needs, and stops once it does not', async ({
	page
}) => {
	// A fresh namespace keeps 72h and its engine needs 96h (72h plus the 24h
	// buffer), which it set itself at boot: no warning.
	await page.goto(`${UI}/admin/retention`);
	await expect(page.getByTestId('retention-current')).toHaveText('72h 0m');
	await warningShows(page, false);

	// The cluster's admin lowers it behind the engine's back: the next pass
	// says so, with both numbers, on the page that sets the maximum.
	setClusterRetention('24h');
	await warningShows(page, true);
	const warning = page.getByTestId('retention-cluster-warning');
	await expect(warning).toHaveAttribute('role', 'alert');
	await expect(warning).toContainText('24h');
	await expect(warning).toContainText('96h');
	await expect(warning).not.toContainText(TEMPORAL_NAMESPACE);
	await shot(page, 'admin-retention-cluster-warning.png');

	// Raised again, the next pass confirms it and the warning goes.
	setClusterRetention('96h');
	await warningShows(page, false);
});
