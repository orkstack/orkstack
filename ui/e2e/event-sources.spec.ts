import { expect, test, type Page } from './test';
import { execFileSync } from 'node:child_process';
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
	repoRoot,
	rpc,
	spawnLogged,
	storeEnv,
	tcpOpen,
	temporalAddress,
	temporalNamespace,
	temporalReachable,
	testRegistry,
	uiDir,
	uiEnv,
	waitFor,
	waitForEngine
} from './harness';
import { fillYaml } from './yaml';

// Operate → Event sources (docs/EVENT_SOURCES.md, "In the UI"), against a
// real versioned deployment: one engine and one Orker of one release, real
// Temporal and the object store, and test/fixtures/source-bash built and
// pushed to the test registry under a tag of this process's own. The
// deployment accepts unauthenticated callers for event sources
// (ORK_EVENT_SOURCES_ALLOW_ASSERTED), so a source can be written, read,
// paused, resumed, restarted and deleted, and consumes nothing: its receipts
// are really empty, and that is what is shown. With no source host it lists no
// instance, so there is no log to open here.
//
// Owed by slice 8, once a source host runs the Bash fixture on a real
// deployment that consumes: event-sources-receipts (a message's receipt and
// the run it started, with its origin on the run's page),
// event-sources-logs (an instance's stdout and stderr, followed live) and
// event-sources-instances (an instance's state, Orker, revision and reason).
// Nothing here writes a receipt or a log chunk by hand.
//
// Process hygiene: this spec signals only the processes it started.

const BUCKET = ownBucket('event-sources');
const PORT = 18786;
const ENGINE = `http://127.0.0.1:${PORT}`;
const STAMP = Date.now().toString(36);
const TEMPORAL_NAMESPACE = temporalNamespace('event-sources');
const DEPLOYMENT = `e2e-evs-${STAMP}`;
const BUILD = 'e2e-evs-v1';
const ORKER = `orker-evs-${STAMP}`;
const SOURCE = 'orders';
const ORKFLOW = 'handle_order';
// A tag carrying this process's token (AGENTS.md §11.1).
const IMAGE = `${testRegistry}/orkstack-test/service-source-bash:e2e-p${process.pid}-${STAMP}`;

const PROOF_DIR = process.env.ORK_PROOF_DIR ? path.join(process.env.ORK_PROOF_DIR, 'event-sources') : path.join(uiDir, 'test-results', 'event-sources');
const outPath = proofOut(PROOF_DIR);
const note = noteTo(path.join(PROOF_DIR, 'event-sources-session.txt'));
const shot = (page: Page, name: string) => page.screenshot({ path: outPath(name), fullPage: true });

test.describe.configure({ mode: 'serial' });

const env = {
	...clusterEnv(TEMPORAL_NAMESPACE),
	...storeEnv(BUCKET),
	ORK_DEPLOYMENT_NAME: DEPLOYMENT,
	ORK_BUILD_ID: BUILD
};

interface ReleaseAnswer {
	buildId: string;
	role?: string;
	engineReplicas?: number;
	orkers?: unknown[];
	blockers?: unknown[];
}
const releaseOf = async () =>
	(await rpc<{ releases?: ReleaseAnswer[] }>(ENGINE, 'SystemService/ListReleases', {})).releases?.find((r) => r.buildId === BUILD);

async function openSource(page: Page): Promise<void> {
	await page.goto(`${ENGINE}/admin/event-sources/${SOURCE}?ns=default`);
	await expect(page.getByTestId('event-source-name')).toContainText(SOURCE);
}

test.beforeAll(async () => {
	test.setTimeout(600_000);
	ensureBucket(BUCKET);
	mkdirSync(PROOF_DIR, { recursive: true });
	if (!(await temporalReachable())) throw new Error(`Temporal is not reachable on ${temporalAddress()}`);
	if (!(await tcpOpen(9000))) throw new Error('the object store is not reachable on 127.0.0.1:9000');
	if (await tcpOpen(PORT)) throw new Error(`port ${PORT} already in use`);
	ensureActivityImages();
	const fixture = path.join(repoRoot, 'test', 'fixtures', 'source-bash');
	execFileSync('docker', ['build', '-q', '-f', path.join(fixture, 'Dockerfile'), '-t', IMAGE, fixture], { stdio: 'pipe' });
	execFileSync('docker', ['push', '-q', IMAGE], { stdio: 'pipe' });
	note(`built and pushed ${IMAGE}`);

	spawnLogged(outPath('engine.log'), bin('ork'), [], {
		...env,
		...catalogEnv,
		...uiEnv(),
		ORK_HTTP_ADDR: `127.0.0.1:${PORT}`,
		ORK_EVENT_SOURCES_ALLOW_ASSERTED: 'true'
	});
	await waitForEngine(ENGINE);
	spawnLogged(outPath(`${ORKER}.log`), bin('orker'), [], { ...env, ...orkerEnv(ORKER), ORK_ORKER_ID: ORKER });
	await waitFor('the release registered with an engine and an Orker, and no blockers', async () => {
		const r = await releaseOf().catch(() => undefined);
		return !!r && (r.engineReplicas ?? 0) >= 1 && (r.orkers ?? []).length >= 1 && (r.blockers ?? []).length === 0;
	}, 180_000);
	await rpc(ENGINE, 'SystemService/PromoteRelease', { buildId: BUILD });
	await waitFor('the release current', async () => (await releaseOf())?.role === 'RELEASE_ROLE_CURRENT', 60_000);

	const orkflow = ['apiVersion: orkstack/v1', 'kind: Orkflow', `name: ${ORKFLOW}`, 'tasks:', '  - id: noop', '    sleep:', '      seconds: 1', ''].join('\n');
	await rpc(ENGINE, 'OrkflowService/ApplyOrkflow', { namespace: 'default', yaml: orkflow });
	const created = await rpc<{ eventSource?: { id?: string } }>(ENGINE, 'EventSourceService/CreateEventSource', {
		eventSource: { namespace: 'default', name: SOURCE, orkflowName: ORKFLOW, uses: IMAGE }
	});
	note(`created event source ${SOURCE} (${created.eventSource?.id}) from ${IMAGE}`);
});

test.afterAll(async () => {
	await killStarted();
	try {
		execFileSync('docker', ['rmi', '-f', IMAGE], { stdio: 'pipe' });
	} catch {
		// Only the local copy is removed here; a leftover is harmless and named by this process.
	}
	removeBucket(BUCKET);
});

test('the list shows the source, and its page shows its state and empty receipts', async ({ page }) => {
	await page.goto(`${ENGINE}/admin/event-sources?ns=default`);
	const row = page.locator(`[data-testid="event-source-row"][data-name="${SOURCE}"]`);
	await expect(row).toBeVisible();
	await expect(row).toContainText(ORKFLOW);
	// This engine answers asserted callers (allow_asserted), so its sources
	// cannot run, and the list says so beside its rows.
	await expect(page.getByTestId('event-sources-unavailable-reason')).toHaveText('EVENT_SOURCES_REQUIRE_AUTHENTICATION');
	await expect(page.getByTestId('event-sources-unavailable')).toContainText('auth.mode: enforce');
	await shot(page, 'event-sources-list.png');
	await row.getByRole('link', { name: SOURCE }).click();
	await expect(page).toHaveURL(new RegExp(`/admin/event-sources/${SOURCE}\\?`));
	await expect(page.getByTestId('event-source-state')).toBeVisible();
	// Nothing consumes here, so no message has been received: the real empty state.
	await expect(page.getByTestId('receipts-empty')).toHaveText('No message has been received yet.');
	await shot(page, 'event-sources-page.png');
	note(`the page reads ${await page.getByTestId('event-source-state').textContent()} and no receipts`);
});

test('the page says who bound the source, and the binding that let a verified binder bind', async ({ page }) => {
	// This deployment accepts asserted callers, so the binder is asserted and
	// no binding is recorded: the real answer, shown as it comes.
	await page.goto(`${ENGINE}/admin/event-sources/${SOURCE}?ns=default`);
	const fact = page.getByTestId('event-source-bound-by');
	await expect(fact).toBeVisible();
	await expect(fact.getByTestId('event-source-binder-binding')).toHaveCount(0);
	note(`bound by, as recorded: ${(await fact.textContent())?.trim()}`);

	// A verified binder's binding needs a deployment that enforces
	// authentication and an access document that grants it, which this one is
	// not; the engine's own answer is rewritten, as identity-ui.spec.ts
	// rewrites one, to say what it says of such a source.
	await page.route('**/orkstack.v1.EventSourceService/GetEventSource', async (route) => {
		const response = await route.fetch();
		expect(response.headers()['content-type'] ?? '').toContain('json');
		const body = (await response.json()) as { eventSource?: Record<string, unknown> };
		expect(body.eventSource, 'the engine\'s event source').toBeDefined();
		Object.assign(body.eventSource!, {
			boundBy: 'user:alice@example.test',
			boundByVerified: true,
			binderBinding: { name: 'payments_submit', selector: 'user:alice@example.test', role: 'submitter', scope: 'namespace:default' }
		});
		await route.fulfill({ response, json: body });
	});
	await page.reload();
	await expect(fact).toContainText('alice@example.test');
	await expect(fact).toContainText('verified');
	await expect(fact.getByTestId('event-source-binder-binding')).toHaveText(
		'bound through binding payments_submit: role submitter at namespace:default, matching user:alice@example.test'
	);
	await shot(page, 'event-sources-binder-binding.png');
});

test('a source is paused with a reason and resumed', async ({ page }) => {
	await openSource(page);
	await page.getByTestId('event-source-pause').click();
	await expect(page.getByTestId('event-source-pause-confirm')).toBeDisabled();
	await page.getByTestId('event-source-pause-reason').fill('broker maintenance');
	await page.getByTestId('event-source-pause-confirm').click();
	await expect(page.getByTestId('event-source-pause-dialog')).toBeHidden();
	await expect(page.getByTestId('event-source-pause-why')).toContainText('broker maintenance');
	await expect(page.getByTestId('event-source-resume')).toBeVisible();
	await shot(page, 'event-sources-paused.png');

	await page.goto(`${ENGINE}/admin/event-sources?ns=default`);
	await expect(page.locator(`[data-testid="event-source-row"][data-name="${SOURCE}"]`).getByTestId('event-source-paused')).toBeVisible();

	await openSource(page);
	await page.getByTestId('event-source-resume').click();
	await expect(page.getByTestId('event-source-act-error')).toHaveCount(0);
	await expect(page.getByTestId('event-source-resume')).toBeHidden();
	await expect(page.getByTestId('event-source-pause-why')).toBeHidden();
	note('paused with a reason, shown on the page and the list, then resumed');
});

test('a restart names its command and is accepted', async ({ page }) => {
	await openSource(page);
	await page.getByTestId('event-source-restart').click();
	const dialog = page.getByTestId('event-source-restart-dialog');
	await expect(dialog).toContainText(`orkctl -n default event-source restart ${SOURCE}`);
	await page.getByTestId('event-source-restart-in-place').check();
	await expect(dialog).toContainText('--in-place');
	await page.getByTestId('event-source-restart-confirm').click();
	await expect(dialog).toBeHidden();
	await expect(page.getByTestId('event-source-act-error')).toHaveCount(0);
	await shot(page, 'event-sources-restarted.png');
	note('restarted in place from the page');
});

test('a delete names the source by its id, and the page then says it is going or gone', async ({ page }) => {
	await openSource(page);
	await page.getByTestId('event-source-delete').click();
	const dialog = page.getByTestId('event-source-delete-dialog');
	await expect(dialog).toContainText('Only the source with id');
	await page.getByTestId('event-source-delete-confirm').click();
	await expect(dialog).toBeHidden();
	// A delete marks the source, and it reads Deleting until what it kept is gone.
	await expect
		.poll(
			async () => {
				await page.reload();
				if (await page.getByTestId('event-source-missing').isVisible()) return 'gone';
				return (await page.getByTestId('event-source-state').textContent())?.trim() ?? '';
			},
			{ timeout: 60_000 }
		)
		.toMatch(/^(Deleting|gone)$/);
	await expect(page.getByTestId('event-source-delete')).toBeHidden();
	await shot(page, 'event-sources-deleted.png');
	note('deleted by id from the page');
});

// Operate → Automation applies a document's event sources (E129): the page
// sends the create, update and delete steps to the event-source service, as
// `orkctl automation apply` does. Its own namespace keeps --prune from
// touching the source the tests above use.
test('apply creates, updates and prunes an event source from an automation document', async ({ page }) => {
	const ns = `auto_evs_${STAMP}`;
	const name = 'auto_orders';
	await rpc(ENGINE, 'NamespaceService/CreateNamespace', { namespace: { name: ns } });
	const orkflow = ['apiVersion: orkstack/v1', 'kind: Orkflow', `name: ${ORKFLOW}`, 'tasks:', '  - id: noop', '    sleep:', '      seconds: 1', ''].join('\n');
	await rpc(ENGINE, 'OrkflowService/ApplyOrkflow', { namespace: ns, yaml: orkflow });
	const document = (description: string) =>
		`apiVersion: orkstack/v1\nkind: Automation\nnamespace: ${ns}\n` +
		// An empty declared section manages event sources and declares none, so --prune deletes.
		(description
			? `event_sources:\n  ${name}:\n    orkflow: ${ORKFLOW}\n    uses: ${IMAGE}\n    description: ${description}\n`
			: 'event_sources: {}\n');
	type Stored = { id?: string; description?: string; deletingSince?: string };
	// Only an answer of not found reads as "no such source"; any other error is thrown.
	const stored = async (): Promise<Stored | undefined> => {
		try {
			return (await rpc<{ eventSource?: Stored }>(ENGINE, 'EventSourceService/GetEventSource', { namespace: ns, name })).eventSource;
		} catch (err) {
			if (/failed: 404 /.test(String(err))) return undefined;
			throw err;
		}
	};

	async function applyDocument(yaml: string, prune: boolean, outcome: string): Promise<void> {
		await page.goto(`${ENGINE}/admin/automation?ns=${ns}`);
		await fillYaml(page, 'automation-yaml', yaml);
		if (prune) await page.getByTestId('automation-prune').check();
		await page.getByTestId('automation-plan').click();
		await expect(page.getByTestId('automation-plan-digest')).toBeVisible();
		await page.getByTestId('automation-apply').click();
		await page.getByTestId('automation-apply-accept').click();
		await expect(page.getByTestId('automation-step-outcome-0')).toContainText(outcome);
	}

	await applyDocument(document('first'), false, 'applied');
	await shot(page, 'automation-event-source-created.png');
	const created = await stored();
	expect(created?.description).toBe('first');
	await applyDocument(document('second'), false, 'applied');
	expect((await stored())?.description).toBe('second');
	await applyDocument(document(''), true, 'applied');
	// A delete marks the source; it is gone once what it kept is removed.
	await expect.poll(async () => {
		const source = await stored();
		return source === undefined || !!source.deletingSince;
	}, { timeout: 60_000 }).toBe(true);
	note(`automation applied an event source's create, update and prune in ${ns}`);
});
