import { expect, test, type Page } from './test';
import { execFileSync } from 'node:child_process';
import { generateKeyPairSync, randomBytes } from 'node:crypto';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { browserServerOwner } from './browser-server';
import {
	bin,
	catalogEnv,
	clusterEnv,
	ensureActivityImages,
	killStarted,
	orkerEnv,
	ownBucket,
	proofOut,
	repoRoot,
	spawnLogged,
	tcpOpen,
	temporalAddress,
	temporalNamespace,
	temporalReachable,
	uiDir,
	uiEnv,
	waitFor
} from './harness';
import { startScopedStore, stopScopedStore, type ScopedStore } from './scoped-store';
import { selectTask } from './uiHelpers';

// The identity screens (E62 P18; surfaces.md §4) against a real enforcing
// deployment: an engine that issues task identity tokens, signing with two
// keys of its own; an Orker that holds a credential of its own and mints
// for its attempts; Dex for the browser's sign-in (test/tools/dexrun); and
// test/tools/devtoken for the admin's and the Orker's credentials, as the
// development stack issues them. Real Temporal and the object store.
//
// What is real and what is not, case by case: everything here is real. The
// engine admits a run that holds an identity only while its pool's Orkers
// have store credentials confirmed scoped to an Orker's prefixes, so the spec
// runs a SeaweedFS of its own with the documented Orker policy
// (scoped-store.ts). The shared store's identities are never touched. Deliver now
// and a record the store could not read need a run that was not told of an
// answer on record, or a store that does not answer for one record, which
// this stack cannot make on demand; their words are held by the unit tests
// (test/awaitRecord.test.ts) and are not driven here. A task refused for a
// result not on record is the one rewrite: its row's unrecorded_upstream is
// written into the real engine's answer (the last test says why).
//
// Process hygiene: this spec signals only the processes it started.

const BUCKET = ownBucket('identity-ui');
const PORT = 18795;
const IDP_PORT = 18796;
const ENGINE = `http://127.0.0.1:${PORT}`;
const IDP = `https://127.0.0.1:${IDP_PORT}/dex`;
const ISSUER = 'https://ork-id.example.test';
const AUDIENCE = 'sts.example.test';
const ORKER_ID = `orker-identity-${Date.now().toString(36)}`;
const TEMPORAL_NAMESPACE = temporalNamespace('identity-ui');
// Every user deploy/dex/config.yaml configures signs in with this password.
const PASSWORD = 'password';
const proof = proofOut(process.env.ORK_PROOF_DIR ? path.join(process.env.ORK_PROOF_DIR, 'identity-ui') : path.join(uiDir, 'test-results', 'identity-ui'));
const shot = (page: Page, name: string) => page.screenshot({ path: proof(name), fullPage: true });

test.use({ ignoreHTTPSErrors: true });
test.describe.configure({ mode: 'serial' });

let dexID = '';
let adminToken = '';

/** call asks the engine as the admin devtoken signed for. */
async function call<T>(method: string, body: unknown): Promise<T> {
	const res = await fetch(`${ENGINE}/orkstack.v1.${method}`, {
		method: 'POST',
		headers: { 'content-type': 'application/json', authorization: `Bearer ${adminToken}` },
		body: JSON.stringify(body)
	});
	const text = await res.text();
	if (!res.ok) throw new Error(`${method} failed: ${res.status} ${text}`);
	return JSON.parse(text) as T;
}

/** signIn opens path0, is sent to /signin, and signs in at Dex as email. */
async function signIn(page: Page, path0: string, email: string): Promise<void> {
	await page.goto(`${ENGINE}${path0}`);
	await expect(page).toHaveURL(/\/signin\?return=/);
	await page.getByTestId('signin-issuer-people').click();
	await expect(page).toHaveURL(new RegExp(`^${IDP}/auth`));
	await page.locator('input[name="login"]').fill(email);
	await page.locator('input[name="password"]').fill(PASSWORD);
	await page.locator('button[type="submit"]').click();
	await expect(page.getByTestId('account-trigger')).toBeAttached();
}

async function waitRun(runId: string, want: string): Promise<void> {
	await waitFor(`run ${runId} ${want}`, async () => {
		const r = await call<{ run: { status: string } }>('RunService/GetRun', { runId, namespace: 'default' });
		return r.run.status === want;
	}, 180_000);
}

const IDENTITY_ORKFLOW = `apiVersion: orkstack/v1
kind: Orkflow
name: whoami
tasks:
  - id: mint
    uses: shell
    network: none
    identities:
      - name: aws
        audience: ${AUDIENCE}
        ttl_seconds: 900
    with:
      op: exec
      command: [test, -s, /orkstack/identity/aws/token]
`;

const APPROVAL_ORKFLOW = `apiVersion: orkstack/v1
kind: Orkflow
name: approve_then_mint
tasks:
  - id: approval
    await:
      timeout_seconds: 3600
  - id: mint
    needs: [approval]
    uses: shell
    network: none
    identities:
      - name: aws
        audience: ${AUDIENCE}
    with:
      op: exec
      command: [test, -s, /orkstack/identity/aws/token]
`;

const PLAIN_ORKFLOW = `apiVersion: orkstack/v1
kind: Orkflow
name: plain
tasks:
  - id: hello
    uses: shell
    network: none
    with:
      op: exec
      command: ['true']
`;

let keyB = '';
// The approval run test 5 submits, which the refused-row case reads again.
let approvalRunId = '';

// The spec's own store, whose Orker credential is scoped (scoped-store.ts).
let store: ScopedStore | undefined;
// The spec's keys and tokens, removed when it ends.
let dir = '';

test.beforeAll(async () => {
	ensureActivityImages();
	mkdirSync(proof('..'), { recursive: true });
	if (!(await temporalReachable())) throw new Error(`Temporal is not reachable on ${temporalAddress()}`);
	for (const p of [PORT, IDP_PORT]) if (await tcpOpen(p)) throw new Error(`port ${p} already in use`);
	dir = mkdtempSync(path.join(os.tmpdir(), 'identity-ui-spec-'));
	store = await startScopedStore(BUCKET);
	const keys = path.join(dir, 'keys');
	execFileSync(bin('devtoken'), ['init', '-dir', keys], { cwd: repoRoot });
	const sign = (sub: string, out: string, claims: string[] = []) =>
		execFileSync(bin('devtoken'), ['sign', '-dir', keys, '-iss', 'orkstack-dev', '-aud', 'orkstack', '-sub', sub, '-ttl', '1h', ...claims.flatMap((c) => ['-claim', c]), '-out', out], { cwd: repoRoot });
	sign('admin', path.join(dir, 'admin.token'));
	sign('orker', path.join(dir, 'orker.token'), [`orker_id=${ORKER_ID}`]);
	adminToken = readFileSync(path.join(dir, 'admin.token'), 'utf8').trim();
	// A second signing key, listed after the one devtoken made, so the page
	// has a key to retire that is not the one the engine signs with.
	const second = path.join(dir, 'second-signing.pem');
	writeFileSync(second, generateKeyPairSync('ec', { namedCurve: 'P-256' }).privateKey.export({ type: 'pkcs8', format: 'pem' }), { mode: 0o600 });
	const started = JSON.parse(
		execFileSync(bin('dexrun'), [
			'start', '-dir', path.join(dir, 'dex'), '-addr', `127.0.0.1:${IDP_PORT}`, '-redirect', `${ENGINE}/v1/auth/callback/people`,
			'-proof', process.env.ORK_PROOF_ID ?? `e2e-${process.pid}`, '-owner', browserServerOwner()
		], { cwd: repoRoot, encoding: 'utf8' })
	) as { id: string; issuer: string; ca_file: string; secret_file: string };
	dexID = started.id;
	const signinKey = path.join(dir, 'signin.key');
	writeFileSync(signinKey, randomBytes(32), { mode: 0o600 });
	spawnLogged(proof('engine.log'), bin('ork'), [], {
		...clusterEnv(TEMPORAL_NAMESPACE),
		...store.engineEnv,
		...catalogEnv,
		...uiEnv(),
		ORK_HTTP_ADDR: `127.0.0.1:${PORT}`,
		ORK_AUTH_MODE: 'enforce',
		ORK_AUTH_PUBLIC_URL: ENGINE,
		ORK_AUTH_ADMINS: 'group:people:admins,claims:dev:sub=admin',
		ORK_AUTH_ORKERS: ['orkers:', '  - subject: claims:dev:sub=orker', '    pool: main'].join('\n'),
		ORK_AUTH_POLICY_REFRESH: '1s',
		ORK_AUTH_SIGNIN_KEY_FILES: signinKey,
		ORK_IDENTITY_ISSUER: ISSUER,
		ORK_IDENTITY_SERVE_DISCOVERY: 'true',
		ORK_IDENTITY_SIGNING_KEY_FILES: `${path.join(keys, 'engine-signing.key')},${second}`,
		ORK_IDENTITY_SIGNING_ALGORITHM: 'ES256',
		ORK_IDENTITY_SIGNING_ACTIVATION_DELAY: '0s',
		ORK_IDENTITY_SIGNING_VERIFY_PUBLISHED: 'false',
		IDENTITY_SPEC_WEB_SECRET: readFileSync(started.secret_file, 'utf8').trim(),
		ORK_AUTH_ISSUERS: [
			'issuers:',
			'  dev:',
			'    issuer: orkstack-dev',
			'    kind: service',
			'    dedicated: true',
			'    audiences: [orkstack]',
			'    algorithms: [ES256]',
			'    max_lifetime: 2h',
			'    orker_id_claim: orker_id',
			`    jwks_file: ${path.join(keys, 'dev-issuer.jwks.json')}`,
			'  people:',
			`    issuer: ${IDP}`,
			'    kind: user',
			'    audiences: [orkstack-web, orkctl]',
			'    algorithms: [RS256]',
			'    username_claim: email',
			'    require_verified_email: true',
			'    groups_claim: groups',
			'    max_lifetime: 2h',
			`    ca_file: ${started.ca_file}`,
			'    login:',
			'      client_id: orkstack-web',
			'      client_secret:',
			'        source: env:IDENTITY_SPEC_WEB_SECRET',
			'      cli_client_id: orkctl',
			'      scopes: [openid, email, groups, offline_access]'
		].join('\n')
	});
	await waitFor('the engine', async () => (await fetch(`${ENGINE}/signin`).catch(() => null))?.ok === true);
	spawnLogged(proof('orker.log'), bin('orker'), [], {
		...clusterEnv(TEMPORAL_NAMESPACE),
		...store.orkerEnv,
		...orkerEnv('identity-ui'),
		ORK_ORKER_ID: ORKER_ID,
		ORK_ORKER_ENGINE_URL: ENGINE,
		ORK_ORKER_ENGINE_AUTH_METHOD: 'token_file',
		ORK_ORKER_ENGINE_AUTH_TOKEN_FILE: path.join(dir, 'orker.token')
	});
	await waitFor('an Orker of main', async () => {
		const r = await call<{ orkers?: { orkerId: string }[] }>('ActivityService/ListOrkers', {});
		return (r.orkers ?? []).some((o) => o.orkerId === ORKER_ID);
	}, 120_000);
	// The engine's keys come first, in its configured order.
	const keysNow = await call<{ keys?: { keyId: string; heldHere?: boolean }[] }>('IdentityService/ListSigningKeys', {});
	keyB = (keysNow.keys ?? []).filter((k) => k.heldHere)[1]?.keyId ?? '';
});

test.afterAll(async () => {
	await killStarted();
	try {
		if (dexID) execFileSync(bin('dexrun'), ['stop', dexID], { cwd: repoRoot });
	} finally {
		if (store) stopScopedStore(store);
		if (dir) rmSync(dir, { recursive: true, force: true });
	}
});

test('Identity → Issuer shows the issuer, its keys and a subject, and retires a key as rotated', async ({ page }) => {
	await signIn(page, '/admin/identity', 'admin@example.test');
	await expect(page.getByTestId('identity-issuer-url')).toHaveText(ISSUER);
	await expect(page.getByTestId('identity-subject-format')).toHaveText('ork');
	await expect(page.getByTestId('identity-subject-ork')).toContainText('ork:namespace:payments:orkflow:settle:task:upload');
	await expect(page.getByTestId('identity-keys').locator('[data-stage="signing"]')).toHaveCount(1);
	expect(keyB, 'a second key the engine holds').not.toBe('');
	// A key id reads whole: its box is one line high, never folded to a few
	// characters a line.
	const kid = page.getByTestId(`identity-key-id-${keyB}`);
	const kidLines = await kid.evaluate((el) => el.getBoundingClientRect().height / parseFloat(getComputedStyle(el).lineHeight));
	expect(kidLines, 'the key id’s height in lines').toBeLessThan(1.5);
	await expect(page.getByTestId(`identity-key-state-${keyB}`)).toHaveText('Can sign');
	await expect(page.getByTestId('identity-doc-jwks')).toBeVisible();
	// The Orker declares no provider: its pool says so rather than nothing.
	await expect(page.getByTestId('identity-providers-none-main')).toBeVisible();
	await shot(page, 'issuer.png');

	// A compromise from a moment still to come is refused in the form.
	await page.getByTestId(`identity-key-retire-${keyB}`).click();
	await page.getByTestId('identity-retire-compromised').check();
	await page.getByTestId('identity-retire-from').fill('2999-01-01T00:00');
	await expect(page.getByTestId('identity-retire-confirm')).toBeDisabled();
	await page.getByTestId('identity-retire-rotated').check();
	await expect(page.getByTestId('identity-retire-effect')).toContainText('still verifies');
	await shot(page, 'retire-dialog.png');
	await page.getByTestId('identity-retire-confirm').click();
	await expect(page.getByTestId('identity-retired')).toContainText(`Retired ${keyB}`);
	await expect(page.getByTestId(`identity-key-state-${keyB}`)).toHaveText('Retired');
	// The server agrees.
	const after = await call<{ keys: { keyId: string; retiredAt?: string }[] }>('IdentityService/ListSigningKeys', {});
	expect(after.keys.find((k) => k.keyId === keyB)?.retiredAt).toBeTruthy();
});

test('an auditor sees the keys with Retire disabled, and the permission it needs', async ({ page }) => {
	// Vera's group, deploy/dex/config.yaml's viewers, bound to the auditor
	// role: it holds identity.read, which the page needs, and not
	// identity.keys.retire, which only admin holds.
	const access = await call<{ document: { etag?: string } }>('AccessService/GetAccess', {});
	await call('AccessService/CreateBinding', { binding: { name: 'auditors', role: 'auditor', scope: 'deployment', subjects: ['group:people:viewers'] }, etag: access.document.etag ?? '' });
	await signIn(page, '/admin/identity', 'vera@example.test');
	await expect(page.getByTestId('identity-retire-reason')).toContainText('identity.keys.retire');
	await expect(page.getByTestId(`identity-key-retire-${keyB}`)).toBeDisabled();
});

test('Namespace → Identity edits audiences and a grant with the policy’s own etag', async ({ page }) => {
	await signIn(page, '/admin/namespaces/show?name=default', 'admin@example.test');
	await expect(page.getByTestId('ns-identity-attempts-max-default')).toContainText('The deployment allows at most');
	await page.getByTestId('ns-identity-edit-default').click();
	await page.getByTestId('ns-identity-form-audiences').fill(AUDIENCE);
	await page.getByTestId('ns-identity-form-add-grant').click();
	await page.getByTestId('ns-identity-form-grant-name-0').fill('Bad Name');
	await expect(page.getByTestId('ns-identity-form-problems')).toContainText('Grant name “Bad Name”');
	await expect(page.getByTestId('ns-identity-form-save')).toBeDisabled();
	await page.getByTestId('ns-identity-form-grant-remove-0').click();
	await shot(page, 'namespace-identity-form.png');
	await page.getByTestId('ns-identity-form-save').click();
	await expect(page.getByTestId('ns-identity-saved-default')).toContainText('Saved: revision');
	await expect(page.getByTestId('ns-identity-audiences-default')).toHaveText(AUDIENCE);
	const ns = await call<{ namespace: { identity?: { audiences?: string[]; revision?: string } } }>('NamespaceService/GetNamespace', { name: 'default' });
	expect(ns.namespace.identity?.audiences).toEqual([AUDIENCE]);
	// Its history names the revision just written, who wrote it, and what it held.
	await page.getByTestId('ns-identity-history-toggle-default').click();
	const rev = page.getByTestId(`ns-identity-revision-${ns.namespace.identity?.revision}`);
	await expect(rev.locator('[data-principal-mark]')).toHaveText(/^verified/);
	await rev.getByRole('button', { name: 'Show' }).click();
	await expect(rev).toContainText(AUDIENCE);
	await shot(page, 'namespace-identity.png');
});

test('a run’s task shows its identity, what its attempt was issued, and the tokens the engine recorded', async ({ page }) => {
	await call('OrkflowService/ApplyOrkflow', { yaml: IDENTITY_ORKFLOW, namespace: 'default' });
	const { run } = await call<{ run: { id: string } }>('RunService/SubmitRun', { namespace: 'default', orkflowName: 'whoami' });
	await waitRun(run.id, 'STATUS_SUCCEEDED');
	await signIn(page, `/runs/${run.id}`, 'admin@example.test');
	await expect(page.getByTestId('run-results-recorded')).toContainText('recorded by the engine');
	await selectTask(page, 'mint');
	await expect(page.getByTestId('task-mint-holding-identity-aws')).toContainText(`a token for ${AUDIENCE}, 15 min`);
	await expect(page.getByTestId('task-mint-identity-recorded-aws')).toContainText('1 token');
	await page.getByTestId('task-mint-tokens-toggle').click();
	const rows = page.getByTestId('task-mint-tokens').locator('tbody tr');
	await expect(rows).toHaveCount(1);
	await expect(rows.first()).toContainText(AUDIENCE);
	await expect(rows.first()).toContainText(ORKER_ID);
	// The tokens fit the task's panel: nothing to scroll sideways.
	const fits = await page.getByTestId('task-mint-tokens-scroll').evaluate((el) => ({ scroll: el.scrollWidth, client: el.clientWidth }));
	expect(fits.scroll, `the tokens table is ${fits.scroll}px wide in a ${fits.client}px panel`).toBeLessThanOrEqual(fits.client);
	await shot(page, 'run-task-identity.png');
});

test('an approval of a run whose results the engine records reads from the engine’s record', async ({ page }) => {
	await call('OrkflowService/ApplyOrkflow', { yaml: APPROVAL_ORKFLOW, namespace: 'default' });
	const { run } = await call<{ run: { id: string } }>('RunService/SubmitRun', { namespace: 'default', orkflowName: 'approve_then_mint' });
	approvalRunId = run.id;
	await signIn(page, `/runs/${run.id}`, 'admin@example.test');
	await expect(page.getByTestId('task-approval-status')).toHaveText('Awaiting', { timeout: 120_000 });
	await selectTask(page, 'approval');
	await page.getByTestId('task-approval-resolve').click();
	await page.getByTestId('await-resolve-submit').click();
	await expect(page.getByTestId('task-approval-record-0')).toContainText('Recorded by the engine', { timeout: 60_000 });
	await expect(page.getByTestId('task-approval-record-0')).toContainText('user:people:admin@example.test');
	await expect(page.getByTestId('task-approval-record-0').locator('[data-principal-mark]')).toHaveText(/^verified/);
	await waitRun(run.id, 'STATUS_SUCCEEDED');
	await shot(page, 'run-approval-record.png');
	// mint follows the approval: it starts only once that result is on record.
	await selectTask(page, 'mint');
	const follows = page.getByTestId('task-mint-follows');
	await expect(follows).toContainText('Starts once the engine has on record the results of');
	await expect(follows.getByRole('button', { name: 'approval' })).toBeVisible();
});

test('a binding pinned to a namespace says to which, and goes stale when the name is made again', async ({ page }) => {
	await call('NamespaceService/CreateNamespace', { namespace: { name: 'pinned' } });
	const access = await call<{ document: { etag?: string } }>('AccessService/GetAccess', {});
	await call('AccessService/CreateBinding', { binding: { name: 'pinned_viewers', role: 'viewer', scope: 'namespace:pinned', subjects: ['group:people:viewers'] }, etag: access.document.etag ?? '' });
	await signIn(page, '/admin/access', 'admin@example.test');
	await expect(page.getByTestId('binding-pinned-pinned_viewers')).toContainText('Pinned to ns_');
	const first = (await page.getByTestId('binding-pinned-pinned_viewers').textContent()) ?? '';
	await call('NamespaceService/DeleteNamespace', { name: 'pinned' });
	await call('NamespaceService/CreateNamespace', { namespace: { name: 'pinned' } });
	await page.reload();
	await expect(page.getByTestId('binding-pinned-pinned_viewers')).toContainText('Was pinned to ns_');
	await shot(page, 'binding-stale.png');
	await page.getByTestId('binding-repin-pinned_viewers').click();
	await page.getByTestId('binding-repin-confirm').click();
	await expect(page.getByTestId('binding-pinned-pinned_viewers')).toContainText('Pinned to ns_');
	expect(await page.getByTestId('binding-pinned-pinned_viewers').textContent()).not.toBe(first);
});

test('a trigger says who bound it, from its binding record and as verified', async ({ page }) => {
	await call('OrkflowService/ApplyOrkflow', { yaml: PLAIN_ORKFLOW, namespace: 'default' });
	const { trigger } = await call<{ trigger: { id: string } }>('TriggerService/CreateTrigger', { namespace: 'default', orkflowName: 'plain', name: 'bound' });
	await signIn(page, '/orkflows/plain?tab=triggers', 'admin@example.test');
	const bound = page.getByTestId(`trigger-bound-by-${trigger.id}`);
	await expect(bound).toContainText('Bound by');
	await expect(bound.locator('[data-principal-mark]')).toHaveText(/^verified/);
	await shot(page, 'trigger-bound-by.png');
});

test('Admin → Pools says, for each Orker, whether it serves identity and how far its store credential reaches', async ({ page }) => {
	await signIn(page, '/admin/pools', 'admin@example.test');
	// The Orker signs with the documented policy on the spec's own store: it
	// reports its credential scoped, and so serves identity.
	await expect(page.getByTestId(`orker-identity-store-${ORKER_ID}`)).toHaveText('Store scoped', { timeout: 60_000 });
	await expect(page.getByTestId(`orker-identity-serves-${ORKER_ID}`)).toHaveText('Serves identity');
	await shot(page, 'pools-identity.png');
});

// A task refused because a result it follows is not on record
// (REQUIRED_RESULT_NOT_RECORDED) needs a party that dispatches a task ahead
// of its approval: a fault this stack cannot make on demand. The real
// engine's GetRun answer for the approval run is read, and only the refused
// row's unrecorded_upstream is written into it, once naming a task of this
// run and once one of the run that started it; everything else on the page
// is the engine's.
test('a task refused for a result not on record names that task: this run’s as a link, the parent run’s by name', async ({ page }) => {
	expect(approvalRunId, 'the approval run test 5 submitted').not.toBe('');
	let upstream = 'approval';
	await page.route('**/orkstack.v1.RunService/GetRun', async (route) => {
		const response = await route.fetch();
		// The UI speaks Connect JSON; a binary answer would make this rewrite meaningless.
		expect(response.headers()['content-type'] ?? '').toContain('json');
		const body = (await response.json()) as { run?: { taskRuns?: { taskId: string; unrecordedUpstream?: string }[] } };
		for (const t of body.run?.taskRuns ?? []) if (t.taskId === 'mint') t.unrecordedUpstream = upstream;
		await route.fulfill({ response, json: body });
	});
	await signIn(page, `/runs/${approvalRunId}`, 'admin@example.test');
	await selectTask(page, 'mint');
	const line = page.getByTestId('task-mint-unrecorded-upstream');
	await expect(line).toContainText('the engine has no result on record for approval');
	await shot(page, 'run-unrecorded-upstream.png');
	await line.getByRole('button', { name: 'approval' }).click();
	await expect(page).toHaveURL(/[?&]task=approval\b/);

	upstream = 'deploy';
	await page.reload();
	await selectTask(page, 'mint');
	await expect(page.getByTestId('task-mint-unrecorded-upstream')).toContainText('the parent run’s task deploy');
	await expect(page.getByTestId('task-mint-unrecorded-upstream').getByRole('button')).toHaveCount(0);
});
