import { expect, test, type Page } from './test';
import { type ChildProcess, execFileSync } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { mkdirSync, mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { browserServerOwner } from './browser-server';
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
	spawnLogged,
	storeEnv,
	tcpOpen,
	temporalAddress,
	temporalNamespace,
	temporalReachable,
	uiDir,
	uiEnv,
	waitFor
} from './harness';

// A namespace's payload key and the webhooks it withholds runs from
// (docs/PAYLOAD_ENCRYPTION.md, docs/WEBHOOKS.md "Encrypted runs"), in a
// browser, against a real deployment that encrypts: an engine and an Orker
// of one release (payload encryption needs ORK_BUILD_ID), enforcing callers,
// an identity issuer, real Temporal and the object store, Dex for the
// browser's sign-in (test/tools/dexrun) and test/tools/devtoken for the
// admin's and the Orker's own credentials.
//
// What is measured here:
//   1. Namespace → Payload key selects a key: one payload_encryption.
//      allowed_keys does not list is refused by the server, and its message
//      is what the form shows; one it lists is saved, and the panel shows it
//      with its state "Not checked yet".
//   2. The panel names the subscriptions that receive the namespace's runs
//      and are sent none of them, and not the one that accepts them.
//   3. Admin → Webhooks marks each subscription in the namespace that
//      encrypts: sent in plaintext, or not sent; a subscription registered
//      with the checkbox, and one edited to accept, are marked sent.
//   4. A submit asks the key's provider, which is declared at a loopback
//      port nothing listens on: the provider is not answering, the submit is
//      refused, and the panel says "Not answering" and since when.
//   5. The engine restarted with allowed_keys that no longer list the key:
//      a submit is refused for it, and the panel says "Refused", with the
//      reason's code.
//   6. The run header: a run that is not encrypted carries no mark; one that
//      is carries the "data encrypted" plate, and, when its key cannot be
//      had, a line with the state, the provider's code and since when.
//
// What is real and what is not: everything but 6's encrypted run is real.
// 6 rewrites the engine's GetRun answer for a real run, because no engine
// fills a run's key state yet and this deployment's provider is dead. A provider that
// answers and refuses the key (a Vault that denies the engine's login) is
// not run: its classification is the Go tests' (internal/api
// payload_data_keys_test.go); the page's words for every state are held by
// test/payloadKey.test.ts. The restart in 5 stops this spec's own engine by
// its handle.
//
// Process hygiene: this spec signals only the processes it started.

const BUCKET = ownBucket('payload-key-ui');
const PORT = 18921;
const IDP_PORT = 18922;
// Nothing listens here: the vault provider the key is held by does not answer.
const DEAD_VAULT_PORT = 18923;
const ENGINE = `http://127.0.0.1:${PORT}`;
const IDP = `https://127.0.0.1:${IDP_PORT}/dex`;
const STAMP = Date.now().toString(36);
const TEMPORAL_NAMESPACE = temporalNamespace('payload-key-ui');
const DEPLOYMENT = `e2e-paykey-${STAMP}`;
const BUILD = 'e2e-paykey-v1';
const ORKER_ID = `orker-paykey-${STAMP}`;
const NS = 'payments';
const KEY = 'transit/ork-payments';
// Every user deploy/dex/config.yaml configures signs in with this password.
const PASSWORD = 'password';
const HOOK = 'http://127.0.0.1:18924';

const PROOF_DIR = process.env.ORK_PROOF_DIR ? path.join(process.env.ORK_PROOF_DIR, 'payload-key-ui') : path.join(uiDir, 'test-results', 'payload-key-ui');
const outPath = proofOut(PROOF_DIR);
const note = noteTo(path.join(PROOF_DIR, 'payload-key-ui-session.txt'));
const shot = (page: Page, name: string) => page.screenshot({ path: outPath(name), fullPage: true });

test.use({ ignoreHTTPSErrors: true });
// Serial and never retried: each test builds on the state the one before left.
test.describe.configure({ mode: 'serial', retries: 0 });

let dexID = '';
let adminToken = '';
let engineEnv: Record<string, string> = {};
let engine: ChildProcess | undefined;
let accepting = '';
let withheld = '';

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

/** submitRefused submits a run of NS and returns the server's refusal. */
async function submitRefused(): Promise<string> {
	try {
		await call('RunService/SubmitRun', { namespace: NS, orkflowName: 'plain' });
	} catch (e) {
		return String(e);
	}
	throw new Error('a submit under a key that cannot be had was admitted');
}

interface ReleaseAnswer {
	buildId: string;
	role?: string;
	engineReplicas?: number;
	orkers?: unknown[];
	blockers?: unknown[];
}
const release = async () => (await call<{ releases?: ReleaseAnswer[] }>('SystemService/ListReleases', {})).releases?.find((r) => r.buildId === BUILD);

function startEngine(name: string, allowedKeys: string): void {
	engine = spawnLogged(outPath(`${name}.log`), bin('ork'), [], {
		...engineEnv,
		...uiEnv(),
		ORK_PAYLOAD_ENCRYPTION_ALLOWED_KEYS: allowedKeys
	});
	note(`${name} on :${PORT} with allowed_keys ${allowedKeys}`);
}

async function signIn(page: Page, path0: string): Promise<void> {
	await page.goto(`${ENGINE}${path0}`);
	await expect(page).toHaveURL(/\/signin\?return=/);
	await page.getByTestId('signin-issuer-people').click();
	await expect(page).toHaveURL(new RegExp(`^${IDP}/auth`));
	await page.locator('input[name="login"]').fill('admin@example.test');
	await page.locator('input[name="password"]').fill(PASSWORD);
	await page.locator('button[type="submit"]').click();
	await expect(page.getByTestId('account-trigger')).toBeAttached();
}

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

test.beforeAll(async () => {
	test.setTimeout(600_000);
	ensureBucket(BUCKET);
	mkdirSync(PROOF_DIR, { recursive: true });
	if (!(await temporalReachable())) throw new Error(`Temporal is not reachable on ${temporalAddress()}`);
	if (!(await tcpOpen(9000))) throw new Error('the object store is not reachable on 127.0.0.1:9000');
	for (const p of [PORT, IDP_PORT, DEAD_VAULT_PORT]) if (await tcpOpen(p)) throw new Error(`port ${p} already in use`);
	ensureActivityImages();
	const dir = mkdtempSync(path.join(os.tmpdir(), 'payload-key-spec-'));

	const keys = path.join(dir, 'keys');
	execFileSync(bin('devtoken'), ['init', '-dir', keys], { cwd: repoRoot });
	const sign = (sub: string, out: string, ...claims: string[]) => {
		execFileSync(bin('devtoken'), ['sign', '-dir', keys, '-iss', 'orkstack-dev', '-aud', 'orkstack', '-sub', sub, '-ttl', '1h', ...claims.flatMap((c) => ['-claim', c]), '-out', out], { cwd: repoRoot });
		return out;
	};
	adminToken = readFileSync(sign('admin', path.join(dir, 'admin.token')), 'utf8').trim();
	const orkerToken = sign('orker', path.join(dir, 'orker.token'), `orker_id=${ORKER_ID}`);

	const started = JSON.parse(
		execFileSync(bin('dexrun'), [
			'start', '-dir', path.join(dir, 'dex'), '-addr', `127.0.0.1:${IDP_PORT}`, '-redirect', `${ENGINE}/v1/auth/callback/people`,
			'-proof', process.env.ORK_PROOF_ID ?? `e2e-${process.pid}`, '-owner', browserServerOwner()
		], { cwd: repoRoot, encoding: 'utf8' })
	) as { id: string; issuer: string; ca_file: string; secret_file: string };
	dexID = started.id;
	if (started.issuer !== IDP) throw new Error(`Dex's issuer is ${started.issuer}, not ${IDP}`);
	const signinKey = path.join(dir, 'signin.key');
	writeFileSync(signinKey, randomBytes(32), { mode: 0o600 });
	const engineKey = path.join(dir, 'engines-payload.key');
	writeFileSync(engineKey, randomBytes(32), { mode: 0o600 });

	// The key's provider, declared identically on the engine and the Orker.
	const providers = ['providers:', '  keys:', '    type: vault', `    address: https://127.0.0.1:${DEAD_VAULT_PORT}`, '    audience: vault.example.test'].join('\n');
	engineEnv = {
		...clusterEnv(TEMPORAL_NAMESPACE),
		...storeEnv(BUCKET),
		...catalogEnv,
		ORK_DEPLOYMENT_NAME: DEPLOYMENT,
		ORK_BUILD_ID: BUILD,
		ORK_HTTP_ADDR: `127.0.0.1:${PORT}`,
		ORK_PROVIDERS: providers,
		ORK_PAYLOAD_ENCRYPTION_ENABLED: 'true',
		ORK_PAYLOAD_ENCRYPTION_ENGINE_KEY_FILES: engineKey,
		ORK_AUTH_MODE: 'enforce',
		ORK_AUTH_PUBLIC_URL: ENGINE,
		ORK_AUTH_ADMINS: 'group:people:admins,claims:dev:sub=admin',
		ORK_AUTH_ORKERS: ['orkers:', '  - subject: claims:dev:sub=orker', '    pool: main', '    orker_ids: any'].join('\n'),
		ORK_AUTH_SIGNIN_KEY_FILES: signinKey,
		ORK_IDENTITY_SIGNING_KEY_FILES: path.join(keys, 'engine-signing.key'),
		ORK_IDENTITY_SIGNING_ALGORITHM: 'ES256',
		ORK_IDENTITY_SIGNING_VERIFY_PUBLISHED: 'false',
		ORK_IDENTITY_ISSUER: 'https://ork-id.example.test',
		PAYLOAD_KEY_WEB_SECRET: readFileSync(started.secret_file, 'utf8').trim(),
		ORK_AUTH_ISSUERS: [
			'issuers:',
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
			'        source: env:PAYLOAD_KEY_WEB_SECRET',
			'      cli_client_id: orkctl',
			'      scopes: [openid, email, groups, offline_access]',
			'  dev:',
			'    issuer: orkstack-dev',
			'    kind: service',
			'    dedicated: true',
			'    audiences: [orkstack]',
			'    algorithms: [ES256]',
			'    max_lifetime: 2h',
			'    orker_id_claim: orker_id',
			`    jwks_file: ${path.join(keys, 'dev-issuer.jwks.json')}`
		].join('\n')
	};

	startEngine('engine', 'keys * transit/ork-*');
	await waitFor('the engine', async () => (await fetch(`${ENGINE}/signin`).catch(() => null))?.ok === true, 120_000);
	spawnLogged(outPath(`${ORKER_ID}.log`), bin('orker'), [], {
		...clusterEnv(TEMPORAL_NAMESPACE),
		...storeEnv(BUCKET),
		...orkerEnv(ORKER_ID),
		ORK_DEPLOYMENT_NAME: DEPLOYMENT,
		ORK_BUILD_ID: BUILD,
		ORK_PROVIDERS: providers,
		ORK_ORKER_ID: ORKER_ID,
		ORK_ORKER_ENGINE_URL: ENGINE,
		ORK_ORKER_ENGINE_AUTH_METHOD: 'token_file',
		ORK_ORKER_ENGINE_AUTH_TOKEN_FILE: orkerToken
	});
	await waitFor('the release registered with an engine and an Orker, and no blockers', async () => {
		const r = await release().catch(() => undefined);
		return !!r && (r.engineReplicas ?? 0) >= 1 && (r.orkers ?? []).length >= 1 && (r.blockers ?? []).length === 0;
	}, 180_000);
	await call('SystemService/PromoteRelease', { buildId: BUILD });
	await waitFor('the release current', async () => (await release())?.role === 'RELEASE_ROLE_CURRENT', 60_000);

	await call('NamespaceService/CreateNamespace', { namespace: { name: NS } });
	await call('OrkflowService/ApplyOrkflow', { yaml: PLAIN_ORKFLOW, namespace: NS });
	type Registered = { webhook: { id: string } };
	accepting = (await call<Registered>('WebhookService/RegisterWebhook', { url: `${HOOK}/accepts`, namespace: NS, acknowledgePlaintextRuns: true })).webhook.id;
	withheld = (await call<Registered>('WebhookService/RegisterWebhook', { url: `${HOOK}/withheld`, namespace: NS })).webhook.id;
	note(`subscriptions ${accepting} (accepts plaintext) and ${withheld} (does not)`);
});

test.afterAll(async () => {
	await killStarted();
	try {
		if (dexID) execFileSync(bin('dexrun'), ['stop', dexID], { cwd: repoRoot });
	} finally {
		removeBucket(BUCKET);
	}
});

test('1–2. the key panel refuses a key the deployment does not list, selects one it does, and names the subscriptions withheld from', async ({ page }) => {
	await signIn(page, `/admin/namespaces/show?name=${NS}`);
	const panel = page.getByTestId(`ns-key-${NS}`);
	await expect(panel.getByTestId(`ns-key-state-${NS}`)).toHaveText('Not encrypted');
	await panel.getByTestId(`ns-key-edit-${NS}`).click();

	// Nothing named yet: no problem is announced as the form opens; a save
	// names each part, and sends nothing.
	await expect(panel.getByTestId('ns-key-form-problems')).toHaveCount(0);
	await panel.getByTestId('ns-key-form-save').click();
	await expect(panel.getByTestId('ns-key-form-problems')).toContainText('Name the provider.');
	await expect(panel.getByTestId('ns-key-form-save')).toBeDisabled();

	await panel.getByTestId('ns-key-form-provider').fill('keys');
	await panel.getByTestId('ns-key-form-principal').fill('ork-payments');
	await panel.getByTestId('ns-key-form-key').fill('transit/other');
	await panel.getByTestId('ns-key-form-save').click();
	await expect(panel.getByTestId('ns-key-form-error')).toContainText("is not one the deployment's payload_encryption.allowed_keys lists");
	await shot(page, 'key-refused-in-form.png');
	const unchanged = await call<{ namespace: { identity?: { payloadEncryption?: unknown } } }>('NamespaceService/GetNamespace', { name: NS });
	expect(unchanged.namespace.identity?.payloadEncryption, 'a refused key is not saved').toBeUndefined();

	await panel.getByTestId('ns-key-form-key').fill(KEY);
	await panel.getByTestId('ns-key-form-save').click();
	await expect(panel.getByTestId(`ns-key-saved-${NS}`)).toHaveText('Saved: new runs are encrypted under this key.');
	await expect(panel.getByTestId(`ns-key-key-${NS}`)).toContainText(KEY);
	await expect(panel.getByTestId(`ns-key-key-${NS}`)).toContainText('ork-payments');
	await expect(panel.getByTestId(`ns-key-state-${NS}`)).toHaveText('Not checked yet');
	await expect(panel.getByTestId(`ns-key-data-key-${NS}`)).toContainText('None yet');

	// The subscriptions its runs are withheld from: the one that does not
	// accept them in plaintext, not the one that does.
	await expect(panel.getByTestId(`ns-key-webhook-${withheld}`)).toBeVisible();
	await expect(panel.getByTestId(`ns-key-webhook-${accepting}`)).toHaveCount(0);
	await shot(page, 'key-selected.png');
});

test('3. Admin → Webhooks marks each subscription of a namespace that encrypts, and the checkbox gives the acknowledgment', async ({ page }) => {
	await signIn(page, '/admin/webhooks');
	await expect(page.getByTestId(`webhook-plaintext-${accepting}`)).toHaveText('Accepts encrypted runs in plaintext');
	await expect(page.getByTestId(`webhook-withheld-${withheld}`)).toHaveText('Encrypted runs not sent');

	// Registered with the checkbox: marked sent.
	await page.getByTestId('webhook-url').fill(`${HOOK}/registered`);
	await page.getByTestId('webhook-namespace').fill(NS);
	await page.getByTestId('webhook-plaintext').check();
	await page.getByTestId('register-webhook').click();
	await expect(page.getByTestId('webhook-secret-once')).toBeVisible();
	const listed = await call<{ webhooks: { id: string; url: string; plaintextRunsAcknowledged?: boolean }[] }>('WebhookService/ListWebhooks', {});
	const registered = listed.webhooks.find((w) => w.url === `${HOOK}/registered`);
	if (!registered) throw new Error('the registration is not listed by the engine');
	expect(registered.plaintextRunsAcknowledged, 'the checkbox registered the acknowledgment').toBe(true);
	await expect(page.getByTestId(`webhook-plaintext-${registered.id}`)).toBeVisible();

	// Edited to accept: marked sent, and the engine holds it.
	await page.getByTestId(`edit-webhook-${withheld}`).click();
	await expect(page.getByTestId('webhook-edit-plaintext')).not.toBeChecked();
	await page.getByTestId('webhook-edit-plaintext').check();
	await shot(page, 'webhook-edit-acknowledge.png');
	await page.getByTestId('webhook-edit-submit').click();
	await expect(page.getByTestId('webhook-edit-submit')).toBeHidden();
	await expect(page.getByTestId(`webhook-plaintext-${withheld}`)).toHaveText('Accepts encrypted runs in plaintext');
	const after = await call<{ webhooks: { id: string; plaintextRunsAcknowledged?: boolean }[] }>('WebhookService/ListWebhooks', {});
	expect(after.webhooks.find((w) => w.id === withheld)?.plaintextRunsAcknowledged).toBe(true);
	await shot(page, 'webhooks-marked.png');
});

test('4. a key whose provider does not answer refuses new runs, and the panel says so and since when', async ({ page }) => {
	note(`refused submit: ${await submitRefused()}`);
	await signIn(page, `/admin/namespaces/show?name=${NS}`);
	const panel = page.getByTestId(`ns-key-${NS}`);
	await expect(panel.getByTestId(`ns-key-state-${NS}`)).toHaveText('Not answering', { timeout: 30_000 });
	await expect(panel.getByTestId(`ns-key-sentence-${NS}`)).toContainText('new runs are refused until it does');
	await expect(panel.getByTestId(`ns-key-since-${NS}`)).toBeVisible();
	await shot(page, 'key-not-answering.png');
});

test('5. a key the deployment no longer lists refuses new runs, and the panel says "Refused" with its code; clearing it ends encryption', async ({ page }) => {
	test.setTimeout(240_000);
	// This spec's own engine, by its handle, restarted with a list that no
	// longer names the key.
	const old = engine!;
	old.kill('SIGTERM');
	await waitFor('the first engine gone', async () => old.exitCode !== null || old.signalCode !== null, 30_000);
	startEngine('engine-narrowed', 'keys * transit/none-*');
	await waitFor('the engine again', async () => (await fetch(`${ENGINE}/signin`).catch(() => null))?.ok === true, 120_000);

	expect(await submitRefused()).toContain('no longer one payload_encryption.allowed_keys lists');
	await signIn(page, `/admin/namespaces/show?name=${NS}`);
	const panel = page.getByTestId(`ns-key-${NS}`);
	await expect(panel.getByTestId(`ns-key-state-${NS}`)).toHaveText('Refused');
	await expect(panel.getByTestId(`ns-key-sentence-${NS}`)).toContainText('(KeyNotAllowed)');
	await expect(panel.getByTestId(`ns-key-sentence-${NS}`)).toContainText('Runs already admitted go on.');
	await shot(page, 'key-refused.png');

	// Cleared, the namespace is not encrypted.
	await panel.getByTestId(`ns-key-edit-${NS}`).click();
	await panel.getByTestId('ns-key-form-clear').click();
	await expect(panel.getByTestId(`ns-key-saved-${NS}`)).toHaveText('Cleared: new runs are not encrypted.');
	await expect(panel.getByTestId(`ns-key-state-${NS}`)).toHaveText('Not encrypted');
});

test('6. the run header marks an encrypted run, and says when its key cannot be had, with the code and since when', async ({ page }) => {
	// The key is cleared (5), so this run is admitted and is not encrypted:
	// its header carries no mark and no key line, as the engine reports it.
	const submitted = await call<{ run?: { id?: string } }>('RunService/SubmitRun', { namespace: NS, orkflowName: 'plain' });
	const runId = submitted.run?.id ?? '';
	expect(runId, 'the admitted run').not.toBe('');
	note(`plaintext run ${runId}`);
	await signIn(page, `/runs/${runId}?ns=${NS}`);
	await expect(page.getByTestId('run-id')).toBeVisible();
	await expect(page.getByTestId('run-payload-encrypted')).toHaveCount(0);
	await expect(page.getByTestId('run-payload-key')).toHaveCount(0);

	// An encrypted run needs a key a provider gives, and this deployment's
	// provider is dead (4); no engine fills a run's key state yet
	// (docs/PAYLOAD_ENCRYPTION.md, "What is still to come"). So the engine's
	// own answer is rewritten, as identity-ui.spec.ts rewrites one, to say
	// what it will say of such a run: encrypted, and its key in each state.
	const since = new Date(Date.now() - 5 * 60_000).toISOString();
	let said: Record<string, unknown> = {};
	await page.route('**/orkstack.v1.RunService/GetRun', async (route) => {
		const response = await route.fetch();
		expect(response.headers()['content-type'] ?? '').toContain('json');
		const body = (await response.json()) as { run?: Record<string, unknown> };
		if (body.run) Object.assign(body.run, said);
		await route.fulfill({ response, json: body });
	});

	said = { payloadEncrypted: true, payloadKeyState: 'PAYLOAD_KEY_STATE_ADMITS' };
	await page.reload();
	const mark = page.getByTestId('run-payload-encrypted');
	await expect(mark).toContainText('data');
	await expect(mark).toContainText('encrypted');
	await expect(page.getByTestId('run-payload-key')).toHaveCount(0);

	said = { payloadEncrypted: true, payloadKeyState: 'PAYLOAD_KEY_STATE_NOT_ANSWERING', payloadKeyDetail: 'ServiceUnavailable', payloadKeySince: since };
	await page.reload();
	const line = page.getByTestId('run-payload-key');
	await expect(line.getByTestId('run-payload-key-state')).toHaveText('Key not answering');
	await expect(line.getByTestId('run-payload-key-sentence')).toHaveText('Its key’s provider is not answering (ServiceUnavailable): this page shows what the run’s last saved state holds.');
	await expect(line.getByTestId('run-payload-key-since')).toBeVisible();
	await expect(page.getByTestId('run-payload-encrypted')).toBeVisible();
	await shot(page, 'run-key-not-answering.png');

	said = { payloadEncrypted: true, payloadKeyState: 'PAYLOAD_KEY_STATE_REFUSED', payloadKeyDetail: 'KeyNotAllowed', payloadKeySince: since };
	await page.reload();
	await expect(line.getByTestId('run-payload-key-state')).toHaveText('Key refused');
	await expect(line.getByTestId('run-payload-key-sentence')).toContainText('refused the key (KeyNotAllowed)');
	await shot(page, 'run-key-refused.png');
});
