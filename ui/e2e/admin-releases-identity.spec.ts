import { expect, test, type Page } from './test';
import { execFileSync } from 'node:child_process';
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

// Admin → Releases and the runs that use task identity (docs/DEPLOY.md §4,
// "Rolling back past task identity"), against a real enforcing deployment of
// two releases: engines and Orkers started with ORK_BUILD_ID, real Temporal
// and the object store, Dex for the browser's sign-in (test/tools/dexrun),
// and test/tools/devtoken for the admin's and the Orkers' own credentials, as
// the development stack issues them.
//
// What is real and what is not, case by case:
//
//   1. A count needs a run that holds an identity, and the engine admits one
//      only while every Orker of its pool has a storage credential confirmed
//      scoped to an Orker's prefixes (POOL_NO_IDENTITY_SUPPORT; identity.
//      unscoped_orkers: report does not lift it). On this host that is a
//      SeaweedFS identity granted through `weed shell s3.configure`, which
//      rewrites the shared store's identities for every proof on the host, so
//      a spec does not make one. Only V1's count is rewritten into the real
//      engine's answer; the counting itself is proven by the Go tests of
//      internal/api (releases_identity_test.go).
//   2. A count not taken is a fault this stack cannot make on demand: it
//      needs a cluster that does not index such runs, or a run index that
//      does not answer, and this one does both. Only that release's
//      identity fields are rewritten in the real engine's answer, with the
//      engine's own sentence (internal/api/releases.go,
//      identityRunsNotIndexed); the page must show it as its reason, never
//      as 0.
//   3. A promotion refused for such runs needs an engine of the target
//      release that lacks task identity, and every engine here is one build
//      that has it. The refusal is the engine's own sentence
//      (refuseStrandedIdentityRuns), fulfilled for that one call; the
//      dialog must show it and the `--abandon-identity-runs` command, and
//      offer no button that sends the override.
//
// The Orkers' store credential is the deployment's own, not one scoped to an
// Orker's prefixes; nothing here submits a run that holds an identity.
//
// Process hygiene: this spec signals only the processes it started.

const BUCKET = ownBucket('releases-identity');
const PORT_V1 = 18783;
const PORT_V2 = 18784;
const IDP_PORT = 18785;
const ENGINE = `http://127.0.0.1:${PORT_V1}`;
const IDP = `https://127.0.0.1:${IDP_PORT}/dex`;
const STAMP = Date.now().toString(36);
const TEMPORAL_NAMESPACE = temporalNamespace('releases-identity');
const DEPLOYMENT = `e2e-relid-${STAMP}`;
const V1 = 'e2e-id-v1';
const V2 = 'e2e-id-v2';
const ORKER_V1 = `orker-relid-v1-${STAMP}`;
const ORKER_V2 = `orker-relid-v2-${STAMP}`;
const NOT_INDEXED = 'the cluster does not index them (docs/DEPLOY.md §4, "Rolling back past task identity")';
// Every user deploy/dex/config.yaml configures signs in with this password.
const PASSWORD = 'password';

const PROOF_DIR = process.env.ORK_PROOF_DIR
	? path.join(process.env.ORK_PROOF_DIR, 'admin-releases-identity')
	: path.join(uiDir, 'test-results', 'admin-releases-identity');
const outPath = proofOut(PROOF_DIR);
const note = noteTo(path.join(PROOF_DIR, 'admin-releases-identity-session.txt'));
const shot = (page: Page, name: string) => page.screenshot({ path: outPath(name), fullPage: true });

test.use({ ignoreHTTPSErrors: true });
test.describe.configure({ mode: 'serial' });

let dexID = '';
let adminToken = '';
let engineEnv: Record<string, string> = {};

/** call asks the v1 engine as the admin devtoken signed for. */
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

interface ReleaseAnswer {
	buildId: string;
	role?: string;
	engineReplicas?: number;
	orkers?: unknown[];
	blockers?: unknown[];
	openIdentityRuns?: string;
	identityRunsUnavailableReason?: string;
}
const releaseOf = async (build: string) => (await call<{ releases?: ReleaseAnswer[] }>('SystemService/ListReleases', {})).releases?.find((r) => r.buildId === build);
const ready = async (build: string) => {
	const r = await releaseOf(build).catch(() => undefined);
	return !!r && (r.engineReplicas ?? 0) >= 1 && (r.orkers ?? []).length >= 1 && (r.blockers ?? []).length === 0;
};

function startEngine(name: string, port: number, build: string, serveUI: boolean): void {
	spawnLogged(outPath(`${name}.log`), bin('ork'), [], {
		...engineEnv,
		...(serveUI ? uiEnv() : {}),
		ORK_BUILD_ID: build,
		ORK_HTTP_ADDR: `127.0.0.1:${port}`
	});
	note(`engine ${name} on :${port} (ORK_BUILD_ID=${build})`);
}

/** startOrker starts one Orker of build, with a token naming it as orker_id. */
function startOrker(id: string, build: string, token: string): void {
	spawnLogged(outPath(`${id}.log`), bin('orker'), [], {
		...clusterEnv(TEMPORAL_NAMESPACE),
		...storeEnv(BUCKET),
		...orkerEnv(id),
		ORK_DEPLOYMENT_NAME: DEPLOYMENT,
		ORK_BUILD_ID: build,
		ORK_ORKER_ID: id,
		ORK_ORKER_ENGINE_URL: ENGINE,
		ORK_ORKER_ENGINE_AUTH_METHOD: 'token_file',
		ORK_ORKER_ENGINE_AUTH_TOKEN_FILE: token
	});
	note(`orker ${id} started (ORK_BUILD_ID=${build})`);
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

test.beforeAll(async () => {
	test.setTimeout(600_000);
	ensureBucket(BUCKET);
	mkdirSync(PROOF_DIR, { recursive: true });
	if (!(await temporalReachable())) throw new Error(`Temporal is not reachable on ${temporalAddress()}`);
	if (!(await tcpOpen(9000))) throw new Error('the object store is not reachable on 127.0.0.1:9000');
	for (const p of [PORT_V1, PORT_V2, IDP_PORT]) if (await tcpOpen(p)) throw new Error(`port ${p} already in use`);
	ensureActivityImages();
	const dir = mkdtempSync(path.join(os.tmpdir(), 'releases-identity-spec-'));

	// The admin's and the Orkers' credentials, and the engines' signing key.
	const keys = path.join(dir, 'keys');
	execFileSync(bin('devtoken'), ['init', '-dir', keys], { cwd: repoRoot });
	const sign = (sub: string, out: string, ...claims: string[]) => {
		execFileSync(bin('devtoken'), ['sign', '-dir', keys, '-iss', 'orkstack-dev', '-aud', 'orkstack', '-sub', sub, '-ttl', '1h', ...claims.flatMap((c) => ['-claim', c]), '-out', out], { cwd: repoRoot });
		return out;
	};
	adminToken = readFileSync(sign('admin', path.join(dir, 'admin.token')), 'utf8').trim();
	const tokenV1 = sign('orker', path.join(dir, 'orker-v1.token'), `orker_id=${ORKER_V1}`);
	const tokenV2 = sign('orker', path.join(dir, 'orker-v2.token'), `orker_id=${ORKER_V2}`);

	// Dex, labelled with the proof (or this worker) it lives for.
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

	engineEnv = {
		...clusterEnv(TEMPORAL_NAMESPACE),
		...storeEnv(BUCKET),
		...catalogEnv,
		ORK_DEPLOYMENT_NAME: DEPLOYMENT,
		ORK_AUTH_MODE: 'enforce',
		ORK_AUTH_PUBLIC_URL: ENGINE,
		ORK_AUTH_ADMINS: 'group:people:admins,claims:dev:sub=admin',
		ORK_AUTH_ORKERS: ['orkers:', '  - subject: claims:dev:sub=orker', '    pool: main', '    orker_ids: any'].join('\n'),
		ORK_AUTH_SIGNIN_KEY_FILES: signinKey,
		ORK_IDENTITY_SIGNING_KEY_FILES: path.join(keys, 'engine-signing.key'),
		ORK_IDENTITY_SIGNING_ALGORITHM: 'ES256',
		ORK_IDENTITY_SIGNING_VERIFY_PUBLISHED: 'false',
		ORK_IDENTITY_ISSUER: 'https://ork-id.example.test',
		RELEASES_IDENTITY_WEB_SECRET: readFileSync(started.secret_file, 'utf8').trim(),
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
			'        source: env:RELEASES_IDENTITY_WEB_SECRET',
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

	startEngine('engine-v1', PORT_V1, V1, true);
	await waitFor('the v1 engine', async () => (await fetch(`${ENGINE}/signin`).catch(() => null))?.ok === true, 120_000);
	startOrker(ORKER_V1, V1, tokenV1);
	await waitFor('v1 registered with an engine and an Orker, and no blockers', () => ready(V1), 180_000);
	await call('SystemService/PromoteRelease', { buildId: V1 });
	await waitFor('v1 current', async () => (await releaseOf(V1))?.role === 'RELEASE_ROLE_CURRENT', 60_000);
	note(`${V1} promoted`);

	// A second release, which the page may offer to promote.
	startEngine('engine-v2', PORT_V2, V2, false);
	startOrker(ORKER_V2, V2, tokenV2);
	await waitFor('v2 registered with an engine and an Orker, and no blockers', () => ready(V2), 180_000);
	note(`${V2} ready as a candidate`);
});

test.afterAll(async () => {
	await killStarted();
	try {
		if (dexID) execFileSync(bin('dexrun'), ['stop', dexID], { cwd: repoRoot });
	} finally {
		removeBucket(BUCKET);
	}
});

test('a run that uses task identity is counted on its release', async ({ page }) => {
	test.setTimeout(120_000);
	// Case 1 above: only V1's count is rewritten into the real engine's answer.
	await page.route('**/orkstack.v1.SystemService/ListReleases', async (route) => {
		const response = await route.fetch();
		const body = (await response.json()) as { releases?: ReleaseAnswer[] };
		for (const release of body.releases ?? []) if (release.buildId === V1) release.openIdentityRuns = '1';
		await route.fulfill({ response, json: body });
	});
	try {
		await signIn(page, '/admin/releases');
		await expect(page.getByTestId(`release-identity-runs-${V1}`)).toHaveText(
			'1 run uses task identity: no release whose engines lack task identity may be promoted while it is open'
		);
		await shot(page, 'admin-releases-identity-count.png');
		note(`the page counts the run on ${V1}`);
	} finally {
		await page.unroute('**/orkstack.v1.SystemService/ListReleases');
	}
});

test('a count not taken says why, and a promotion refused for such runs names the CLI', async ({ page }) => {
	test.setTimeout(120_000);
	// Case 2 above: only V2's identity fields are rewritten.
	await page.route('**/orkstack.v1.SystemService/ListReleases', async (route) => {
		const response = await route.fetch();
		const body = (await response.json()) as { releases?: ReleaseAnswer[] };
		for (const release of body.releases ?? []) {
			if (release.buildId === V2) {
				release.identityRunsUnavailableReason = NOT_INDEXED;
				delete release.openIdentityRuns;
			}
		}
		await route.fulfill({ response, json: body });
	});
	// Case 3 above: the engine's own refusal, for this one call.
	const refusal =
		`1 run that uses task identity is open, and release ${V2} cannot carry them (1 engine process of it lack task identity): ` +
		'they would stop until an engine that can carry them returns. Let them finish, or pass --abandon-identity-runs to promote it anyway (docs/UPGRADING.md)';
	let refused = 0;
	await page.route('**/orkstack.v1.SystemService/PromoteRelease', async (route) => {
		refused++;
		await route.fulfill({ status: 400, contentType: 'application/json', json: { code: 'failed_precondition', message: refusal } });
	});
	try {
		await signIn(page, '/admin/releases');
		await expect(page.getByTestId(`release-identity-runs-${V2}`)).toHaveText(`Runs that use task identity could not be counted: ${NOT_INDEXED}`);
		await shot(page, 'admin-releases-identity-not-counted.png');

		await page.getByTestId(`release-promote-${V2}`).click();
		await expect(page.getByTestId('release-dialog-accept')).toBeEnabled();
		await expect(page.getByTestId('release-dialog-abandon')).toHaveCount(0);
		await page.getByTestId('release-dialog-accept').click();
		await expect(page.getByTestId('release-dialog-error')).toContainText(refusal);
		await expect(page.getByTestId('release-dialog-abandon')).toBeVisible();
		await page.getByTestId('release-dialog-abandon-cli-trigger').click();
		await expect(page.getByTestId('release-dialog-abandon-cli-popover')).toContainText(`orkctl release promote ${V2} --abandon-identity-runs`);
		// The override stays a command: the dialog offers no button that sends it.
		await expect(page.getByRole('button', { name: /abandon/i })).toHaveCount(0);
		await shot(page, 'admin-releases-identity-refused.png');
		expect(refused).toBe(1);
		note('a promotion refused for runs that use task identity shows the refusal and the --abandon-identity-runs command');
		await page.getByTestId('release-dialog-cancel').click();
		// Nothing was promoted: v1 is still current.
		await expect(page.getByTestId(`release-role-${V1}`)).toHaveText('current');
	} finally {
		await page.unroute('**/orkstack.v1.SystemService/PromoteRelease');
		await page.unroute('**/orkstack.v1.SystemService/ListReleases');
	}
});
