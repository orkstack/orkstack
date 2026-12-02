// A store of a spec's own whose Orker credential is scoped: what a spec
// needs to submit a run that holds a task identity. The engine admits such a
// run only while every Orker of its pool has a store credential confirmed
// scoped to an Orker's prefixes (POOL_NO_IDENTITY_SUPPORT; docs/DEPLOY.md,
// "An Orker's own storage credential"), and the shared store's identities are
// every proof's on the host, so a spec never rewrites them.
//
// It is the real store, not a stand-in: the SeaweedFS image
// deploy/docker-compose.yml pins, with an identity file of its own: an
// administrator the engine signs with, and the documented Orker policy
// (test/tools/seaweedscope, the policy `make up` grants the development
// Orker) the Orker signs with. Docker picks its port. It is labelled with
// the process it lives for, so a sweep stops it if the run is killed, and
// `--rm` removes its data with it. cmd/orkctl's
// TestIntegration_TheDocumentedOrkerPolicyHoldsOnSeaweedFS runs the same
// store in Go.
import { execFileSync } from 'node:child_process';
import { chmodSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { browserServerOwner } from './browser-server';
import { bin, repoRoot, storeEnv, waitFor } from './harness';

export interface ScopedStore {
	/** The container, for stopScopedStore. */
	container: string;
	/** The directory holding its identity file, which stopScopedStore removes. */
	dir: string;
	/** What the spec's engine is started with: the store, its bucket and the administrator's key. */
	engineEnv: Record<string, string>;
	/** What the spec's Orker is started with: the store, its bucket and the key the Orker policy scopes. */
	orkerEnv: Record<string, string>;
}

const ADMIN_KEY = { ORK_S3_ACCESS_KEY: 'scoped-admin', ORK_S3_SECRET_KEY: 'scoped-admin-secret' };
const ORKER_KEY = { ORK_S3_ACCESS_KEY: 'scoped-orker', ORK_S3_SECRET_KEY: 'scoped-orker-secret' };

/** seaweedImage is the SeaweedFS the development stack pins, read from deploy/docker-compose.yml so the two cannot drift. */
function seaweedImage(): string {
	const compose = readFileSync(path.join(repoRoot, 'deploy', 'docker-compose.yml'), 'utf8');
	const image = compose.match(/image: (chrislusf\/seaweedfs:[^\s@]+@sha256:[0-9a-f]{64})/)?.[1];
	if (!image) throw new Error('deploy/docker-compose.yml pins no SeaweedFS image by digest');
	return image;
}

/**
 * startScopedStore starts a SeaweedFS for `bucket` and makes the bucket as
 * its administrator once it answers. Call stopScopedStore when the spec ends.
 */
export async function startScopedStore(bucket: string): Promise<ScopedStore> {
	const actions = execFileSync(bin('seaweedscope'), ['-bucket', bucket], { encoding: 'utf8' }).trim().split(',');
	const dir = mkdtempSync(path.join(os.tmpdir(), 'scoped-store-'));
	const config = path.join(dir, 's3.json');
	writeFileSync(
		config,
		JSON.stringify({
			identities: [
				{ name: 'admin', credentials: [{ accessKey: ADMIN_KEY.ORK_S3_ACCESS_KEY, secretKey: ADMIN_KEY.ORK_S3_SECRET_KEY }], actions: ['Admin', 'Read', 'Write', 'List', 'Tagging'] },
				{ name: 'orker', credentials: [{ accessKey: ORKER_KEY.ORK_S3_ACCESS_KEY, secretKey: ORKER_KEY.ORK_S3_SECRET_KEY }], actions }
			]
		}),
		{ mode: 0o644 }
	);
	// The daemon reads the file as another user.
	chmodSync(dir, 0o755);
	const container = execFileSync(
		'docker',
		[
			'run', '-d', '--rm',
			'--label', `orkstack.proof=${process.env.ORK_PROOF_ID ?? `e2e-${process.pid}`}`,
			'--label', `orkstack.proof.owner=${browserServerOwner()}`,
			'--label', 'orkstack.e2e=scoped-store',
			'-p', '127.0.0.1::8333',
			'-v', `${config}:/etc/s3.json:ro`,
			seaweedImage(), 'mini', '-dir=/data', '-s3.config=/etc/s3.json', '-s3.autoCreateBucket=false'
		],
		{ encoding: 'utf8' }
	).trim();
	try {
		const published = execFileSync('docker', ['port', container, '8333/tcp'], { encoding: 'utf8' }).split('\n').map((l) => l.trim()).filter(Boolean)[0] ?? '';
		const port = published.slice(published.lastIndexOf(':') + 1);
		if (!port) throw new Error(`docker published no port for the scoped store ${container}`);
		const store = { ...storeEnv(bucket), ORK_S3_ENDPOINT: `http://127.0.0.1:${port}` };
		// The bucket, made by the administrator once the store answers; the last
		// refusal is kept, so a store that never answers says why.
		let last = '';
		try {
			await waitFor(`the scoped store ${container} and its bucket ${bucket}`, async () => {
				try {
					execFileSync(bin('bucket-ensure'), [], { cwd: repoRoot, env: { ...process.env, ...store, ...ADMIN_KEY, ORK_BUCKET_ACTION: 'ensure' }, stdio: 'pipe' });
					return true;
				} catch (err) {
					last = String((err as { stderr?: Buffer }).stderr ?? err);
					return false;
				}
			}, 90_000);
		} catch (err) {
			throw new Error(`${err}: the last answer: ${last}`);
		}
		return { container, dir, engineEnv: { ...store, ...ADMIN_KEY }, orkerEnv: { ...store, ...ORKER_KEY } };
	} catch (err) {
		stopScopedStore({ container, dir });
		throw err;
	}
}

/** stopScopedStore stops exactly the container startScopedStore started (`--rm` removes it and its data) and removes its identity file. */
export function stopScopedStore(store: Pick<ScopedStore, 'container' | 'dir'>): void {
	try {
		if (store.container) execFileSync('docker', ['stop', '-t', '2', store.container], { stdio: 'ignore' });
	} catch {
		// Already gone: the daemon restarted, or a sweep took it.
	}
	rmSync(store.dir, { recursive: true, force: true });
}
