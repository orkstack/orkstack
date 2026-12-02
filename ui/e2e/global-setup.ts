import { execFileSync } from 'node:child_process';
import { existsSync, mkdtempSync } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { startBrowserServer } from './browser-server';
import { ensureUIBuild } from './build-ui';

// Everything every spec needs built, built ONCE per Playwright run rather than
// in each spec's beforeAll (which was 39 vite builds and as many Go builds of
// each binary per run):
//
//   - the binaries the specs start (harness.ts bin()). Under a proof they are
//     the proof's own, built from the tree it proves into proof/<name>/bin and
//     exported as ORK_TEST_BIN_DIR; this only builds what is missing there.
//     Outside a proof they go to a temporary directory global-teardown.ts
//     removes. Never the repository's bin/ (AGENTS.md §11.1).
//   - the UI, `vite build` into ui/build, the static build every spec's
//     engine serves at its own origin (ORK_UI_DIR, harness.ts uiEnv), so the
//     `ork` built above need not hold a UI of its own and the order of the
//     two builds does not matter — rebuilt only when the hash of its inputs
//     differs from the one the last build left beside it (build-hash.ts), so
//     the second invocation of a proof's two, a run by hand after no change,
//     and a proof that built it during its ordinary integration jobs
//     (build-ui.ts) serve the build already there;
//   - the browser server, in a container and so in a network namespace of
//     its own (browser-server.ts says why), its endpoint exported as
//     ORK_E2E_BROWSER_WS for playwright.config.ts to connect every worker
//     to, and its container id as ORK_E2E_BROWSER_CONTAINER for
//     global-teardown.ts to stop. A server already named by the environment
//     (scripts/proof.sh starts one for both of a proof's invocations) is used
//     as it is and left running. ORK_E2E_BROWSER=host skips it and drives
//     the host's own Chromium, for a developer without the image.
//
// It imports nothing from harness.ts on purpose: the harness holds per-worker
// state (the processes a spec started), and the setup runs in the runner.

const uiDir = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const repoRoot = path.resolve(uiDir, '..');

/** The binaries the specs run, and the package each is built from. */
export const suiteBinaries: Record<string, string> = {
	ork: './cmd/ork',
	orker: './cmd/orker',
	orkctl: './cmd/orkctl',
	'cosign-sign': './test/tools/cosign-sign',
	// Starts Dex, the identity provider the sign-in spec signs people in at.
	dexrun: './test/tools/dexrun',
	devtoken: './test/tools/devtoken',
	seaweedscope: './test/tools/seaweedscope',
	'deaf-poller': './test/tools/deaf-poller',
	// The helpers specs used to `go run`: a compile and link per call (about
	// 24 calls a run) against a build once here.
	'bucket-ensure': './test/tools/bucket-ensure',
	'reclaim-run': './test/tools/reclaim-run',
	generations: './test/tools/generations',
	'archive-legacy-run': './test/tools/archive-legacy-run',
	'archive-sized-run': './test/tools/archive-sized-run',
	'audit-seed': './test/tools/audit-seed'
};

export default function globalSetup(): void {
	let dir = process.env.ORK_TEST_BIN_DIR;
	if (!dir) {
		dir = mkdtempSync(path.join(os.tmpdir(), 'orkstack-e2e-bin-'));
		process.env.ORK_TEST_BIN_DIR = dir;
		process.env.ORK_E2E_OWN_BIN_DIR = dir;
	}
	for (const [name, pkg] of Object.entries(suiteBinaries)) {
		const target = path.join(dir, name);
		if (!existsSync(target)) {
			execFileSync('go', ['build', '-o', target, pkg], { cwd: repoRoot, stdio: 'inherit' });
		}
	}
	ensureUIBuild(uiDir);
	if (process.env.ORK_E2E_BROWSER === 'host') {
		console.log('e2e: ORK_E2E_BROWSER=host: driving the host\'s own Chromium, in the host\'s network namespace');
		return;
	}
	if (process.env.ORK_E2E_BROWSER_WS) {
		console.log(`e2e: browser server at ${process.env.ORK_E2E_BROWSER_WS} (started outside this run, left to its starter)`);
		return;
	}
	const server = startBrowserServer(process.env.ORK_PROOF_ID ?? `e2e-${process.pid}`);
	process.env.ORK_E2E_BROWSER_WS = server.wsEndpoint;
	process.env.ORK_E2E_BROWSER_CONTAINER = server.container;
	process.env.ORK_E2E_OWN_BROWSER_CONTAINER = server.container;
	console.log(`e2e: browser server ${server.image} in container ${server.container.slice(0, 12)} at ${server.wsEndpoint}`);
}
