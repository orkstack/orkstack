import { expect, test, type Page } from './test';
import { execFileSync } from 'node:child_process';
import { mkdirSync, writeFileSync } from 'node:fs';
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
	rpc as callEngine,
	spawnLogged,
	startTranscript,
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
import { inspectTask, taskMapCellCenter } from './uiHelpers';
import { budgetNote, scaledBudgetMs } from './budget';

// The run detail page at a task ceiling (spec E7, the run-page case of T7),
// shared by two spec files: run-page-ceiling.spec.ts at the deployment's
// default engine.orkflow_max_tasks (4,000), which the nightly tier and the
// pre-release gate run (scripts/proof-nightly-specs.txt), and
// run-page-reduced-ceiling.spec.ts at a ceiling lowered to 1,000, the merge
// gate's positive control — as the Go side proves its ceilings reduced
// (AGENTS.md §11). Each file is its own bucket, Temporal namespace, ports,
// Orker and transcript.
//
// A file of its own, beside run-page.spec.ts, for one reason: it runs
// without Playwright's trace. A trace snapshots the whole DOM at every
// action, which on a page of thousands of task cards is seconds of the
// test's own work counted against the page, and a trace setting can only be
// changed for a whole file.
//
// Topology: one engine, one Orker, the production UI build served by that
// engine, a Temporal namespace of its own, and a stamped Orkflow name.

export interface RunPageCeiling {
	/** The spec's name: its bucket, Temporal namespace, Orker and transcript (at most 20 characters, ownBucket's bound). */
	name: string;
	/** The spec file, for the transcript. */
	file: string;
	/** The test's title. */
	title: string;
	/** The flat stage's size, the ceiling the page is measured at. */
	tasks: number;
	/** The engine's port; it serves the UI too, so the page is opened there. */
	enginePort: number;
	/** The Orkflow's name before its stamp. */
	orkflowPrefix: string;
	/** The engine's own settings beyond the harness's (a lowered ceiling). */
	engineEnv?: Record<string, string>;
	/** One line on where the size comes from, for the transcript. */
	sizeNote: string;
}

export function defineRunPageCeilingSpec(c: RunPageCeiling): void {
	/** This spec's own bucket (harness.ts ownBucket), created in beforeAll and removed in afterAll. */
	const BUCKET = ownBucket(c.name);

	test.use({ trace: 'off' });
	test.describe.configure({ mode: 'serial' });

	const ENGINE = `http://127.0.0.1:${c.enginePort}`;
	// The UI is the engine's own origin: it serves the build beside its API.
	const UI_ORIGIN = ENGINE;
	const TEMPORAL_NAMESPACE = temporalNamespace(c.name);

	const STAMP = Date.now().toString(36);
	const GATED_ORKFLOW = `${c.orkflowPrefix}-${STAMP}`;

	// The gated task size, the ceiling the engine below applies.
	const GATED_TASKS = c.tasks;
	// E7: on the reference host the run page is interactive within 7.5 s while
	// the run is live, and within 5 s once it has finished; a smaller host is
	// held to those bounds scaled to its CPUs (e2e/budget.ts, docs/PROOFS.md
	// §12). The live bound was 5 s until 2026-12-10. A live open shares the host
	// with the Orker's 16 concurrent tasks whatever the host's size, so on a
	// 4-CPU runner it read between 9.5 s and 22.2 s on comparable code, against
	// a 20 s bound; a finished open, with nothing else running, read under 4 s.
	const REFERENCE_LIVE_BUDGET_MS = 7_500;
	const LIVE_BUDGET_MS = scaledBudgetMs(REFERENCE_LIVE_BUDGET_MS);
	const REFERENCE_FINISHED_BUDGET_MS = 5_000;
	const FINISHED_BUDGET_MS = scaledBudgetMs(REFERENCE_FINISHED_BUDGET_MS);
	// T2 (e)'s output-maximal rows: every task's inline output at the 4 KiB
	// values bound.
	const OUTPUT_MAXIMAL_BYTES = 4096;

	const PROOF_DIR = process.env.ORK_PROOF_DIR
		? path.join(process.env.ORK_PROOF_DIR, c.name)
		: path.join(uiDir, 'test-results', c.name);
	const TRANSCRIPT = `${c.name}-session.txt`;

	const outPath = proofOut(PROOF_DIR);
	const note = noteTo(path.join(PROOF_DIR, TRANSCRIPT));

	const rpc = <T>(method: string, body: unknown): Promise<T> => callEngine<T>(ENGINE, method, body);

	// gatedOrkflow is the task soak's flat-short shape at the gated size: every
	// task needs nothing and runs the shortest container there is.
	function gatedOrkflow(): string {
		const lines = ['apiVersion: orkstack/v1', 'kind: Orkflow', `name: ${GATED_ORKFLOW}`, 'version: "0.1.0"', 'description: A flat stage at the gated task size.', 'tasks:'];
		for (let i = 0; i < GATED_TASKS; i++) {
			lines.push(`  - id: t${i}`, '    uses: shell', '    network: none', '    with: {op: exec, command: [echo, ok]}');
		}
		return lines.join('\n') + '\n';
	}

	test.beforeAll(async () => {
		ensureBucket(BUCKET);
		mkdirSync(PROOF_DIR, { recursive: true });
		startTranscript(
			outPath(TRANSCRIPT),
			[
				'# The run detail page at the task ceiling: interactive within its',
				'# budget, live and finished, and the output-maximal rows quoted.',
				'#',
				`# Written by ui/e2e/${c.file}. Every line below was`,
				'# produced by the run that wrote this file.',
				`# temporal namespace: ${TEMPORAL_NAMESPACE}`,
				`# orkflow:            ${GATED_ORKFLOW} (${GATED_TASKS} tasks, ork namespace: default)`,
				`# size:               ${c.sizeNote}`,
				`# engine:             ${ENGINE}`,
				''
			].join('\n')
		);
		// Prerequisites, stated as failures rather than skips (AGENTS.md §11.1).
		if (!(await temporalReachable())) throw new Error(`Temporal is not reachable on ${temporalAddress()}`);
		if (!(await tcpOpen(9000))) throw new Error('MinIO is not reachable on 127.0.0.1:9000');
		if (await tcpOpen(c.enginePort)) throw new Error(`port ${c.enginePort} already in use (stray process?)`);
		ensureActivityImages();
		const cluster = clusterEnv(TEMPORAL_NAMESPACE);
		spawnLogged(outPath('engine.log'), bin('ork'), [], {
			...catalogEnv,
			...cluster,
			...storeEnv(BUCKET),
			...uiEnv(),
			ORK_HTTP_ADDR: `127.0.0.1:${c.enginePort}`,
			...c.engineEnv
		});
		spawnLogged(outPath('orker.log'), bin('orker'), [], { ...cluster, ...storeEnv(BUCKET), ...orkerEnv(c.name) });
		await waitForEngine(ENGINE);
		await waitFor('built ui', async () => (await fetch(`${UI_ORIGIN}/_app/version.json`)).ok);
		await waitFor('the default pool reports a live Orker', async () => {
			const answer = await rpc<{ pools?: { name: string; liveOrkerCount?: number }[] }>('NamespaceService/ListPools', {});
			return (answer.pools ?? []).some((p) => (p.liveOrkerCount ?? 0) > 0);
		});
		await rpc('OrkflowService/ApplyOrkflow', { yaml: gatedOrkflow() });
		note(`applied ${GATED_ORKFLOW} (${GATED_TASKS} tasks)`);
	});

	test.afterAll(async () => {
		await killStarted();
		removeBucket(BUCKET);
	});

	// Opening, timed: milliseconds from navigation to the header, to every card,
	// and to interactive, and from the Inspect press to its body drawn.
	interface Opening {
		header: number;
		cards: number;
		interactive: number;
		inspect: number;
	}

	// The Inspect press, timed in the page: from the press to its body in the
	// DOM. The body is a lazily loaded component, drawn some tens of
	// milliseconds after the press. The bound is the page's own, so a page that
	// leaves the reader waiting after its cards are drawn fails here, however
	// far inside the render budget it still is. It holds only warm opens: the first
	// open's code loading is excluded on purpose, and is held instead to the
	// live render budget (the cold open, cold_ms).
	const INSPECT_DRAWN_BUDGET_MS = 1_000;

	// The drift guard beside the gate: the UI revamp's stages are each held to the
	// MEDIAN of five opens of the same run against one baseline, because a single
	// open's run-to-run spread on one tree (~500 ms) is as large as the drift it
	// would have to see. The extra opens happen after the gated first open and
	// assert nothing; their medians are written for a stage to quote.
	const EXTRA_OPENS = 4;
	const openings: Record<string, Opening[]> = {};

	function median(values: number[]): number {
		const sorted = [...values].sort((a, b) => a - b);
		const mid = Math.floor(sorted.length / 2);
		return sorted.length % 2 ? sorted[mid] : Math.round((sorted[mid - 1] + sorted[mid]) / 2);
	}

	function medianOf(phase: string): Opening {
		const all = openings[phase] ?? [];
		return {
			header: median(all.map((o) => o.header)),
			cards: median(all.map((o) => o.cards)),
			interactive: median(all.map((o) => o.interactive)),
			inspect: median(all.map((o) => o.inspect))
		};
	}

	// timeInspectPress records, in the page, when the Inspect of task `id` is
	// pressed and when its body is first in the DOM. Nothing is observed until
	// the press, so the rows the page is still drawing cost the observer nothing.
	async function timeInspectPress(page: Page, id: string): Promise<void> {
		await page.evaluate((taskId) => {
			const timing: {
				pressed?: number;
				drawn?: number;
				long: { start: number; ms: number }[];
				takeLong?: () => void;
			} = { long: [] };
			(window as unknown as { __inspectTiming: typeof timing }).__inspectTiming = timing;
			const toggle = `[data-testid="task-inspect-toggle-${taskId}"]`;
			const body = `[data-testid="task-${taskId}-inspect"]`;
			addEventListener(
				'click',
				(event) => {
					if (timing.pressed !== undefined || !(event.target as Element | null)?.closest?.(toggle)) return;
					timing.pressed = performance.now();
					// The main thread's long tasks while the body is awaited, so an
					// open over its bound says what it waited behind. Entries arrive
					// a task late; inspectDrawn takes what is still undelivered.
					const record = (entries: PerformanceEntryList) => {
						for (const entry of entries) {
							timing.long.push({
								start: Math.round(entry.startTime - timing.pressed!),
								ms: Math.round(entry.duration)
							});
						}
					};
					try {
						const long = new PerformanceObserver((list) => record(list.getEntries()));
						long.observe({ type: 'longtask' });
						timing.takeLong = () => {
							record(long.takeRecords());
							long.disconnect();
						};
					} catch {
						// A browser without long-task timing reports none.
					}
					const observer = new MutationObserver(() => {
						if (!document.querySelector(body)) return;
						timing.drawn = performance.now();
						observer.disconnect();
					});
					observer.observe(document.body, { childList: true, subtree: true });
				},
				{ capture: true }
			);
		}, id);
	}

	// inspectDrawn is the milliseconds timeInspectPress measured from the press
	// to the body drawn, and the long tasks the page ran before the body was
	// drawn, written "+start:duration" in milliseconds from the press. A
	// negative start is a task that began before the press: the press's own,
	// or one the press waited behind.
	async function inspectDrawn(page: Page): Promise<{ ms: number; long: string }> {
		const timing = await page.evaluate(() => {
			const t = (
				window as unknown as {
					__inspectTiming?: {
						pressed?: number;
						drawn?: number;
						long: { start: number; ms: number }[];
						takeLong?: () => void;
					};
				}
			).__inspectTiming;
			t?.takeLong?.();
			return t && { pressed: t.pressed, drawn: t.drawn, long: t.long };
		});
		expect(timing?.pressed, 'the Inspect press, seen in the page').toBeDefined();
		expect(timing?.drawn, 'the Inspect body, seen in the page').toBeDefined();
		const ms = Math.round(timing!.drawn! - timing!.pressed!);
		const long = timing!.long.filter((task) => task.start < ms).map((task) => `+${task.start}:${task.ms}`);
		return { ms, long: long.length ? long.join(' ') : 'none' };
	}

	// measureRunPage opens a run's page and times it to interactive: its header,
	// every one of its task cards drawn, the last of them in view, and the page
	// answering a click (the last card's Inspect opens). It returns the
	// milliseconds from navigation, and records the opening under its phase.
	// Only a gated open is held to the Inspect bound and screenshotted; an
	// extra open (EXTRA_OPENS) asserts nothing and only feeds the medians.
	async function measureRunPage(
		page: Page,
		runId: string,
		tasks: number,
		phase: string,
		gated = true
	): Promise<number> {
		const started = Date.now();
		await page.goto(`${UI_ORIGIN}/runs/${runId}?ns=default`);
		await expect(page.getByTestId('run-status')).toBeVisible({ timeout: 60_000 });
		const header = Date.now() - started;
		// The last card drawn is every card drawn (the list renders in order);
		// they are counted once, after, rather than polled: a locator polling a
		// count over thousands of cards is the test's own load on the page.
		const last = page.getByTestId(`task-t${tasks - 1}`);
		await last.scrollIntoViewIfNeeded({ timeout: 60_000 });
		await expect(last).toBeVisible();
		const cards = Date.now() - started;
		await timeInspectPress(page, `t${tasks - 1}`);
		await inspectTask(page, `t${tasks - 1}`);
		// Waited for in the page (locator.waitFor), not by expect's polling. An
		// expect poll that finds no element snapshots the accessibility tree of the
		// whole page, in the page, for its failure message. Here that means a
		// thousand rows, 1.5-2 s of the page's main thread, and the body, a lazily
		// loaded component that is still loading, waits behind it. An open that
		// polled before the body was drawn measured that snapshot, not the page.
		const inspectBody = page.getByTestId(`task-t${tasks - 1}-inspect`);
		await inspectBody.waitFor({ state: 'visible', timeout: 60_000 });
		const elapsed = Date.now() - started;
		await expect(inspectBody).toBeVisible();
		const { ms: inspect, long } = await inspectDrawn(page);
		expect(await page.getByTestId('task-list').locator('[data-testid^="task-deep-link-"]').count()).toBe(tasks);
		note(
			`${phase}: run page of ${runId} (${tasks} tasks) interactive ${elapsed} ms after navigation ` +
				`(header ${header} ms, every card ${cards} ms; Inspect drawn ${inspect} ms after its press, ` +
				`long tasks meanwhile ${long})`
		);
		(openings[phase] ??= []).push({ header, cards, interactive: elapsed, inspect });
		if (!gated) return elapsed;
		expect(inspect, `${phase}: the Inspect body drawn after its press`).toBeLessThanOrEqual(INSPECT_DRAWN_BUDGET_MS);
		// The viewport, not the full page: a page of thousands of cards is taller
		// than a screenshot may be.
		await page.screenshot({ path: outPath(`screenshot-run-page-gated-${phase}.png`) });
		return elapsed;
	}

	// cardInViewport: the card's box ends inside the viewport, below the bar and
	// above the viewport's bottom edge (the bottom title block is gone).
	async function cardInViewport(page: Page, testid: string): Promise<boolean> {
		return page.evaluate((id) => {
			const card = document.querySelector(`[data-testid="${id}"]`)!.getBoundingClientRect();
			const top = document.querySelector('header')!.getBoundingClientRect().bottom;
			const bottom = window.innerHeight;
			return card.top >= top - 1 && card.bottom <= bottom + 1;
		}, testid);
	}

	// GETRUN_POLL_MS is how often this spec's waits ask GetRun, against the
	// harness's 250 ms: each GetRun re-reads the run's whole history — about 25,000
	// events by the end of the cancel — on the engine that is recording the rows,
	// so a fast poll is load of the test's own on what it waits for. The waits
	// are outside every timed span.
	const GETRUN_POLL_MS = 1_000;
	const GETRUN_POLL_FINISHED_MS = 2_000;

	// E7: the run page of the gated-size flat-short run is interactive within
	// its live budget, every card drawn while its tasks start, and within its
	// finished budget once the run has finished (canceled here: a real container per task would keep one
	// Orker busy for an hour at this size). The output-maximal run of T2 (e) at
	// the same size, its rows archived by test/tools/archive-sized-run, is
	// opened too, and its time quoted, not gated.
	test(c.title, async ({ page }) => {
		test.setTimeout(30 * 60_000);
		const run = (await rpc<{ run: { id: string } }>('RunService/SubmitRun', { orkflowName: GATED_ORKFLOW })).run.id;
		note(`submitted ${GATED_ORKFLOW} (${GATED_TASKS} tasks) as run ${run}`);
		await waitFor(
			`run ${run} is running tasks`,
			async () => {
				const answer = await rpc<{ run?: { taskRuns?: { status?: string }[] } }>('RunService/GetRun', { runId: run });
				const rows = answer.run?.taskRuns ?? [];
				return (
					rows.length === GATED_TASKS &&
					rows.some((row) => row.status === 'STATUS_RUNNING' || row.status === 'STATUS_SUCCEEDED')
				);
			},
			300_000,
			GETRUN_POLL_MS
		);

		// The cold first open: the first in a fresh browser, so it downloads and
		// compiles the page's code, the lazily loaded Inspect body's included.
		// That cost is real, and a reader's first visit pays it, so it is held to
		// the same CPU-scaled budget as the gated live open (below)
		// and quoted as cold_ms. It is excluded, on purpose, from the Inspect
		// bound alone, which times the draw after a press rather than code
		// loading (INSPECT_DRAWN_BUDGET_MS); a CI runner's cold Inspect measured
		// 1143 ms where every open on the proof host draws in tens of
		// milliseconds. The gated live and finished opens that follow are warm.
		const cold = await measureRunPage(page, run, GATED_TASKS, 'cold', false);
		const live = await measureRunPage(page, run, GATED_TASKS, 'live');
		await expect(page.getByTestId('run-status')).toHaveText('Running');
		for (let i = 0; i < EXTRA_OPENS; i++) await measureRunPage(page, run, GATED_TASKS, 'live', false);

		await rpc('RunService/CancelRun', { runId: run, reason: `${c.name} e2e: gated-size render measured` });
		// Finished means its last snapshot: the run reads CANCELED as soon as the
		// cancel is decided, and its thousands of rows reach their own ends over
		// the minutes the run takes to record them.
		const terminal = ['STATUS_SUCCEEDED', 'STATUS_FAILED', 'STATUS_CANCELED', 'STATUS_SKIPPED'];
		await waitFor(
			`run ${run} finished, every task row with it`,
			async () => {
				const answer = await rpc<{ run?: { status?: string; taskRuns?: { status?: string }[] } }>('RunService/GetRun', {
					runId: run
				});
				const rows = answer.run?.taskRuns ?? [];
				return (
					answer.run?.status === 'STATUS_CANCELED' &&
					rows.length === GATED_TASKS &&
					rows.every((row) => terminal.includes(row.status ?? ''))
				);
			},
			900_000,
			GETRUN_POLL_FINISHED_MS
		);
		const finished = await measureRunPage(page, run, GATED_TASKS, 'finished');
		await expect(page.getByTestId('run-status')).toHaveText('Canceled');
		for (let i = 0; i < EXTRA_OPENS; i++) await measureRunPage(page, run, GATED_TASKS, 'finished', false);
		const medians = { opens: 1 + EXTRA_OPENS, live: medianOf('live'), finished: medianOf('finished') };
		writeFileSync(outPath('medians.json'), JSON.stringify(medians, null, 2) + '\n');
		note(
			`medians of ${medians.opens} opens (quoted, not gated): ` +
				`live header ${medians.live.header} ms, cards ${medians.live.cards} ms, interactive ${medians.live.interactive} ms, Inspect ${medians.live.inspect} ms; ` +
				`finished header ${medians.finished.header} ms, cards ${medians.finished.cards} ms, interactive ${medians.finished.interactive} ms, Inspect ${medians.finished.inspect} ms`
		);

		// The task map at the ceiling, outside the timed span (UI revamp, stage
		// 2): the run opens on its map, which drew every task's cell; from the
		// top of the page, selecting the middle and the last cell selects that
		// task and lands its card between the bar and the bottom of the viewport — where the
		// card-height estimate behind the scroll is most wrong.
		await page.evaluate(() => window.scrollTo(0, 0));
		const map = page.getByTestId('task-map');
		await expect(map).toHaveAttribute('data-painted', 'true');
		await expect(map).toHaveAttribute('data-cells', String(GATED_TASKS));
		note(`task map: ${await map.getAttribute('data-cells')} cells painted`);
		await page.screenshot({ path: outPath('screenshot-task-map-gated-light.png') });
		await page.emulateMedia({ colorScheme: 'dark' });
		await page.screenshot({ path: outPath('screenshot-task-map-gated-dark.png') });
		await page.emulateMedia({ colorScheme: 'light' });
		for (const index of [Math.floor(GATED_TASKS / 2), GATED_TASKS - 1]) {
			const id = `t${index}`;
			const at = await taskMapCellCenter(page, index);
			await page.mouse.click(at.x, at.y);
			await expect(page).toHaveURL(new RegExp(`task=${id}\\b`));
			await expect(map).toHaveAttribute('data-selected', id);
			await expect(page.getByTestId(`task-${id}`)).toHaveAttribute('data-selected', 'true');
			await expect.poll(() => cardInViewport(page, `task-${id}`)).toBe(true);
			note(`task map: cell ${index} selected ${id}, its card inside the viewport`);
			await page.evaluate(() => window.scrollTo(0, 0));
		}

		// The output-maximal rows, quoted only.
		const definition = await rpc<{ orkflow?: { definitionDigest?: string } }>('OrkflowService/GetOrkflow', {
			name: GATED_ORKFLOW
		});
		const maximal = `ork-${Date.now()}-output-maximal`;
		// The prebuilt helper (e2e/global-setup.ts suiteBinaries), not `go run`.
		const archived = execFileSync(
			bin('archive-sized-run'),
			[
				'default',
				GATED_ORKFLOW,
				'0.1.0',
				definition.orkflow?.definitionDigest ?? '',
				maximal,
				String(GATED_TASKS),
				String(OUTPUT_MAXIMAL_BYTES)
			],
			{ cwd: repoRoot, env: { ...process.env, ...storeEnv(BUCKET) } }
		).toString();
		note(archived.trim());
		const outputMaximal = await measureRunPage(page, maximal, GATED_TASKS, 'output-maximal');
		writeFileSync(
			outPath('run-page-gated.json'),
			JSON.stringify(
				{
					tasks: GATED_TASKS,
					live_budget_ms: LIVE_BUDGET_MS,
					reference_live_budget_ms: REFERENCE_LIVE_BUDGET_MS,
					finished_budget_ms: FINISHED_BUDGET_MS,
					reference_finished_budget_ms: REFERENCE_FINISHED_BUDGET_MS,
					cold_ms: cold,
					live_ms: live,
					finished_ms: finished,
					output_maximal_ms: outputMaximal,
					output_maximal_inline_bytes: OUTPUT_MAXIMAL_BYTES
				},
				null,
				2
			) + '\n'
		);
		note(
			`E7 run page at ${GATED_TASKS} tasks: cold ${cold} ms, live ${live} ms (${budgetNote(REFERENCE_LIVE_BUDGET_MS)}), finished ${finished} ms (${budgetNote(REFERENCE_FINISHED_BUDGET_MS)}); ` +
				`output-maximal ${outputMaximal} ms (quoted)`
		);
		expect(cold, 'cold first open of the live run page').toBeLessThanOrEqual(LIVE_BUDGET_MS);
		expect(live, 'live run page').toBeLessThanOrEqual(LIVE_BUDGET_MS);
		expect(finished, 'finished run page').toBeLessThanOrEqual(FINISHED_BUDGET_MS);
	});
}
