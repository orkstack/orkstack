<script lang="ts">
	// An awaited or a composed task's lines of record, in a run whose results
	// the engine records (surfaces.md §4): who gave its answer, by which door
	// and when, read from the engine's record; or that there is none, that it
	// could not be read, that it came too late, or that the run has not taken
	// it, with Deliver now. A run whose results the engine does not record has
	// no record, and this draws nothing. A listing that came back incomplete
	// says so: what could not be read is never drawn as nothing.
	import { onDestroy, untrack } from 'svelte';
	import Principal from './Principal.svelte';
	import {
		askAgainMs,
		deadlinePassedLine,
		deliverWords,
		instantMs,
		recordLine,
		recordLinesAnswer,
		recordLinesBegin,
		recordLinesFailure,
		recordLinesInitial,
		recordLinesReset,
		recordLinesStale,
		recordLinesStart,
		type Instant,
		type RecordLinesState
	} from '#lib/awaitRecord.ts';
	import { errorMessage } from '#lib/client.ts';
	import { runClient } from '#lib/clients/runs.ts';
	import { Status } from '#lib/gen/orkstack/v1/common_pb.ts';
	import { permissionRefusal } from '#lib/permissions.ts';

	let { runId, namespace, taskId, status, deadline, now }: { runId: string; namespace: string; taskId: string; status: Status; deadline?: Instant; now: Instant } = $props();

	/** How often the lines are read again while the task awaits: an answer may be recorded meanwhile. */
	const AWAITING_REREAD_MS = 15_000;

	let lines = $state.raw<RecordLinesState>(recordLinesInitial);
	let delivering = $state(false);
	let told = $state('');
	let deliverError = $state('');
	let askAgain: ReturnType<typeof setTimeout> | undefined;
	// Deliver now reads again when it is answered, which may be after the page has left.
	let gone = false;
	onDestroy(() => (gone = true));

	async function read(asked = 1) {
		if (gone) return;
		const begun = recordLinesBegin(lines);
		lines = begun.state;
		const mine = begun.mine;
		clearTimeout(askAgain);
		try {
			const res = await runClient(fetch).listRecordedResults({ runId, namespace, taskId });
			if (mine !== lines.seq) return;
			lines = recordLinesAnswer(lines, mine, res);
		} catch (e) {
			if (mine !== lines.seq) return;
			const wait = askAgainMs(e, asked);
			if (wait !== undefined) {
				lines = recordLinesFailure(lines, mine, '', true);
				askAgain = setTimeout(() => void read(asked + 1), wait);
				return;
			}
			lines = recordLinesFailure(lines, mine, errorMessage(e), false);
		}
	}

	// Another run's task, or another task, starts with nothing of the last one's.
	$effect(() => {
		void runId;
		void namespace;
		void taskId;
		untrack(() => {
			lines = recordLinesReset(lines);
		});
		told = '';
		deliverError = '';
	});

	// Read again whenever the task's status moves, and every little while it
	// awaits: the record's state is the run's to change. The reset is in this
	// effect, which starts the read, so it can never undo a settle.
	$effect(() => {
		void status;
		void taskId;
		untrack(() => {
			lines = recordLinesStart(lines);
			void read();
		});
		const timer = status === Status.AWAITING ? setInterval(() => untrack(() => void read()), AWAITING_REREAD_MS) : undefined;
		return () => {
			clearInterval(timer);
			clearTimeout(askAgain);
			untrack(() => {
				lines = recordLinesStale(lines); // an answer still on its way is for what was shown before
			});
		};
	});

	const past = $derived(lines.rows.length ? deadlinePassedLine(status, deadline, instantMs(now)) : '');
	const hasContent = $derived(lines.rows.length > 0 || !!lines.readError || !!lines.incomplete);

	async function deliver() {
		delivering = true;
		deliverError = '';
		try {
			const res = await runClient(fetch).resolveAwait({ runId, namespace, taskId, redeliver: true });
			told = deliverWords(res);
			await read();
		} catch (e) {
			const msg = errorMessage(e);
			const refused = permissionRefusal(msg);
			deliverError = refused ? `Refused: you need ${refused.permission} at ${refused.scope}.` : msg;
		} finally {
			delivering = false;
		}
	}
</script>

<div
	class={hasContent ? 'mt-2 flex flex-col gap-1.5 text-sm' : ''}
	data-testid="task-{taskId}-records"
	data-settled={lines.settled ? 'true' : 'false'}
>
	{#if hasContent}
		{#if lines.readError}
			<p class="text-ink-2" data-testid="task-{taskId}-record-error">Its records could not be listed: {lines.readError}. That says nothing about the answers they hold.</p>
		{/if}
		{#each lines.rows as r, i (i)}
			{@const line = recordLine(r)}
			<div data-testid="task-{taskId}-record-{i}" data-ok={line.ok}>
				<p class="font-medium text-ink">
					{line.before}{#if line.by}<Principal name={line.by.name} verified={line.by.verified} />{/if}{line.after}{#if line.door} <span class="font-normal text-ink-2">{line.door}</span>{/if}
				</p>
				{#if line.times}<p class="text-ink-3 tabular-nums">{line.times}</p>{/if}
				{#if line.note}<p class="text-ink-2">{line.note}</p>{/if}
				{#if line.deliverNow}
					<div class="mt-1 flex flex-wrap items-center gap-2">
						<button type="button" class="btn btn-sm" disabled={delivering} onclick={deliver} data-testid="task-{taskId}-deliver-now">{delivering ? 'Telling the run…' : 'Deliver now'}</button>
						{#if told}<span role="status" data-testid="task-{taskId}-deliver-told">{told}</span>{/if}
					</div>
				{/if}
			</div>
		{/each}
		{#if lines.incomplete}<p class="text-ink-2" role="status" data-testid="task-{taskId}-record-incomplete">{lines.incomplete}</p>{/if}
		{#if lines.more}<p class="text-ink-3" data-testid="task-{taskId}-record-more">There are more of its records than this page shows.</p>{/if}
		{#if past}<p class="text-ink-2" data-testid="task-{taskId}-record-past-deadline">{past}</p>{/if}
		{#if deliverError}<p class="text-fail" role="alert" data-testid="task-{taskId}-deliver-error">{deliverError}</p>{/if}
	{/if}
</div>
