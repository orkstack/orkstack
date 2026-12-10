<script lang="ts">
	// An awaited or a composed task's lines of record, in a run whose results
	// the engine records (surfaces.md §4): who gave its answer, by which door
	// and when, read from the engine's record; or that there is none, that it
	// could not be read, that it came too late, or that the run has not taken
	// it, with Deliver now. A run whose results the engine does not record has
	// no record, and this draws nothing. A listing that came back incomplete
	// says so: what could not be read is never drawn as nothing.
	import { onDestroy } from 'svelte';
	import Principal from './Principal.svelte';
	import { askAgainMs, deadlinePassedLine, deliverWords, instantMs, recordLine, type Instant } from '#lib/awaitRecord.ts';
	import { errorMessage } from '#lib/client.ts';
	import { runClient } from '#lib/clients/runs.ts';
	import { Status } from '#lib/gen/orkstack/v1/common_pb.ts';
	import { RecordedReadStop, RecordedResultKind, type RecordedResult } from '#lib/gen/orkstack/v1/run_service_pb.ts';
	import { permissionRefusal } from '#lib/permissions.ts';

	let { runId, namespace, taskId, status, deadline, now }: { runId: string; namespace: string; taskId: string; status: Status; deadline?: Instant; now: Instant } = $props();

	/** How often the lines are read again while the task awaits: an answer may be recorded meanwhile. */
	const AWAITING_REREAD_MS = 15_000;

	let rows = $state.raw<RecordedResult[]>([]);
	let readError = $state('');
	let incomplete = $state('');
	let more = $state(false);
	let delivering = $state(false);
	let told = $state('');
	let deliverError = $state('');
	// Only the latest read lands: one for an earlier task or status never overwrites it.
	let seq = 0;
	let askAgain: ReturnType<typeof setTimeout> | undefined;
	// Deliver now reads again when it is answered, which may be after the page has left.
	let gone = false;
	onDestroy(() => (gone = true));

	async function read(asked = 1) {
		if (gone) return;
		const mine = ++seq;
		clearTimeout(askAgain);
		try {
			const res = await runClient(fetch).listRecordedResults({ runId, namespace, taskId });
			if (mine !== seq) return;
			rows = res.results.filter((r) => r.kind === RecordedResultKind.RESOLUTION || r.kind === RecordedResultKind.COMPOSED);
			readError = '';
			incomplete = res.readComplete
				? ''
				: res.incompleteReason === RecordedReadStop.READ_BUDGET
					? 'Some of its records were not read: this run’s reads of this minute are spent. They are read again shortly.'
					: 'Some of its records could not be read. That says nothing about the answers they hold.';
			more = res.nextPageToken !== '';
		} catch (e) {
			if (mine !== seq) return;
			const wait = askAgainMs(e, asked);
			if (wait !== undefined) {
				askAgain = setTimeout(() => void read(asked + 1), wait);
				return;
			}
			rows = [];
			readError = errorMessage(e);
		}
	}

	// Another run's task, or another task, starts with nothing of the last one's.
	$effect(() => {
		void runId;
		void namespace;
		void taskId;
		rows = [];
		readError = incomplete = '';
		more = false;
		told = '';
		deliverError = '';
	});

	// Read again whenever the task's status moves, and every little while it
	// awaits: the record's state is the run's to change.
	$effect(() => {
		void status;
		void taskId;
		void read();
		const timer = status === Status.AWAITING ? setInterval(() => void read(), AWAITING_REREAD_MS) : undefined;
		return () => {
			clearInterval(timer);
			clearTimeout(askAgain);
			seq++; // an answer still on its way is for what was shown before
		};
	});

	const past = $derived(rows.length ? deadlinePassedLine(status, deadline, instantMs(now)) : '');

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

{#if rows.length || readError || incomplete}
	<div class="mt-2 flex flex-col gap-1.5 text-sm" data-testid="task-{taskId}-record">
		{#if readError}
			<p class="text-ink-2" data-testid="task-{taskId}-record-error">Its records could not be listed: {readError}. That says nothing about the answers they hold.</p>
		{/if}
		{#each rows as r, i (i)}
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
		{#if incomplete}<p class="text-ink-2" role="status" data-testid="task-{taskId}-record-incomplete">{incomplete}</p>{/if}
		{#if more}<p class="text-ink-3" data-testid="task-{taskId}-record-more">There are more of its records than this page shows.</p>{/if}
		{#if past}<p class="text-ink-2" data-testid="task-{taskId}-record-past-deadline">{past}</p>{/if}
		{#if deliverError}<p class="text-fail" role="alert" data-testid="task-{taskId}-deliver-error">{deliverError}</p>{/if}
	</div>
{/if}
