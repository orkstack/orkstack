<script lang="ts">
	// An awaited or a composed task's lines of record, in a run whose results
	// the engine records (surfaces.md §4): who gave its answer, by which door
	// and when, read from the engine's record; or that there is none, that it
	// could not be read, that it came too late, or that the run has not taken
	// it, with Deliver now. A run whose results the engine does not record has
	// no record, and this draws nothing.
	import Principal from './Principal.svelte';
	import { deadlinePassedLine, deliverWords, instantMs, recordLine, type Instant } from '#lib/awaitRecord.ts';
	import { errorMessage } from '#lib/client.ts';
	import { runClient } from '#lib/clients/runs.ts';
	import type { Status } from '#lib/gen/orkstack/v1/common_pb.ts';
	import { RecordedResultKind, type RecordedResult } from '#lib/gen/orkstack/v1/run_service_pb.ts';

	let { runId, namespace, taskId, status, deadline, now }: { runId: string; namespace: string; taskId: string; status: Status; deadline?: Instant; now: Instant } = $props();

	let rows = $state.raw<RecordedResult[]>([]);
	let readError = $state('');
	let delivering = $state(false);
	let told = $state('');
	let deliverError = $state('');

	async function read() {
		try {
			const res = await runClient(fetch).listRecordedResults({ runId, namespace, taskId });
			rows = res.results.filter((r) => r.kind === RecordedResultKind.RESOLUTION || r.kind === RecordedResultKind.COMPOSED);
			readError = '';
		} catch (e) {
			readError = errorMessage(e);
		}
	}

	// Read again whenever the task's status moves: the record's state is the
	// run's to change.
	$effect(() => {
		void status;
		void read();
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
			deliverError = errorMessage(e);
		} finally {
			delivering = false;
		}
	}
</script>

{#if rows.length || readError}
	<div class="mt-2 flex flex-col gap-1.5 text-sm" data-testid="task-{taskId}-record">
		{#if readError}
			<p class="text-ink-2" data-testid="task-{taskId}-record-error">Its record could not be listed: {readError}</p>
		{/if}
		{#each rows as r, i (i)}
			{@const line = recordLine(r)}
			<div data-testid="task-{taskId}-record-{i}" data-ok={line.ok}>
				<p class="font-medium text-ink">
					{line.headline}{#if line.by}: <Principal name={line.by.name} verified={line.by.verified} />{/if}{#if line.door} <span class="font-normal text-ink-2">{line.door}</span>{/if}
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
		{#if past}<p class="text-ink-2" data-testid="task-{taskId}-record-past-deadline">{past}</p>{/if}
		{#if deliverError}<p class="text-fail" role="alert" data-testid="task-{taskId}-deliver-error">{deliverError}</p>{/if}
	</div>
{/if}
