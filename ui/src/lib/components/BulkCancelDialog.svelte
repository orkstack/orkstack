<script lang="ts">
	// Bulk cancel (E88 P11): the runs list's "Cancel matching runs", in two
	// steps. A preview asks CancelRuns which open runs the list's own filters
	// match, and nothing is cancelled; the confirm acts on exactly the runs
	// that preview listed, bound to it by its digest, and shows each run's
	// outcome. A refusal says what to do; a mismatch asks for a new preview.
	import type { CancelRunsResponse } from '#lib/gen/orkstack/v1/run_service_pb.ts';
	import { runClient } from '#lib/clients/runs.ts';
	import {
		BULK_DEFAULT_MAX,
		BULK_MAX,
		confirmRequest,
		maxRunsProblem,
		outcomeWords,
		previewRequest,
		previewSummary,
		refusalOf,
		tally,
		wouldCancel,
		type BulkCancelAsk
	} from '#lib/bulkCancel.ts';
	import { reasonProblem } from '#lib/forceCancel.ts';
	import type { FieldFilter } from '#lib/listFilter.ts';
	import { shortRunId } from '#lib/runDetail.ts';
	import { tick, untrack } from 'svelte';
	import Dialog from './Dialog.svelte';
	import Icon from './Icon.svelte';
	import StatusPill from './StatusPill.svelte';

	interface Props {
		namespace: string;
		/** The list's applied filters: what the runs are matched by. */
		filters: FieldFilter[];
		/** How the filters read, for the dialog's first line. */
		filterText: string;
		runHref: (runId: string) => string;
		/** Called after a confirm acted, so the list can read again. */
		ondone: () => void;
		onclose: () => void;
	}
	let { namespace, filters, filterText, runHref, ondone, onclose }: Props = $props();
	// The filter the dialog was opened for, fixed: the page closes the dialog
	// when its list's filter changes, so what is shown, previewed and
	// confirmed is always this one.
	const opened = untrack(() => ({ namespace, filters, filterText }));
	let previewButton = $state<HTMLButtonElement>();
	let confirmButton = $state<HTMLButtonElement>();

	let reason = $state('');
	let maxText = $state('');
	let busy = $state(false);
	let error = $state('');
	let preview = $state<CancelRunsResponse | undefined>();
	let done = $state<CancelRunsResponse | undefined>();
	// The ask a preview was made with: the confirm sends it unchanged.
	let asked = $state<BulkCancelAsk | undefined>();

	const reasonHeld = $derived(reasonProblem(reason));
	const maxHeld = $derived(maxRunsProblem(maxText));
	const held = $derived(reasonHeld || maxHeld);
	const ids = $derived(preview ? wouldCancel(preview) : []);
	const summary = $derived(preview && asked ? previewSummary(preview, asked.maxRuns || BULK_DEFAULT_MAX) : undefined);
	const counts = $derived(done ? tally(done) : undefined);
	const shown = $derived(done ?? preview);

	function ask(): BulkCancelAsk {
		return { namespace: opened.namespace, filters: opened.filters, reason, maxRuns: maxText.trim() ? Number(maxText.trim()) : 0 };
	}

	// Editing what the preview was made with makes it stale: it is dropped,
	// so a confirm never acts on a preview of another ask.
	function edited(): void {
		if (done) return;
		preview = undefined;
		error = '';
	}

	async function runPreview(): Promise<void> {
		if (held || busy) return;
		busy = true;
		error = '';
		preview = undefined;
		try {
			const a = ask();
			preview = await runClient(fetch).cancelRuns(previewRequest(a));
			asked = a;
		} catch (err) {
			error = refusalOf(err).text;
		} finally {
			busy = false;
		}
		await tick();
		(ids.length > 0 ? confirmButton : previewButton)?.focus();
	}

	async function runConfirm(): Promise<void> {
		if (busy || !preview || !asked || ids.length === 0) return;
		busy = true;
		error = '';
		try {
			done = await runClient(fetch).cancelRuns(confirmRequest(asked, preview));
			ondone();
		} catch (err) {
			const refusal = refusalOf(err);
			// A refusal acted on nothing; any other failure may have come after
			// some runs were asked, so the list reads again and says so.
			error = refusal.code
				? refusal.text
				: `${refusal.text}. Some runs may already have been asked to cancel: preview again to see what is still open.`;
			if (refusal.previewAgain || !refusal.code) preview = undefined;
			if (!refusal.code) ondone();
		} finally {
			busy = false;
		}
		await tick();
		if (!done) previewButton?.focus();
	}
</script>

<Dialog title="Cancel matching runs" testid="bulk-cancel" glyph="ban" widthClass="max-w-3xl" onclose={() => !busy && onclose()}>
	{#snippet body()}
		<div class="grid gap-3">
			<p>
				Open runs in <span class="font-mono text-ink">{opened.namespace || 'default'}</span> that match
				<span class="font-mono text-ink" data-testid="bulk-cancel-filters">{opened.filterText}</span>. Preview first: nothing is cancelled
				until you confirm, and only the runs the preview lists are asked to cancel. A child run is never acted on; cancelling its root reaches it.
			</p>

			{#if !done}
				<div class="grid gap-1.5">
					<label class="text-dense font-semibold text-ink" for="bulk-cancel-reason">Reason</label>
					<textarea
						id="bulk-cancel-reason"
						data-testid="bulk-cancel-reason"
						bind:value={reason}
						oninput={edited}
						readonly={busy}
						rows="2"
						class="field w-full px-2.5 py-2 text-base"
						placeholder="Why must these runs end?"
						aria-describedby="bulk-cancel-reason-hint"
					></textarea>
					<p id="bulk-cancel-reason-hint" class="text-sm text-ink-3">Each run cancelled records it. At most 512 bytes.</p>
				</div>
				<div class="grid gap-1.5">
					<label class="text-dense font-semibold text-ink" for="bulk-cancel-max">Most runs</label>
					<input
						id="bulk-cancel-max"
						data-testid="bulk-cancel-max"
						bind:value={maxText}
						oninput={edited}
						readonly={busy}
						inputmode="numeric"
						class="field w-32 px-2.5 py-1.5 text-base tabular-nums"
						placeholder={String(BULK_DEFAULT_MAX)}
						aria-describedby="bulk-cancel-max-hint"
					/>
					<p id="bulk-cancel-max-hint" class="text-sm text-ink-3">How many the preview lists, newest first: {BULK_DEFAULT_MAX} unless set, at most {BULK_MAX}.</p>
				</div>
			{/if}

			<div role="status" aria-live="polite" class="grid gap-1 empty:hidden">
			{#if summary && !done}
				<div class="grid gap-1" data-testid="bulk-cancel-summary">
					<p class="font-semibold text-ink">{summary.headline}</p>
					<p class="text-sm text-ink-3 tabular-nums">{summary.notes.join(' · ')}</p>
					{#if summary.cut}
						<p class="severity-warning flex gap-1.5 text-sm" data-testid="bulk-cancel-truncated">
							<Icon name="alert" class="mt-0.5 size-4 shrink-0" />{summary.cut}
						</p>
					{/if}
				</div>
			{/if}

			{#if done && counts}
				<p class="font-semibold text-ink" data-testid="bulk-cancel-done">
					{counts.requested} {counts.requested === 1 ? 'run was' : 'runs were'} asked to cancel{counts.attention > 0
						? `; ${counts.attention} need a look`
						: ''}. A run stays open until it ends.
				</p>
			{/if}
			</div>

			{#if shown && shown.results.length > 0}
				<div class="max-h-[22rem] overflow-auto rounded-sm border border-line">
					<table class="register w-full text-xs" data-testid="bulk-cancel-results">
						<thead class="text-ink-3">
							<tr><th>Run</th><th>Orkflow</th><th>Status</th><th>Outcome</th><th>Why</th></tr>
						</thead>
						<tbody>
							{#each shown.results as r (r.runId)}
								{@const words = outcomeWords(r.outcome)}
								<tr data-testid="bulk-cancel-row" data-run={r.runId}>
									<td class="font-mono"><a class="link" href={runHref(r.runId)}>{shortRunId(r.runId)}</a></td>
									<td class="max-w-[12rem] truncate" title={r.orkflow}>{r.orkflow}</td>
									<td><StatusPill status={r.status} small /></td>
									<td class:font-semibold={words.attention} class:text-ink={words.attention} data-testid="bulk-cancel-outcome">{words.label}</td>
									<td class="text-ink-3">{r.message}</td>
								</tr>
							{/each}
						</tbody>
					</table>
				</div>
			{/if}

			{#if error}
				<p data-testid="bulk-cancel-error" role="alert" class="severity-error text-dense font-semibold">{error}</p>
			{/if}
			{#if !done && held}
				<p id="bulk-cancel-held" class="text-sm text-ink-3">{held}</p>
			{/if}

			<div class="flex flex-wrap justify-end gap-2 pt-1">
				{#if done}
					<button type="button" class="btn" data-testid="bulk-cancel-finish" onclick={onclose}>Close</button>
				{:else}
					<button
						type="button"
						class="btn"
						data-testid="bulk-cancel-dismiss"
						aria-disabled={busy ? 'true' : undefined}
						onclick={() => !busy && onclose()}>Keep running</button
					>
					{#if preview && ids.length > 0}
						<button
							bind:this={previewButton}
							type="button"
							class="btn"
							data-testid="bulk-cancel-preview"
							aria-disabled={busy || held ? 'true' : undefined}
							onclick={() => void runPreview()}
						>
							Preview again
						</button>
						<button bind:this={confirmButton} type="button" class="btn btn-destroy" data-testid="bulk-cancel-confirm" aria-disabled={busy ? 'true' : undefined} onclick={() => void runConfirm()}>
							<Icon name="ban" />{busy ? 'Working…' : `Cancel ${ids.length} ${ids.length === 1 ? 'run' : 'runs'}`}
						</button>
					{:else}
						<button
							bind:this={previewButton}
							type="button"
							class="btn btn-primary"
							data-testid="bulk-cancel-preview"
							aria-disabled={busy || held ? 'true' : undefined}
							aria-describedby={held ? 'bulk-cancel-held' : undefined}
							onclick={() => void runPreview()}
						>
							{busy ? 'Working…' : 'Preview'}
						</button>
					{/if}
				{/if}
			</div>
		</div>
	{/snippet}
</Dialog>
