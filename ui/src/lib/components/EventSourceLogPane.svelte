<script lang="ts">
	// One instance's stdout or stderr, of its latest start, from what was
	// stored, followed while it runs (StreamEventSourceLogs). The stream lives
	// only while the pane is on the page. The text is the container's own and
	// is shown as text, never as markup.
	import ErrorPanel from './ErrorPanel.svelte';
	import { errorMessage } from '#lib/client.ts';
	import { eventSourceClient } from '#lib/clients/eventSources.ts';
	import { appendLog, type LogLines } from '#lib/eventSources.ts';

	interface Props {
		namespace: string;
		name: string;
		instance: number;
	}
	let { namespace, name, instance }: Props = $props();

	const SCROLLBACK = 2000;
	let stderr = $state(false);
	let follow = $state(true);
	let held = $state<LogLines>({ lines: [], partial: '', trimmed: 0 });
	let dropped = $state(0n);
	let start = $state(0);
	let error = $state('');
	let streaming = $state(false);
	let controller: AbortController | null = null;

	async function read() {
		controller?.abort();
		const mine = new AbortController();
		controller = mine;
		held = { lines: [], partial: '', trimmed: 0 };
		dropped = 0n;
		start = 0;
		error = '';
		streaming = true;
		const decoder = new TextDecoder();
		try {
			for await (const chunk of eventSourceClient(fetch).streamEventSourceLogs({ namespace, name, instance, stderr, follow }, { signal: mine.signal })) {
				// A chunk already in hand when this read was replaced belongs to the old pane.
				if (mine.signal.aborted) break;
				held = appendLog(held, decoder.decode(chunk.data, { stream: true }), SCROLLBACK);
				dropped += chunk.droppedBytes;
				start = chunk.start;
			}
			if (controller === mine && !mine.signal.aborted) held = appendLog(held, decoder.decode(), SCROLLBACK);
		} catch (err) {
			if (!mine.signal.aborted) error = errorMessage(err);
		} finally {
			if (controller === mine) streaming = false;
		}
	}

	$effect(() => {
		void instance;
		void stderr;
		void follow;
		void read();
		return () => controller?.abort();
	});
</script>

<div data-testid="event-source-logs" data-instance={instance}>
	<div class="mb-2 flex flex-wrap items-center gap-3 text-sm">
		<b class="font-semibold">Instance {instance}{start ? `, start ${start}` : ''}</b>
		<label class="flex items-center gap-1"><input type="checkbox" bind:checked={stderr} data-testid="event-source-logs-stderr" />stderr</label>
		<label class="flex items-center gap-1"><input type="checkbox" bind:checked={follow} data-testid="event-source-logs-follow" />Follow</label>
		{#if streaming && follow}<span class="text-ink-3" role="status">Following…</span>{/if}
	</div>
	{#if error}
		<ErrorPanel testid="event-source-logs-error" subject="this instance's logs" message={error} onretry={() => void read()} />
	{:else}
		{#if held.trimmed > 0 || dropped > 0n}
			<p class="mb-1 text-sm text-ink-3" data-testid="event-source-logs-trimmed">
				{#if held.trimmed > 0}Showing the last {SCROLLBACK} lines.{/if}{#if dropped > 0n}{' '}The stored window dropped <span class="num">{dropped.toLocaleString('en-US')}</span> bytes before these.{/if}
			</p>
		{/if}
		<!-- A scroll region a keyboard can scroll: a tab stop on purpose (WCAG 2.1.1), as the task log pane is. -->
		<!-- svelte-ignore a11y_no_noninteractive_tabindex -->
		<pre class="scroll-log max-h-(--spacing-log) overflow-auto rounded-sm bg-log-bg px-3 py-2 font-mono text-sm text-log-ink" role="region" tabindex="0" aria-label="Instance {instance} {stderr ? 'stderr' : 'stdout'}">{#if held.lines.length === 0 && !held.partial}<span>{streaming ? 'Waiting for output…' : 'No output.'}</span>{:else}{held.lines.join('\n')}{held.partial ? `\n${held.partial}` : ''}{/if}</pre>
	{/if}
</div>
