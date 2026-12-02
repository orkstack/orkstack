<script lang="ts">
	// Run → task (surfaces.md §4): what a task holds. Its identities and
	// credentials as the definition names them; while an attempt runs, each
	// one's last refresh, expiry and state as the Orker that holds it last
	// reported (InspectRun); once attempts have ended, what each record says
	// it was issued and how many occurrences its masker replaced
	// (ListTaskAttempts); and, on request, the engine's own records of the
	// tokens it issued (ListIssuedTokens). Never a value or a token. A refresh
	// that failed, recovered or expired is said in the task's own log, in its
	// `[ork]` lines.
	import TimeAgo from '#lib/components/TimeAgo.svelte';
	import { errorMessage } from '#lib/client.ts';
	import { identityClient } from '#lib/clients/identity.ts';
	import type { Task } from '#lib/gen/orkstack/v1/orkflow_pb.ts';
	import type { TaskAttempt } from '#lib/gen/orkstack/v1/run_pb.ts';
	import type { LiveAttempt } from '#lib/gen/orkstack/v1/run_service_pb.ts';
	import { declaredHoldings, liveHolding, maskedWords, recordedIdentity, tokenRows, type TokenRow } from '#lib/taskIdentity.ts';

	let {
		runId,
		namespace,
		taskId,
		def,
		live,
		attempts,
		nowMs
	}: { runId: string; namespace: string; taskId: string; def: Task; live?: LiveAttempt; attempts: TaskAttempt[]; nowMs: number } = $props();

	const declared = $derived(declaredHoldings(def.identities, def.credentials));
	const liveRows = $derived((live?.identity ?? []).map((l) => liveHolding(l, nowMs)));
	// The latest ended attempt that recorded anything about what it held.
	const recorded = $derived([...attempts].reverse().find((a) => a.identities.length > 0 || a.maskedOccurrences > 0n));

	let tokensOpen = $state(false);
	let tokens = $state.raw<TokenRow[]>([]);
	let next = $state('');
	let loading = $state(false);
	let tokensError = $state('');

	async function loadTokens(more = false) {
		loading = true;
		tokensError = '';
		try {
			const res = await identityClient(fetch).listIssuedTokens({ namespace, runId, taskId, pageToken: more ? next : '', pageSize: 50 });
			const rows = tokenRows(res.records);
			tokens = more ? [...tokens, ...rows] : rows;
			next = res.nextPageToken;
		} catch (e) {
			tokensError = errorMessage(e);
		} finally {
			loading = false;
		}
	}

	function toggleTokens() {
		tokensOpen = !tokensOpen;
		if (tokensOpen && tokens.length === 0) void loadTokens();
	}
</script>

<section class="flex flex-col gap-3 text-dense" aria-label="Identities and credentials" data-testid="task-{taskId}-identity">
	<table class="register register-stacked register-pairs" data-testid="task-{taskId}-holdings">
		<caption class="mb-1 text-left text-sm font-semibold text-ink-2">Identities and credentials</caption>
		<thead class="max-sm:sr-only"><tr><th>Name</th><th>What</th><th>If a refresh keeps failing</th></tr></thead>
		<tbody>
			{#each declared as h (`${h.kind}:${h.name}`)}
				<tr data-testid="task-{taskId}-holding-{h.kind}-{h.name}">
					<td><span class="font-mono">{h.name}</span><span class="block text-sm text-ink-3">{h.kind}</span></td>
					<td data-label="What">{h.detail}</td>
					<td data-label="If a refresh keeps failing">{h.refresh}</td>
				</tr>
			{/each}
		</tbody>
	</table>

	{#if liveRows.length}
		<div data-testid="task-{taskId}-identity-live">
			<p class="mb-1 text-sm font-semibold text-ink-2">Now, as its Orker last reported</p>
			<ul class="flex flex-col gap-1.5">
				{#each liveRows as l (`${l.kind}:${l.name}`)}
					<li class="flex flex-wrap items-center gap-2" data-testid="task-{taskId}-identity-live-{l.kind}-{l.name}">
						<span class="font-mono">{l.name}</span>
						<span class="stamp stamp-sm {l.mark}">{l.word}</span>
						{#if l.expires}<span class="text-ink-3 tabular-nums">{l.expires}</span>{/if}
						{#if l.lastRefresh}<span class="text-ink-3">refreshed <TimeAgo at={l.lastRefresh} /></span>{/if}
					</li>
				{/each}
			</ul>
		</div>
	{/if}

	{#if recorded}
		<div data-testid="task-{taskId}-identity-recorded">
			<p class="mb-1 text-sm font-semibold text-ink-2">Attempt {recorded.attempt}, as its record says</p>
			{#if recorded.identities.length}
				<ul class="flex flex-col gap-1">
					{#each recorded.identities.map(recordedIdentity) as r (r.name)}
						<li data-testid="task-{taskId}-identity-recorded-{r.name}">
							<span class="font-mono">{r.name}</span>: {r.issued} for <span class="font-mono break-all">{r.audience}</span>{#if r.lastExpires}, the last expiring {r.lastExpires}{/if}{#if r.kid}, signed by <span class="font-mono">{r.kid}</span>{/if}{#if r.jtis} <span class="text-ink-3">(<span class="font-mono">{r.jtis}</span>)</span>{/if}
						</li>
					{/each}
				</ul>
			{/if}
			{#if recorded.maskedOccurrences > 0n}<p class="mt-1" data-testid="task-{taskId}-masked">{maskedWords(recorded.maskedOccurrences)}.</p>{/if}
		</div>
	{/if}

	{#if def.identities.length}
		<div>
			<button type="button" class="btn btn-sm btn-quiet btn-disclosure" aria-expanded={tokensOpen} onclick={toggleTokens} data-testid="task-{taskId}-tokens-toggle">{tokensOpen ? 'Hide tokens issued' : 'Tokens issued'}</button>
			{#if tokensOpen}
				{#if tokensError}
					<p class="alert alert-fail mt-2" role="alert" data-testid="task-{taskId}-tokens-error">{tokens.length ? 'The next page could not be read: ' : 'The engine’s records could not be read: '}{tokensError}</p>
				{/if}
				{#if loading && tokens.length === 0}
					<p class="mt-2 text-ink-3">Reading the engine’s records…</p>
				{:else if tokens.length === 0 && !tokensError}
					<p class="mt-2 text-ink-3" data-testid="task-{taskId}-tokens-none">The engine has recorded no token issued to this task.</p>
				{:else if tokens.length}
					<div class="mt-2 overflow-x-auto" data-testid="task-{taskId}-tokens-scroll">
						<table class="register register-stacked register-pairs tokens-reg" data-testid="task-{taskId}-tokens">
							<thead class="max-sm:sr-only"><tr><th>Issued</th><th>Identity</th><th>Token</th><th>Expires</th><th>Orker</th></tr></thead>
							<tbody>
								{#each tokens as t (t.key)}
									<tr data-testid="task-{taskId}-token-{t.jti}">
										<td><TimeAgo at={t.issuedAt} /><span class="block text-sm text-ink-3 tabular-nums">attempt {t.attempt}{t.item !== undefined ? `, item ${t.item}` : ''}</span></td>
										<td data-label="Identity"><span class="font-mono">{t.identity}</span><span class="block text-sm text-ink-3">for <span class="font-mono break-all">{t.audience}</span></span></td>
										<td data-label="Token"><span class="font-mono break-all"><abbr title="JWT ID" class="no-underline">jti</abbr> {t.jti}</span><span class="block font-mono text-sm break-all text-ink-3">key {t.kid}</span></td>
										<td data-label="Expires">{#if t.expiresAt}<TimeAgo at={t.expiresAt} />{/if}</td>
										<td data-label="Orker" class="font-mono break-all">{t.orker}</td>
									</tr>
								{/each}
							</tbody>
						</table>
					</div>
					{#if next}<button type="button" class="btn btn-sm mt-2" disabled={loading} onclick={() => loadTokens(true)} data-testid="task-{taskId}-tokens-more">{loading ? 'Reading…' : 'More'}</button>{/if}
				{/if}
			{/if}
		</div>
	{/if}
</section>

<style>
	@media (min-width: 640px) {
		.tokens-reg td {
			min-width: 6rem;
		}
	}
</style>
