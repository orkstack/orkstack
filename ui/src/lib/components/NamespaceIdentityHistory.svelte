<script lang="ts">
	// A namespace's identity policy history (ListNamespaceIdentityRevisions,
	// GetNamespaceIdentityRevision): each revision, newest first, as each one
	// links back from the current policy, with who wrote it and when. A
	// revision is read only when asked for. A history the store no longer
	// holds in full ends with a note, never "not found".
	import { ConnectError, Code } from '@connectrpc/connect';
	import Principal from '#lib/components/Principal.svelte';
	import TimeAgo from '#lib/components/TimeAgo.svelte';
	import { errorMessage } from '#lib/client.ts';
	import { namespaceClient } from '#lib/clients/namespaces.ts';
	import type { NamespaceIdentityRevision } from '#lib/gen/orkstack/v1/namespace_service_pb.ts';
	import { grantWords, historyEnd, policyCleared } from '#lib/namespaceIdentity.ts';

	let { namespace }: { namespace: string } = $props();

	let open = $state(false);
	let revisions = $state<NamespaceIdentityRevision[]>([]);
	let nextToken = $state('');
	let loaded = $state(false);
	let loading = $state(false);
	let error = $state('');
	/** The revisions read in full, by number. */
	let shown = $state<Record<string, NamespaceIdentityRevision | { ends: string } | { error: string }>>({});
	const end = $derived(loaded ? historyEnd(revisions, nextToken) : '');

	async function more() {
		// One read at a time: a second would ask for the same page again.
		if (loading) return;
		loading = true;
		error = '';
		try {
			const res = await namespaceClient(fetch).listNamespaceIdentityRevisions({ namespace, pageToken: nextToken });
			const have = new Set(revisions.map((r) => r.revision));
			revisions = [...revisions, ...res.revisions.filter((r) => !have.has(r.revision))];
			nextToken = res.nextPageToken;
			loaded = true;
		} catch (e) {
			error = errorMessage(e);
		} finally {
			loading = false;
		}
	}

	async function toggle() {
		open = !open;
		if (open && !loaded) await more();
	}

	async function show(n: bigint) {
		const key = n.toString();
		if (shown[key]) {
			delete shown[key];
			return;
		}
		try {
			const res = await namespaceClient(fetch).getNamespaceIdentityRevision({ namespace, revision: n });
			if (res.revision) shown[key] = res.revision;
		} catch (e) {
			// Behind a removed revision the history ends: that is not a missing policy.
			if (e instanceof ConnectError && e.code === Code.FailedPrecondition && e.rawMessage.includes('history ends')) shown[key] = { ends: 'History ends here: this revision is no longer on record.' };
			else shown[key] = { error: errorMessage(e) };
		}
	}
</script>

<div class="border-t border-rule px-4 py-3" data-testid="ns-identity-history-{namespace}">
	<button type="button" class="btn btn-sm btn-quiet" aria-expanded={open} onclick={toggle} data-testid="ns-identity-history-toggle-{namespace}">{open ? 'Hide history' : 'History'}</button>
	{#if open}
		{#if error}<p class="mt-2 text-sm text-fail" role="alert" data-testid="ns-identity-history-error">{error}</p>{/if}
		{#if loaded && revisions.length === 0}<p class="mt-2 text-sm text-ink-3" data-testid="ns-identity-history-none">No revision yet: the policy was never written.</p>{/if}
		<ol class="mt-2 flex flex-col gap-2 text-sm">
			{#each revisions as r (r.revision.toString())}
				{@const full = shown[r.revision.toString()]}
				<li data-testid="ns-identity-revision-{r.revision}">
					<div class="flex flex-wrap items-center gap-x-3 gap-y-1">
						<span class="font-semibold tabular-nums">Revision {r.revision}</span>
						{#if r.writtenAt}<TimeAgo at={r.writtenAt} />{/if}
						<span>by {#if r.writtenBy}<Principal name={r.writtenBy} verified={r.writtenByVerified} />{:else}—{/if}</span>
						<button type="button" class="btn btn-sm btn-quiet" aria-expanded={!!full} onclick={() => show(r.revision)} data-testid="ns-identity-revision-show-{r.revision}">{full ? 'Hide' : 'Show'}</button>
					</div>
					{#if full && 'ends' in full}
						<p class="mt-1 text-ink-3">{full.ends}</p>
					{:else if full && 'error' in full}
						<p class="mt-1 text-fail" role="alert">{full.error}</p>
					{:else if full}
						{@const p = full.identity}
						<div class="mt-1 text-ink-2" data-testid="ns-identity-revision-body-{r.revision}">
							{#if policyCleared(p)}
								<p>Cleared: the policy held nothing.</p>
							{:else if p}
								<p>Audiences: {#if p.audiences.length}<span class="font-mono break-all">{p.audiences.join(', ')}</span>{:else}none{/if}</p>
								<ul>
									{#each Object.keys(p.grants).sort() as g (g)}
										{@const w = grantWords(p.grants[g])}
										<li><span class="font-mono">{g}</span>: acts as <span class="font-mono break-all">{p.grants[g].principal}</span> through <span class="font-mono">{p.grants[g].provider}</span>, for {w.orkflows}; {w.origins}; {w.versions}</li>
									{:else}
										<li>No grants.</li>
									{/each}
								</ul>
								<p>{p.identitiesCurrentOnly ? 'Only a run of the current version is given an identity.' : 'A run of any version is given an identity.'}{#if p.attemptsExtra !== undefined} Extra attempts: <span class="tabular-nums">{p.attemptsExtra}</span>.{/if}</p>
							{/if}
							<p class="font-mono text-xs break-all text-ink-3">sha256 {r.sha256}</p>
						</div>
					{/if}
				</li>
			{/each}
		</ol>
		{#if end}<p class="mt-2 text-sm text-ink-3" data-testid="ns-identity-history-end">{end}</p>{/if}
		{#if nextToken}<button type="button" class="btn btn-sm mt-2" disabled={loading} onclick={more} data-testid="ns-identity-history-more">{loading ? 'Reading…' : 'Older revisions'}</button>{/if}
	{/if}
</div>
