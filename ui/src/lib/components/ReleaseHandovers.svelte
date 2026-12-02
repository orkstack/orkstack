<script lang="ts">
	// The event sources still on a release the deployment no longer routes
	// to, or one nothing can be applied to, each with why, and each pool's
	// room as a hand-over counts it (ListEventSourceHandovers, every namespace
	// and every release). Read after the releases have drawn, with a client of
	// its own. Every namespace in one request is answered only where the
	// deployment enforces authentication; elsewhere it is PERMISSION_DENIED,
	// and the sources are asked namespace by namespace, which counts no pool's
	// room. Any other refusal (a second request inside ten seconds is
	// RESOURCE_EXHAUSTED) is said as the server says it.
	import { Code, ConnectError } from '@connectrpc/connect';
	import ErrorPanel from './ErrorPanel.svelte';
	import { errorMessage } from '#lib/client.ts';
	import { eventSourceClient } from '#lib/clients/eventSources.ts';
	import { namespaceClient } from '#lib/clients/namespaces.ts';
	import { eventSourceHref, handoverWords, heldOffRelease } from '#lib/eventSources.ts';
	import type { EventSourceHandoverRow, EventSourcePoolRoom } from '#lib/gen/orkstack/v1/event_source_pb.ts';

	/** The namespaces asked one by one at most, where every namespace cannot be asked at once. */
	const NAMESPACES_ASKED = 100;

	interface Answer {
		rows: EventSourceHandoverRow[];
		poolRoom: EventSourcePoolRoom[];
		/** More rows wait than were read. */
		more: boolean;
		/** Asked namespace by namespace: no pool's room was counted. */
		byNamespace: boolean;
		/** Namespaces that could not be read, each with why. */
		unread: { namespace: string; why: string }[];
	}

	async function byNamespace(): Promise<Answer> {
		const listed = await namespaceClient(fetch).listNamespaces({ pageSize: NAMESPACES_ASKED });
		const names = [...new Set(['default', ...listed.namespaces.map((n) => n.name)])].slice(0, NAMESPACES_ASKED);
		const client = eventSourceClient(fetch);
		// A few at a time, so one page read does not fan out into a burst.
		const answers: { namespace: string; got: { rows: EventSourceHandoverRow[]; nextPageToken: string } | null; why: string }[] = [];
		for (let i = 0; i < names.length; i += 6) {
			answers.push(
				...(await Promise.all(
					names.slice(i, i + 6).map((namespace) =>
						client.listEventSourceHandovers({ namespace }).then(
							(got) => ({ namespace, got, why: '' }),
							(err) => ({ namespace, got: null, why: errorMessage(err) })
						)
					)
				))
			);
		}
		return {
			rows: answers.flatMap((a) => a.got?.rows ?? []),
			poolRoom: [],
			more: !!listed.nextPageToken || answers.some((a) => !!a.got?.nextPageToken),
			byNamespace: true,
			unread: answers.filter((a) => a.why).map((a) => ({ namespace: a.namespace, why: a.why }))
		};
	}

	let answer = $state<Answer | null>(null);
	let error = $state('');
	let reading = $state(true);
	let asked = 0;
	async function read() {
		const mine = ++asked;
		reading = true;
		error = '';
		try {
			// One page is enough to say what holds a release; the page says when there is more.
			let got: Answer;
			try {
				const all = await eventSourceClient(fetch).listEventSourceHandovers({ allNamespaces: true });
				got = { rows: all.rows, poolRoom: all.poolRoom, more: !!all.nextPageToken, byNamespace: false, unread: [] };
			} catch (err) {
				if (!(err instanceof ConnectError && err.code === Code.PermissionDenied)) throw err;
				got = await byNamespace();
			}
			if (mine === asked) answer = got;
		} catch (err) {
			if (mine === asked) {
				answer = null;
				error = errorMessage(err);
			}
		} finally {
			if (mine === asked) reading = false;
		}
	}
	$effect(() => {
		void read();
	});
	const held = $derived(heldOffRelease(answer?.rows ?? []));
	const figure = (n: number) => (n < 0 ? 'not known' : String(n));
</script>

<section class="region mt-8 pt-3" aria-labelledby="release-sources-h" data-testid="release-handovers">
	<h2 id="release-sources-h" class="mb-2 text-md font-semibold text-ink">Event sources not on the current release</h2>
	{#if reading && !answer}
		<p class="text-sm text-ink-muted" data-testid="release-handovers-loading">Reading where each source runs…</p>
	{:else if error}
		<ErrorPanel testid="release-handovers-error" subject="where the event sources run" message={error} busy={reading} onretry={() => void read()} />
	{:else if answer}
		{#if held.length === 0}
			<p class="text-sm text-ink-2" data-testid="release-handovers-none">Every event source runs where it should.</p>
		{:else}
			<div class="relative overflow-x-auto scroll-panel">
				<table class="register" data-testid="release-handovers-table" aria-label="Event sources not on the current release">
					<thead><tr><th scope="col">Source</th><th scope="col">Release</th><th scope="col">Pool</th><th scope="col" class="text-right">Instances</th><th scope="col">Why</th></tr></thead>
					<tbody>
						{#each held as row (row.id)}
							{@const words = handoverWords(row.handover)}
							<tr data-testid="release-handover" data-id={row.id}>
								<td><a class="font-mono text-sm" href={eventSourceHref(row.namespace, row.name)}>{row.namespace}/{row.name}</a></td>
								<td class="font-mono text-sm">{row.release || '-'}</td>
								<td class="font-mono text-sm">{row.pool || '-'}</td>
								<td class="num text-right">{row.instances}</td>
								<td class="text-sm"
									>{#if row.documentMissing}Its document is gone from the store; OrkStack does nothing about it by itself.{:else if row.documentNotKnown}Whether it has a document is not known: ask again, and end nothing on it.{:else if row.deleting && !words}Being deleted.{:else if words}<b class="font-semibold">{words.state}</b>{words.block ? `: ${words.block}` : ''}{#if row.handover?.detail}<span class="block text-ink-2">{row.handover.detail}</span>{/if}{/if}</td
								>
							</tr>
						{/each}
					</tbody>
				</table>
			</div>
			{#if answer.more}<p class="mt-2 text-sm text-ink-3">More sources wait than this page shows.</p>{/if}
		{/if}
		{#each answer.unread as miss (miss.namespace)}
			<p class="mt-2 text-sm text-fail" data-testid="release-handovers-unread">Namespace <span class="font-mono">{miss.namespace}</span> could not be read: {miss.why}</p>
		{/each}
		{#if answer.byNamespace}
			<p class="mt-2 text-sm text-ink-3" data-testid="release-handovers-by-namespace">Read namespace by namespace: each pool's room for instances is counted only where the deployment enforces authentication.</p>
		{/if}
		{#if answer.poolRoom.length > 0}
			<h3 class="mt-4 mb-1 text-sm font-semibold text-ink">Room for instances on the current release</h3>
			<table class="register" data-testid="release-pool-room" aria-label="Room for event source instances, by pool">
				<thead><tr><th scope="col">Pool</th><th scope="col" class="text-right">Slots</th><th scope="col" class="text-right">Spoken for</th><th scope="col" class="text-right">Waiting need</th><th scope="col" class="text-right">Blocked need</th></tr></thead>
				<tbody>
					{#each answer.poolRoom as room (room.pool)}
						<tr data-testid="release-pool-room-{room.pool}">
							<td class="font-mono text-sm">{room.pool}</td>
							{#if room.known}
								<td class="num text-right">{figure(room.slots)}</td><td class="num text-right">{room.spokenFor}</td><td class="num text-right">{room.waitingNeeds}</td><td class="num text-right">{room.blockedNeeds}</td>
							{:else}
								<td colspan="4" class="text-sm text-ink-2">Not counted: no source is handed over until it can be.</td>
							{/if}
						</tr>
					{/each}
				</tbody>
			</table>
		{/if}
	{/if}
</section>
