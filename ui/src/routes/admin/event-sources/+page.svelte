<script lang="ts">
	// Operate → Event sources (E90, events/07 §5): every source of the
	// namespace, with the Orkflow it starts, its image, its pool and how many
	// instances it asks for. A source's state is read on its own page, where
	// it is derived for that one source; this list does not ask each one.
	import { goto, invalidateAll } from '$app/navigation';
	import { navigating, page } from '$app/state';
	import ErrorPanel from '#lib/components/ErrorPanel.svelte';
	import Icon from '#lib/components/Icon.svelte';
	import ListFilter from '#lib/components/ListFilter.svelte';
	import ScopeNote from '#lib/components/ScopeNote.svelte';
	import SheetHeader from '#lib/components/SheetHeader.svelte';
	import { listHref } from '#lib/browsing.ts';
	import { deliveryWord, eventSourceHref, instancesWanted } from '#lib/eventSources.ts';
	import { ListEventSourcesRequestSchema } from '#lib/gen/orkstack/v1/eventsource_service_pb.ts';
	import { filterFlags, type FieldFilter } from '#lib/listFilter.ts';
	import { namespaceLabel, withNamespace } from '#lib/namespace.ts';
	import { shellQuote } from '#lib/runDetail.ts';
	import type { PageProps } from './$types';

	let { data }: PageProps = $props();

	const ns = $derived(namespaceLabel(data.namespace));
	const here = (filters: FieldFilter[]) => listHref('/admin/event-sources', { ns }, { filter: filters });
	function applyFilters(filters: FieldFilter[]) {
		void goto(here(filters), { reset: false });
	}
	const command = $derived(['orkctl', '-n', shellQuote(ns), 'event-source', 'list', ...filterFlags(data.filters)].join(' '));

	let refreshing = $state(false);
	async function refresh() {
		refreshing = true;
		try {
			await invalidateAll();
		} finally {
			refreshing = false;
		}
	}
	const loading = $derived(navigating.to !== null && navigating.to.url.pathname === page.url.pathname);
</script>

<svelte:head><title>Admin — Event sources — OrkStack</title></svelte:head>

{#snippet actions()}
	<button type="button" class="btn" data-testid="event-sources-refresh" disabled={refreshing || loading} onclick={() => void refresh()}>Refresh</button>
{/snippet}

<SheetHeader title="Event sources" {actions} commands={[{ label: 'The sources', command }]} />
<ScopeNote testid="event-sources-scope">Each source starts a run of its Orkflow for every message it accepts. A source's state is on its own page.</ScopeNote>
<div class="mb-3">
	<ListFilter request={ListEventSourcesRequestSchema} applied={data.filters} testid="event-sources" onapply={applyFilters} clearHref={here([])} />
</div>

{#if data.unavailable && !loading}
	<div class="alert mb-4" role="status" data-testid="event-sources-unavailable">
		<span class="alert-ic"><Icon name="info" /></span>
		<div class="min-w-0 flex-1">
			<p class="font-semibold">Event sources cannot run on this deployment</p>
			<p class="mt-1 break-words text-ink-2">{data.unavailable.message}</p>
			<p class="mt-1 font-mono text-xs text-ink-3" data-testid="event-sources-unavailable-reason">{data.unavailable.reason}</p>
		</div>
	</div>
{/if}

{#if loading}
	<p class="text-sm text-ink-muted" data-testid="event-sources-loading">Reading the sources…</p>
{:else if data.error}
	<ErrorPanel testid="event-sources-error" retryTestid="event-sources-retry" subject="the event sources" message={data.error} busy={refreshing} onretry={refresh} />
{:else if data.sources.length === 0}
	<p class="text-sm text-ink-2" data-testid="event-sources-empty">
		{data.filters.length > 0 ? 'No source matches these filters.' : 'This namespace has no event source.'}
	</p>
{:else}
	<div class="card">
		<div class="relative overflow-x-auto scroll-panel">
			<table class="register register-stacked register-pairs" data-testid="event-sources-table" aria-label="Event sources">
				<thead class="max-sm:sr-only">
					<tr><th scope="col">Source</th><th scope="col">Orkflow</th><th scope="col">Image</th><th scope="col">Pool</th><th scope="col">Instances</th><th scope="col">Delivery</th></tr>
				</thead>
				<tbody>
					{#each data.sources as s (s.id)}
						<tr data-testid="event-source-row" data-name={s.name}>
							<td class="max-sm:col-span-2"
								><a class="font-mono text-sm" href={eventSourceHref(data.namespace, s.name)}>{s.name}</a
								>{#if s.paused}<span class="stamp stamp-sm pill-plain ml-2" data-testid="event-source-paused">paused</span>{/if}{#if s.deletingSince}<span class="stamp stamp-sm pill-plain ml-2">deleting</span>{/if}</td
							>
							<td data-label="Orkflow"><a class="font-mono text-sm" href={withNamespace(`/orkflows/${encodeURIComponent(s.orkflowName)}`, data.namespace)}>{s.orkflowName}</a></td>
							<td data-label="Image" class="max-sm:col-span-2"><span class="font-mono text-sm break-all">{s.uses}</span></td>
							<td data-label="Pool" class="font-mono text-sm">{s.pool || '-'}</td>
							<td data-label="Instances" class="num">{instancesWanted(s)}</td>
							<td data-label="Delivery">{deliveryWord(s.delivery)}</td>
						</tr>
					{/each}
				</tbody>
			</table>
		</div>
	</div>
{/if}
