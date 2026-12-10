<script lang="ts">
	// One event source (E90, events/07 §5): how it stands, derived on read for
	// it alone, with the time of each fact; what it runs and what could not be
	// applied or waits; its instances and their logs; and its receipts. Every
	// state, reason and receipt's sentence is the server's, shown as it comes,
	// and what a broker or an image reported is text, never a link.
	import { goto, invalidateAll } from '$app/navigation';
	import { navigating, page } from '$app/state';
	import ConfirmDialog from '#lib/components/ConfirmDialog.svelte';
	import Dialog from '#lib/components/Dialog.svelte';
	import ErrorPanel from '#lib/components/ErrorPanel.svelte';
	import EventSourceLogPane from '#lib/components/EventSourceLogPane.svelte';
	import FactsStrip, { type Fact } from '#lib/components/FactsStrip.svelte';
	import Icon from '#lib/components/Icon.svelte';
	import ListFilter from '#lib/components/ListFilter.svelte';
	import Pagination from '#lib/components/Pagination.svelte';
	import Principal from '#lib/components/Principal.svelte';
	import SheetHeader from '#lib/components/SheetHeader.svelte';
	import TimeAgo from '#lib/components/TimeAgo.svelte';
	import { listHref, readPageStack, writePageStack, pageStackKey } from '#lib/browsing.ts';
	import { errorMessage } from '#lib/client.ts';
	import { eventSourceClient } from '#lib/clients/eventSources.ts';
	import { instantSeconds } from '#lib/deliveries.ts';
	import {
		RECEIPT_FILTER_PARAM,
		binderBindingLine,
		brokerFigure,
		brokerRetention,
		deliveryWord,
		eventSourceCommands,
		handoverWords,
		instanceStateWord,
		instancesWanted,
		receiptMarks,
		receiptOutcomeWord,
		receiptRun,
		stateBanner,
		stateTone,
		stateWord,
		type Tone
	} from '#lib/eventSources.ts';
	import { DeliveryClass, EventSourceState, ReceiptOutcome, type EventSourcePause } from '#lib/gen/orkstack/v1/event_source_pb.ts';
	import { ListReceiptsRequestSchema } from '#lib/gen/orkstack/v1/eventsource_service_pb.ts';
	import type { FieldFilter } from '#lib/listFilter.ts';
	import { namespaceLabel, withNamespace } from '#lib/namespace.ts';
	import { can, missing } from '#lib/permissions.ts';
	import type { Duration } from '@bufbuild/protobuf/wkt';
	import type { PageProps } from './$types';

	let { data }: PageProps = $props();

	const source = $derived(data.got?.eventSource);
	const status = $derived(data.got?.status);
	const ns = $derived(namespaceLabel(data.namespace));
	const commands = $derived(eventSourceCommands({ namespace: data.namespace, name: data.name }));
	const target = $derived({ namespace: ns, orkflow: source?.orkflowName });
	const canOperate = $derived(can(data.grants, 'eventsource.operate', target));
	const canResume = $derived(canOperate && can(data.grants, 'run.submit', target));
	const canDelete = $derived(can(data.grants, 'eventsource.write', target));
	const canLogs = $derived(can(data.grants, 'eventsource.logs.read', target));
	const loading = $derived(navigating.to !== null && navigating.to.url.pathname === page.url.pathname);
	const banner = $derived(stateBanner(status));
	const handover = $derived(handoverWords(status?.handover));
	const atMostOnce = $derived((status?.delivery ?? source?.delivery) === DeliveryClass.AT_MOST_ONCE);
	// A run's origin links here by name, with the id of the source that started it.
	const startedBy = $derived(page.url.searchParams.get('id') ?? '');
	const deleting = $derived(status?.state === EventSourceState.DELETING || !!source?.deletingSince);

	const toneClass = (tone: Tone) =>
		tone === 'ok' ? 'bg-ok-tint text-ok mark-square' : tone === 'fail' ? 'bg-fail-tint text-fail mark-tri' : tone === 'plain' ? 'pill-plain' : 'pill-wait';
	const seconds = (d: Duration | undefined) => (d ? `${Number(d.seconds)} s` : '-');

	let refreshing = $state(false);
	async function refresh() {
		refreshing = true;
		try {
			await invalidateAll();
		} finally {
			refreshing = false;
		}
	}

	// ── actions ──────────────────────────────────────────────────────────
	let acting = $state<'' | 'pause' | 'restart' | 'delete'>('');
	let busy = $state(false);
	let actError = $state('');
	let notices = $state<string[]>([]);
	let reason = $state('');
	let inPlace = $state(false);
	let refreshImage = $state(false);
	function open(kind: typeof acting) {
		acting = kind;
		actError = '';
		reason = '';
		inPlace = false;
		refreshImage = false;
	}
	async function act(run: () => Promise<string[]>) {
		busy = true;
		actError = '';
		notices = [];
		try {
			notices = await run();
			acting = '';
			await invalidateAll();
		} catch (err) {
			actError = errorMessage(err);
		} finally {
			busy = false;
		}
	}
	const client = () => eventSourceClient(fetch);
	const pause = () => act(async () => (await client().pauseEventSource({ namespace: data.namespace, name: data.name, reason: reason.trim() })).warnings);
	const resume = () =>
		act(async () => {
			const notice = (await client().resumeEventSource({ namespace: data.namespace, name: data.name })).notice;
			return notice ? [notice] : [];
		});
	const restart = () =>
		act(async () => (await client().restartEventSource({ namespace: data.namespace, name: data.name, inPlace, refreshImage })).warnings);
	// By the id this page shows: a name that now holds another source deletes nothing.
	const remove = (id: string) =>
		act(async () => {
			await client().deleteEventSource({ namespace: data.namespace, name: data.name, id });
			return [];
		});
	const restartCommand = $derived(commands.restart(inPlace, refreshImage));

	// ── logs ─────────────────────────────────────────────────────────────
	let logsOf = $state<number | null>(null);

	// ── receipts ─────────────────────────────────────────────────────────
	const r = $derived(data.receipts);
	const path = $derived(`/admin/event-sources/${encodeURIComponent(data.name)}` as const);
	const receiptsHref = (changes: { filters?: FieldFilter[]; cursor?: string; page?: number }) => {
		const filters = changes.filters ?? r.filters;
		const cursor = changes.cursor ?? r.cursor;
		return `${listHref(path, { ns, cursor, page: cursor ? String(changes.page ?? r.page) : '' }, { [RECEIPT_FILTER_PARAM]: filters })}#receipts`;
	};
	const stackKey = $derived(pageStackKey(path, { ns }, { [RECEIPT_FILTER_PARAM]: r.filters }));
	let stack = $state<string[]>([]);
	$effect(() => {
		stack = readPageStack(stackKey);
	});
	function next() {
		const ahead = Array.from({ length: Math.max(stack.length, r.page + 1) }, (_, at) => stack[at] ?? '');
		[ahead[r.page - 1], ahead[r.page]] = [r.cursor, r.list?.nextPageToken ?? ''];
		writePageStack(stackKey, ahead);
		stack = ahead;
	}
	const walked = $derived(r.page > 1 && stack[r.page - 1] === r.cursor);
	const previousHref = $derived(walked ? receiptsHref({ cursor: stack[r.page - 2] ?? '', page: r.page - 1 }) : undefined);
	const nextHref = $derived(r.list?.nextPageToken ? receiptsHref({ cursor: r.list.nextPageToken, page: r.page + 1 }) : undefined);
	const receipts = $derived(r.list?.receipts ?? []);
	const runHref = (id: string) => withNamespace(`/runs/${encodeURIComponent(id)}`, data.namespace);
</script>

<svelte:head><title>{data.name} — Event sources — OrkStack</title></svelte:head>

{#snippet meta()}
	{#if status}
		<span data-testid="event-source-state" class="stamp {toneClass(stateTone(status.state))}"
			>{#if stateTone(status.state) === 'wait'}<span class="mark-wait" aria-hidden="true"></span>{/if}{stateWord(status.state)}</span
		>
	{/if}
	{#if source}<span class="ml-2">starts <a class="font-mono" href={withNamespace(`/orkflows/${encodeURIComponent(source.orkflowName)}`, data.namespace)}>{source.orkflowName}</a></span>{/if}
{/snippet}

{#snippet pauseWhy(pause: EventSourcePause)}
	<p class="mt-1 text-ink-2" data-testid="event-source-pause-why">
		{pause.reason}{#if pause.since}{' '}<TimeAgo at={pause.since} />{/if}{#if pause.refusalCode}{' '}<code>{pause.refusalCode}</code>{/if}
	</p>
{/snippet}

{#snippet actions()}
	<button type="button" class="btn" data-testid="event-source-refresh" disabled={refreshing || loading} onclick={() => void refresh()}>Refresh</button>
	{#if source && !deleting}
		{#if source.paused}
			<button type="button" class="btn" data-testid="event-source-resume" disabled={busy || !canResume} aria-describedby={canResume ? undefined : 'event-source-resume-why'} onclick={() => void resume()}><Icon name="play" />Resume</button>
		{:else}
			<button type="button" class="btn" data-testid="event-source-pause" disabled={!canOperate} onclick={() => open('pause')}><Icon name="pause" />Pause</button>
		{/if}
		<button type="button" class="btn" data-testid="event-source-restart" disabled={!canOperate} onclick={() => open('restart')}><Icon name="retry" />Restart</button>
		<span class="act-gap" aria-hidden="true"></span>
		<button type="button" class="btn" data-testid="event-source-delete" disabled={!canDelete} onclick={() => open('delete')}><Icon name="trash" />Delete</button>
	{/if}
	{#if source && !canOperate}<p class="w-full text-sm text-ink-3" data-testid="event-source-operate-why">{missing('eventsource.operate', target)}</p>{/if}
	{#if source?.paused && canOperate && !canResume}<p id="event-source-resume-why" class="w-full text-sm text-ink-3">{missing('run.submit', target)}</p>{/if}
	<!-- An action with no dialog of its own (Resume) says its refusal here. -->
	{#if actError && acting === ''}<p class="w-full text-sm text-fail" role="alert" data-testid="event-source-act-error">{actError}</p>{/if}
{/snippet}

<SheetHeader
	title={data.name}
	testid="event-source-name"
	mono
	{meta}
	{actions}
	commands={[
		{ label: 'This source and its state', command: commands.get },
		{ label: source?.paused ? 'Resume it' : 'Pause it', command: source?.paused ? commands.resume : commands.pause('') },
		{ label: 'Restart its instances', command: commands.restart() },
		{ label: 'Delete it', command: commands.delete }
	]}
/>

{#if loading}
	<p class="text-sm text-ink-muted" data-testid="event-source-loading">Reading the source…</p>
{:else if data.error}
	<ErrorPanel testid="event-source-error" retryTestid="event-source-retry" subject="this event source" message={data.error} busy={refreshing} onretry={refresh} />
{:else if data.missing || !source}
	<p class="text-sm text-ink-2" data-testid="event-source-missing">
		This namespace has no event source named <span class="font-mono">{data.name}</span>{startedBy ? ' now: the one that started that run was deleted' : ''}. <a class="link" href={listHref('/admin/event-sources', { ns })}>Every source</a>
	</p>
{:else}
	{#if startedBy && startedBy !== source.id}
		<p class="note mb-4 px-3 py-2 text-sm" data-testid="event-source-other-id">
			This is not the source that started that run: that one, <span class="font-mono">{startedBy}</span>, was deleted, and this one was made since under its name.
		</p>
	{/if}
	{#if notices.length > 0}
		<div class="alert mb-4" role="status" data-testid="event-source-notices">
			<span class="alert-ic"><Icon name="info" /></span>
			<ul class="min-w-0 flex-1 text-sm">{#each notices as n, i (i)}<li>{n}</li>{/each}</ul>
		</div>
	{/if}
	<div class="mb-5 flex flex-col gap-3">
		{#if banner}
			<div class="alert {banner.tone === 'fail' ? 'alert-fail' : ''}" role={banner.tone === 'fail' ? 'alert' : 'status'} data-testid="event-source-banner" data-code={banner.code}>
				<span class="alert-ic"><Icon name={banner.tone === 'fail' ? 'alert' : banner.tone === 'paused' ? 'pause' : 'clock'} /></span>
				<div class="min-w-0 flex-1 text-sm">
					<p><b class="font-semibold">{banner.word}</b>{banner.message ? `: ${banner.message}` : ''}</p>
					{#if source.pause && status?.state === EventSourceState.PAUSED}{@render pauseWhy(source.pause)}{/if}
					{#if banner.code}<p class="mt-1"><code>{banner.code}</code></p>{/if}
				</div>
			</div>
		{/if}
		<!-- A pause stands whatever else the state says (a source that consumes nothing reads Disabled): its reason is said either way. -->
		{#if source.pause && source.paused && status?.state !== EventSourceState.PAUSED}
			<div class="alert" role="status" data-testid="event-source-paused-note">
				<span class="alert-ic"><Icon name="pause" /></span>
				<div class="min-w-0 flex-1 text-sm"><p><b class="font-semibold">Paused</b></p>{@render pauseWhy(source.pause)}</div>
			</div>
		{/if}
		{#if handover && status?.handover}
			<div class="alert {status.handover.block ? 'alert-fail' : ''}" role="status" data-testid="event-source-handover">
				<span class="alert-ic"><Icon name="rel" /></span>
				<div class="min-w-0 flex-1 text-sm">
					<p><b class="font-semibold">{handover.state}</b>{handover.block ? `: ${handover.block}` : ''}, on release <span class="font-mono">{status.release || '-'}</span></p>
					{#if status.handover.detail}<p class="mt-1 text-ink-2">{status.handover.detail}</p>{/if}
					<p class="mt-1 text-ink-2">
						Instances it needs <span class="num">{status.handover.slotsNeeded}</span>; free on its pool now
						<span class="num">{status.handover.poolSlotsFree < 0 ? 'not known' : status.handover.poolSlotsFree}</span>.
					</p>
					{#if status.handover.onRoutedRelease || status.handover.cannotCarry}<p class="mt-1 font-semibold">Do not end it by hand.</p>{/if}
				</div>
			</div>
		{/if}
		{#if status?.failedRevision}
			<div class="alert alert-fail" role="alert" data-testid="event-source-failed-revision">
				<span class="alert-ic"><Icon name="alert" /></span>
				<p class="min-w-0 flex-1 text-sm">
					Revision <span class="num">{status.failedRevision.revision}</span> could not be applied{status.failedRevision.at ? ' ' : ''}{#if status.failedRevision.at}<TimeAgo at={status.failedRevision.at} />{/if}:
					{status.failedRevision.reason}. Revision <span class="num">{status.appliedRevision}</span> still runs.
				</p>
			</div>
		{/if}
		{#if status?.waitingRevision}
			<div class="alert" role="status" data-testid="event-source-waiting-revision">
				<span class="alert-ic"><Icon name="clock" /></span>
				<div class="min-w-0 flex-1 text-sm">
					<p>
						Revision <span class="num">{status.waitingRevision.revision}</span> waits: <code>{status.waitingRevision.reason}</code>{#if status.waitingRevision.lastFailure}, after {status.waitingRevision.lastFailure}{/if}. It is applied by itself.
					</p>
					{#if status.waitingRevision.nextStartAt}<p class="mt-1 text-ink-2">Next start {instantSeconds(status.waitingRevision.nextStartAt)}.</p>{/if}
				</div>
			</div>
		{/if}
		{#if atMostOnce}
			<p class="note px-3 py-2 text-sm text-ink-2" data-testid="event-source-at-most-once">
				This source delivers at most once: a message published while none of its instances runs is lost.
			</p>
		{/if}
	</div>

	<!-- Who bound it, from its binding record and never from whoever reads it: verified only where the record says so, with the binding that let them bind. -->
	{#snippet boundBy()}
		{#if source?.boundBy}<Principal name={source.boundBy} verified={source.boundByVerified} />{:else}—{/if}
		{@const line = binderBindingLine(source?.binderBinding)}
		{#if line}<span class="block text-sm text-ink-2" data-testid="event-source-binder-binding">{line}</span>{/if}
	{/snippet}
	<FactsStrip
		label="This source"
		facts={[
			{ label: 'Orkflow', value: `${source.orkflowName}@${source.orkflowVersion || 'current'}` },
			{ label: 'Bound by', value: boundBy, testid: 'event-source-bound-by' },
			{ label: 'Image', value: source.uses, testid: 'event-source-image' },
			{ label: 'Pool', value: source.pool || '-' },
			{ label: 'Instances', value: `${status?.instancesReady ?? 0} of ${instancesWanted(source)} consuming`, testid: 'event-source-instances-ready' },
			{ label: 'Delivery', value: deliveryWord(status?.delivery ?? source.delivery) },
			{ label: 'Revision', value: status?.appliedRevision ? String(status.appliedRevision) : 'none yet' },
			{ label: 'Release', value: status?.release || 'not started yet' }
		] satisfies Fact[]}
	/>

	{#if status}
		<section class="card mt-5" aria-labelledby="broker-h" data-testid="event-source-broker">
			<div class="card-head">
				<h2 id="broker-h">Broker</h2>
				{#if status.checkedAt}<span class="card-sub">as reported by the image, <TimeAgo at={status.checkedAt} /></span>{/if}
			</div>
			{#if status.checkedAt}
				<dl class="fstrip px-4 py-3">
					<div><dt>Pending</dt><dd class="num">{brokerFigure(status.pending)}</dd></div>
					<div><dt>Unacknowledged</dt><dd class="num">{brokerFigure(status.unacknowledged)}</dd></div>
					<div><dt>Redelivered</dt><dd class="num">{brokerFigure(status.redelivered)}</dd></div>
					<div><dt>Waiting consumers</dt><dd class="num">{brokerFigure(status.waitingConsumers)}</dd></div>
					<div><dt>Retention</dt><dd class="num">{brokerRetention(status.retention)}</dd></div>
					<div><dt>Lease</dt><dd class="num">{seconds(status.lease)}</dd></div>
					<div><dt>Max deliveries</dt><dd class="num">{brokerFigure(status.maxDeliveries)}</dd></div>
					<div><dt>Dead letter</dt><dd><span class="font-mono">{status.deadLetter || '-'}</span>{#if status.deadLetter}, <span class="num">{brokerFigure(status.deadLetterDepth)}</span> held{/if}</dd></div>
					{#if atMostOnce}<div><dt>Dropped</dt><dd class="num">{brokerFigure(status.dropped)}</dd></div>{/if}
				</dl>
			{:else}
				<p class="px-4 py-3 text-sm text-ink-3">The image has not reported its broker yet.</p>
			{/if}
			<p class="px-4 pb-3 text-sm text-ink-2" data-testid="event-source-breaker">
				{#if source.rejectBreaker === 0}
					The rejection breaker is off: rejected messages never pause this source.
				{:else}
					After <span class="num">{source.rejectBreaker ?? 'the default number of'}</span> rejected messages in a row, OrkStack pauses this source.
				{/if}
			</p>
		</section>

		<section class="card mt-4" aria-labelledby="instances-h">
			<div class="card-head">
				<h2 id="instances-h">Instances</h2>
				<span class="card-sub">one container each, on a source host of {source.pool || 'its pool'}</span>
			</div>
			{#if status.instances.length === 0}
				<p class="px-4 py-3 text-sm text-ink-3" data-testid="event-source-instances-empty">No instance runs.</p>
			{:else}
				<div class="relative overflow-x-auto scroll-panel">
					<table class="register register-stacked register-pairs" data-testid="event-source-instances" aria-label="Instances">
						<thead class="max-sm:sr-only">
							<tr><th scope="col">Instance</th><th scope="col">State</th><th scope="col">Reason</th><th scope="col">Revision</th><th scope="col">Orker</th><th scope="col">Starts</th><th scope="col">Since</th><th scope="col">Last failure</th><th scope="col">Next start</th><th scope="col"><span class="sr">Logs</span></th></tr>
						</thead>
						<tbody>
							{#each status.instances as inst (inst.index)}
								<tr data-testid="event-source-instance" data-index={inst.index}>
									<td class="num">{inst.index}</td>
									<td data-label="State"
										>{instanceStateWord(inst.state)}{#if inst.held}<span class="block text-sm text-ink-2"
												>held: {inst.held}{#if inst.heldSince}{' '}<TimeAgo at={inst.heldSince} />{/if}</span
											>{/if}{#if inst.rotatesAt}<span class="block text-sm text-ink-2">stopped at {instantSeconds(inst.rotatesAt)} unless room is found</span>{/if}</td
									>
									<td data-label="Reason">{#if inst.reason}<code class="text-xs">{inst.reason}</code>{:else}-{/if}</td>
									<td data-label="Revision" class="num">{inst.revision > 0n ? String(inst.revision) : '-'}</td>
									<td data-label="Orker" class="font-mono text-sm">{inst.orkerId || 'waiting for a host'}</td>
									<td data-label="Starts" class="num">{inst.attempt}</td>
									<td data-label="Since">{#if inst.startedAt}<TimeAgo at={inst.startedAt} />{:else}-{/if}</td>
									<td data-label="Last failure" class="text-sm">{inst.lastFailure || '-'}</td>
									<td data-label="Next start"><span class="num">{inst.nextStartAt ? instantSeconds(inst.nextStartAt) : '-'}</span>{#if inst.restartDelay}<span class="block text-sm text-ink-2">after a wait of {seconds(inst.restartDelay)}</span>{/if}</td>
									<td class="text-right">
										<button
											type="button"
											class="btn btn-sm"
											aria-expanded={logsOf === inst.index}
											disabled={!canLogs}
											data-testid="event-source-instance-logs-{inst.index}"
											onclick={() => (logsOf = logsOf === inst.index ? null : inst.index)}>Logs</button
										>
									</td>
								</tr>
							{/each}
						</tbody>
					</table>
				</div>
				{#if !canLogs}<p class="px-4 pb-3 text-sm text-ink-3">{missing('eventsource.logs.read', target)}</p>{/if}
			{/if}
			{#if logsOf !== null}
				<div id="instance-logs" class="border-t border-line px-4 py-3">
					<EventSourceLogPane namespace={data.namespace} name={data.name} instance={logsOf} />
				</div>
			{/if}
		</section>
	{/if}

	<section class="card mt-4" aria-labelledby="receipts-h" id="receipts">
		<div class="card-head">
			<h2 id="receipts-h">Receipts</h2>
			<span class="card-sub">what was decided about each message, newest first</span>
		</div>
		<div class="px-4 pt-3">
			<ListFilter request={ListReceiptsRequestSchema} applied={r.filters} testid="receipts" onapply={(filters) => void goto(receiptsHref({ filters, cursor: '', page: 1 }))} clearHref={receiptsHref({ filters: [], cursor: '', page: 1 })} />
		</div>
		{#if r.error}
			<div class="p-4"><ErrorPanel testid="receipts-error" subject="this source's receipts" message={r.error} busy={refreshing} onretry={refresh} /></div>
		{:else if receipts.length === 0}
			<p class="px-4 py-3 text-sm text-ink-3" data-testid="receipts-empty">{r.filters.length > 0 ? 'No receipt matches these filters.' : 'No message has been received yet.'}</p>
		{:else}
			<div class="relative overflow-x-auto scroll-panel">
				<table class="register register-stacked register-pairs" data-testid="receipts-table" aria-label="Receipts">
					<thead class="max-sm:sr-only">
						<tr><th scope="col">Received</th><th scope="col">Outcome</th><th scope="col">Message</th><th scope="col">Run or reason</th><th scope="col">Delivery</th></tr>
					</thead>
					<tbody>
						{#each receipts as rc, i (`${rc.id}-${i}`)}
							{@const run = receiptRun(rc)}
							<tr data-testid="receipt" data-outcome={receiptOutcomeWord(rc.outcome)}>
								<td data-label="Received">{#if rc.receivedAt}<TimeAgo at={rc.receivedAt} />{:else}-{/if}</td>
								<td data-label="Outcome"
									><span class="stamp stamp-sm {rc.outcome === ReceiptOutcome.ACCEPTED || rc.outcome === ReceiptOutcome.DUPLICATE ? 'bg-ok-tint text-ok mark-square' : rc.outcome === ReceiptOutcome.FILTERED || rc.outcome === ReceiptOutcome.RELEASED ? 'pill-plain' : 'bg-fail-tint text-fail mark-tri'}"
										>{receiptOutcomeWord(rc.outcome)}</span
									>{#each receiptMarks(rc) as mark (mark)}<span class="tag ml-1" data-testid="receipt-mark">{mark}</span>{/each}</td
								>
								<!-- The message's identity is a publisher's text: shown, never a link. -->
								<td data-label="Message" class="max-sm:col-span-2"><span class="font-mono text-sm break-all">{rc.messageId}</span></td>
								<td data-label="Run or reason" class="max-sm:col-span-2 text-sm"
									>{#if run}<a class="font-mono" href={runHref(run)}>{run}</a>{:else}{#if rc.reason}<code class="text-xs">{rc.reason}</code>{/if}{#if rc.cause}{rc.reason ? ' ' : ''}<span class="text-ink-2">({rc.cause})</span>{/if}{#if rc.message}<span class="block">{rc.message}</span>{/if}{#if !rc.reason && !rc.cause && !rc.message}-{/if}{/if}</td
								>
								<td data-label="Delivery" class="num">{rc.deliveryCount}{rc.maxDeliveries > 0 ? ` of ${rc.maxDeliveries}` : ''}</td>
							</tr>
						{/each}
					</tbody>
				</table>
			</div>
			<div class="px-4 pb-3"><Pagination testid="receipts" noun="receipt" page={r.page} count={receipts.length} {previousHref} {nextHref} firstHref={receiptsHref({ cursor: '', page: 1 })} onnext={next} /></div>
		{/if}
	</section>
{/if}

{#if acting === 'pause' && source}
	<Dialog title="Pause {source.name}" testid="event-source-pause-dialog" onclose={() => (acting = '')} glyph="pause">
		{#snippet body()}
			<form class="flex flex-col gap-3" onsubmit={(e) => { e.preventDefault(); void pause(); }}>
				<p class="text-sm text-ink-2">Its instances stop taking messages until it is resumed{atMostOnce ? '; at most once, so what is published meanwhile is lost' : '; the broker keeps what is published meanwhile'}.</p>
				<label class="flex flex-col gap-1"
					><span class="text-sm font-semibold text-ink-2">Reason</span><input class="field" bind:value={reason} required maxlength="256" data-testid="event-source-pause-reason" /></label
				>
				{#if actError}<p class="text-fail" role="alert">{actError}</p>{/if}
				<div class="flex justify-end gap-2">
					<button type="button" class="btn" onclick={() => (acting = '')}>Keep it running</button>
					<button type="submit" class="btn btn-primary" disabled={busy || !reason.trim()} data-testid="event-source-pause-confirm"><Icon name="pause" />{busy ? 'Pausing…' : 'Pause'}</button>
				</div>
			</form>
		{/snippet}
	</Dialog>
{/if}

{#if acting === 'restart' && source}
	<ConfirmDialog
		title="Restart {source.name}'s instances?"
		testid="event-source-restart-dialog"
		acceptLabel="Restart"
		cancelLabel="Leave them"
		acceptTestid="event-source-restart-confirm"
		cancelTestid="event-source-restart-cancel"
		glyph="retry"
		{busy}
		error={actError}
		onaccept={() => void restart()}
		oncancel={() => (acting = '')}
	>
		{#snippet body()}
			<p>Each instance is replaced beside the one it replaces, and the old one stops once the new one is ready. Nothing about the source changes.</p>
			<label class="mt-3 flex gap-2"><input type="checkbox" bind:checked={refreshImage} data-testid="event-source-restart-refresh" /><span>Resolve its image's tag to a digest again</span></label>
			<label class="mt-2 flex gap-2"
				><input type="checkbox" bind:checked={inPlace} data-testid="event-source-restart-in-place" /><span
					>In place: stop each instance before its replacement starts, where the pool has no room for one more. The slot it frees is not reserved{atMostOnce ? ', and an at-most-once source loses what is published while it is stopped' : ''}.</span
				></label
			>
			<p class="mt-3 font-mono text-xs text-ink-3">{restartCommand}</p>
		{/snippet}
	</ConfirmDialog>
{/if}

{#if acting === 'delete' && source}
	<ConfirmDialog
		title="Delete {source.name}?"
		testid="event-source-delete-dialog"
		acceptLabel="Delete source"
		cancelLabel="Keep it"
		acceptTestid="event-source-delete-confirm"
		cancelTestid="event-source-delete-cancel"
		destructive
		glyph="trash"
		{busy}
		error={actError}
		onaccept={() => { if (source) void remove(source.id); }}
		oncancel={() => (acting = '')}
	>
		{#snippet body()}
			<p>Its instances are stopped and what it kept is removed; until then it reads Deleting. Runs it started go on. Only the source with id <span class="font-mono">{source.id}</span> is deleted, so one made since under this name is left alone.</p>
		{/snippet}
	</ConfirmDialog>
{/if}
