<script lang="ts">
	import { goto, invalidateAll } from '$app/navigation';
	import { page } from '$app/state';
	import { untrack } from 'svelte';
	import { EDIT_PARAM, closedHref, editHref } from '#lib/editParam.ts';
	import { FilterOperator, filterOf } from '#lib/listFilter.ts';
	import ListFilter from '#lib/components/ListFilter.svelte';
	import { filterFlags, type FieldFilter } from '#lib/listFilter.ts';
	import { ListWebhooksRequestSchema } from '#lib/gen/orkstack/v1/webhook_service_pb.ts';
	import ConfirmDialog from '#lib/components/ConfirmDialog.svelte';
	import Icon from '#lib/components/Icon.svelte';
	import CliEquivalent from '#lib/components/CliEquivalent.svelte';
	import Dialog from '#lib/components/Dialog.svelte';
	import { webhookUpdateCli } from '#lib/automation.ts';
	import type { Webhook } from '#lib/gen/orkstack/v1/webhook_service_pb.ts';
	import WebhookDeliveries from '#lib/components/WebhookDeliveries.svelte';
	import { deliveriesCliCommand, deliveriesHref, webhookDeliveriesFilters } from '#lib/deliveries.ts';
	import ErrorPanel from '#lib/components/ErrorPanel.svelte';
	import ScopeNote from '#lib/components/ScopeNote.svelte';
	import SheetHeader from '#lib/components/SheetHeader.svelte';
	import { errorMessage } from '#lib/client.ts';
	import { webhookClient } from '#lib/clients/webhooks.ts';
	import { EventType } from '#lib/gen/orkstack/v1/run_pb.ts';
	import { fmtTimestamp } from '#lib/status.ts';
	import { OPT_IN_RUN_EVENTS, RUN_EVENTS, SCOPE_NAMESPACE_PATTERN, SCOPE_SLUG_PATTERN, TASK_EVENTS, webhookScope } from '#lib/webhooks.ts';
	import type { PageProps } from './$types';
	let { data }: PageProps = $props();

	// The subscriptions table's filters (ListFilter). The address is built by
	// deliveriesHref, so the Deliveries panel's own coordinates survive a
	// change of filters, and its paging keeps them.
	function applyFilters(filters: FieldFilter[]) {
		void goto(deliveriesHref(data.coordinates, { subscriptionFilters: filters }), { reset: false });
	}
	const clearHref = $derived(deliveriesHref(data.coordinates, { subscriptionFilters: [] }));
	let url = $state(''); let selected = $state<EventType[]>([]); let secret = $state(''); let shownSecret = $state(''); let formError = $state(''); let busy = $state(false); let deleting = $state(''); let deleteError = $state('');
	// The scope is free text, not a Select over existing namespaces or orkflows:
	// registration checks shape, never existence, so a subscription may be
	// registered before the orkflow it names is applied.
	let namespace = $state(''); let orkflowName = $state(''); let taskId = $state('');
	// A name is how an automation document addresses a subscription; it needs a
	// namespace scope, because a name is unique within one namespace and a
	// deployment-wide subscription belongs to none.
	let hookName = $state('');
	// Whether runs whose data is encrypted are sent to the address, in
	// plaintext: off unless set, and given for this URL and scope only.
	let plaintextRuns = $state(false);
	// The edit dialog: name, URL, events and scope change in place; the id and
	// the signing secret never do (UpdateWebhook).
	let editing = $state<Webhook | null>(null); let editName = $state(''); let editUrl = $state(''); let editEvents = $state<EventType[]>([]); let editNamespace = $state(''); let editOrkflow = $state(''); let editTask = $state(''); let editPlaintext = $state(false); let editError = $state(''); let saving = $state(false);
	function startEdit(hook: Webhook) { editing = hook; editName = hook.name; editUrl = hook.url; editEvents = [...hook.events]; editNamespace = hook.namespace; editOrkflow = hook.orkflowName; editTask = hook.taskId; editPlaintext = hook.plaintextRunsAcknowledged; editError = ''; }
	// The acknowledgment is for one URL and one scope: moving either says it
	// again, as the box now reads, so it never moves unseen.
	const editMoves = $derived(!!editing && (editUrl.trim() !== editing.url || editNamespace.trim() !== editing.namespace || editOrkflow.trim() !== editing.orkflowName || editTask.trim() !== editing.taskId));
	function toggleEdit(event: EventType, checked: boolean) { editEvents = checked ? [...editEvents, event] : editEvents.filter((value) => value !== event); }
	async function saveEdit() { if (!editing) return; saving = true; editError = ''; try { await webhookClient(fetch).updateWebhook({ id: editing.id, name: editName.trim(), url: editUrl.trim(), events: editEvents, namespace: editNamespace.trim(), orkflowName: editOrkflow.trim(), taskId: editTask.trim(), acknowledgePlaintextRuns: editPlaintext }); await goto(closedHref(page.url), { invalidateAll: true, reset: false }); } catch (err) { editError = errorMessage(err); } finally { saving = false; } }
	// A webhook's id links to its edit, and the address opens it: one on another
	// page of this list is asked for by id.
	let editMissing = $state('');
	function closeEdit() { void goto(closedHref(page.url), { reset: false }); }
	$effect(() => {
		const id = page.url.searchParams.get(EDIT_PARAM);
		const open = untrack(() => editing);
		editMissing = '';
		if (!id) {
			if (open) editing = null;
			return;
		}
		if (open?.id === id) return;
		const listed = data.webhooks.find((hook) => hook.id === id);
		if (listed) {
			untrack(() => startEdit(listed));
			return;
		}
		let live = true;
		webhookClient(fetch)
			.listWebhooks({ filters: [filterOf('id', FilterOperator.EQUALS, [id])] })
			.then((res) => {
				if (!live) return;
				const found = res.webhooks[0];
				if (found) startEdit(found);
				else editMissing = `Webhook ${id} is not registered.`;
			})
			.catch((err) => {
				if (live) editMissing = errorMessage(err);
			});
		return () => {
			live = false;
		};
	});
	const label = (event: EventType) => EventType[event];
	function toggle(event: EventType, checked: boolean) { selected = checked ? [...selected, event] : selected.filter((value) => value !== event); }
	async function register() { busy = true; formError = ''; shownSecret = ''; try { const response = await webhookClient(fetch).registerWebhook({ url, events: selected, secret, namespace: namespace.trim(), orkflowName: orkflowName.trim(), taskId: taskId.trim(), name: namespace.trim() ? hookName.trim() : '', acknowledgePlaintextRuns: plaintextRuns }); shownSecret = response.secret; url = ''; secret = ''; selected = []; namespace = ''; orkflowName = ''; taskId = ''; hookName = ''; plaintextRuns = false; await invalidateAll(); } catch (err) { formError = errorMessage(err); } finally { busy = false; } }
	async function remove() { if (!deleting) return; busy = true; deleteError = ''; try { await webhookClient(fetch).deleteWebhook({ id: deleting }); deleting = ''; await invalidateAll(); } catch (err) { deleteError = errorMessage(err); } finally { busy = false; } }
	// The list read's own Retry: it re-runs the loaders in place, as every
	// sibling admin page's does, so a transient failure is never a dead end.
	let retrying = $state(false);
	async function retry() { retrying = true; try { await invalidateAll(); } finally { retrying = false; } }
	const slugTitle = 'lowercase letters, digits and underscores, starting with a letter';
	const namespaceTitle = 'lowercase letters, digits and underscores, starting with a letter; dots join parts (team_a.prod), and a dot implies no hierarchy';
	const inputClass = 'field h-9 w-full px-3 text-sm';
</script>
<svelte:head><title>Admin — Webhooks — OrkStack</title></svelte:head>

<SheetHeader
	title="Webhooks"
	commands={[
		{ label: 'The subscriptions', command: ['orkctl', 'webhook', 'list', ...filterFlags(data.applied)].join(' ') },
		{ label: 'The deliveries', command: deliveriesCliCommand(data.coordinates) }
	]}
/>

<ScopeNote testid="webhooks-scope">Subscriptions are deployment-wide unless they name a scope. The namespace selector does not filter this list; each row states what it covers.</ScopeNote>

<h2 class="mb-2 text-md font-semibold text-ink">Subscriptions</h2>
{#if editMissing}<div class="mb-3"><ErrorPanel testid="webhook-edit-missing" message={editMissing} /></div>{/if}
<div class="mb-3"><ListFilter request={ListWebhooksRequestSchema} applied={data.applied} testid="webhooks" onapply={applyFilters} {clearHref} /></div>
{#if data.error}
	<ErrorPanel testid="webhooks-error" retryTestid="webhooks-retry" subject="the webhook subscriptions" message={data.error} busy={retrying} onretry={retry} />
{:else if data.webhooks.length === 0 && data.applied.length > 0}
	<p data-testid="webhooks-empty" class="text-sm text-ink-muted">No webhooks match these filters.</p>
{:else if data.webhooks.length === 0}
	<p data-testid="webhooks-empty" class="text-sm text-ink-muted">No webhooks are registered.</p>
{:else}
	<div class="relative overflow-x-auto border-t-2 border-ink">
		<table class="register min-w-[820px]" data-testid="webhook-list">
			<thead><tr><th scope="col">ID</th><th scope="col">Name</th><th scope="col">URL</th><th scope="col">Events</th><th scope="col">Scope</th><th scope="col">Created</th><th scope="col"><span class="sr-only">Actions</span></th></tr></thead>
			<tbody>
				{#each data.webhooks as webhook (webhook.id)}
					<tr class="transition-colors hover:bg-hover" data-testid="webhook-{webhook.id}">
						<td class="font-mono text-xs"><a class="link" data-testid="edit-webhook-{webhook.id}" data-sveltekit-reset="false" href={editHref(page.url, webhook.id)}>{webhook.id}</a></td>
						<td class="font-mono text-xs" data-testid="webhook-name-{webhook.id}">{webhook.name || '—'}</td>
						<td class="break-all">
							{webhook.url}
							{#if webhook.plaintextRunsAcknowledged}<span class="pill-plain mt-1 flex w-fit" data-testid="webhook-plaintext-{webhook.id}" data-tip="Sent the data of encrypted runs in plaintext, for this URL and scope only">Accepts encrypted runs in plaintext</span>
							{:else if !webhook.namespace && data.encryptionEnabled}<span class="pill-plain mt-1 flex w-fit" data-testid="webhook-withheld-{webhook.id}" data-tip="Deployment-wide: sent nothing of a run of any namespace that encrypts its runs">Encrypted runs not sent</span>
							{:else if data.encrypting.has(webhook.namespace)}<span class="pill-plain mt-1 flex w-fit" data-testid="webhook-withheld-{webhook.id}" data-tip="{webhook.namespace} encrypts its runs, and this subscription has not accepted them in plaintext">Encrypted runs not sent</span>
							{:else if data.unchecked.has(webhook.namespace)}<span class="pill-plain mt-1 flex w-fit" data-testid="webhook-unchecked-{webhook.id}" data-tip="{webhook.namespace} could not be read: whether it encrypts its runs is not known">Encryption not checked</span>{/if}
						</td>
						<td class="font-mono text-xs">{webhook.events.length ? webhook.events.map(label).join(', ') : 'ALL'}</td>
						<td class="font-mono text-xs" data-testid="webhook-scope-{webhook.id}">{webhookScope(webhook)}</td>
						<td class="figure text-xs text-ink-muted">{fmtTimestamp(webhook.createdAt)}</td>
						<td class="whitespace-nowrap">
							<a data-testid="webhook-deliveries-{webhook.id}" href={deliveriesHref(data.coordinates, { filters: webhookDeliveriesFilters(webhook.id), cursor: '', page: 1 }, 'deliveries')} class="link mr-3 text-sm font-semibold">Deliveries</a>
							<button type="button" data-testid="delete-webhook-{webhook.id}" onclick={() => { deleting = webhook.id; deleteError = ''; }} class="btn btn-sm"><Icon name="trash" />Delete</button>
						</td>
					</tr>
				{/each}
			</tbody>
		</table>
	</div>
{/if}
<WebhookDeliveries coordinates={data.coordinates} response={data.deliveries} error={data.deliveriesError} webhooks={data.panelWebhooks} />

<section class="region mt-10 pt-3" aria-labelledby="webhook-register-heading">
	<h2 id="webhook-register-heading" class="text-md font-semibold text-ink">Register webhook</h2>
	<form class="mt-3 max-w-3xl space-y-4" onsubmit={(event) => { event.preventDefault(); void register(); }}>
		<div>
			<label class="field-label" for="webhook-url">HTTP or HTTPS URL</label>
			<input id="webhook-url" data-testid="webhook-url" bind:value={url} required placeholder="https://example.com/hooks/orkstack" class={inputClass} />
		</div>
		<div class="grid gap-4 sm:grid-cols-3">
			<div><label class="field-label" for="webhook-namespace">Namespace <span class="field-hint">empty means every</span></label><input id="webhook-namespace" data-testid="webhook-namespace" bind:value={namespace} pattern={SCOPE_NAMESPACE_PATTERN} maxlength={200} data-tip={namespaceTitle} placeholder="analytics" class={inputClass} /></div>
			<div><label class="field-label" for="webhook-orkflow">Orkflow <span class="field-hint">empty means every</span></label><input id="webhook-orkflow" data-testid="webhook-orkflow" bind:value={orkflowName} pattern={SCOPE_SLUG_PATTERN} maxlength={200} data-tip={slugTitle} placeholder="nightly_etl" class={inputClass} aria-describedby="webhook-orkflow-hint" /><p class="mt-1 text-xs text-ink-muted" id="webhook-orkflow-hint">the namespace's own, never another's shared one</p></div>
			<div><label class="field-label" for="webhook-task">Task <span class="field-hint">empty means every</span></label><input id="webhook-task" data-testid="webhook-task" bind:value={taskId} pattern={SCOPE_SLUG_PATTERN} maxlength={200} data-tip={slugTitle} placeholder="extract" class={inputClass} /></div>
		</div>
		<div>
			<label class="field-label" for="webhook-name">Name <span class="field-hint">(optional — how an automation document refers to it)</span></label>
			<input id="webhook-name" data-testid="webhook-name" bind:value={hookName} disabled={!namespace.trim()} pattern={SCOPE_SLUG_PATTERN} maxlength={200} data-tip={slugTitle} placeholder="etl_loader" class="{inputClass} disabled:opacity-50" />
			{#if !namespace.trim()}<p class="mt-1 text-xs text-ink-muted" data-testid="webhook-name-hint">a name needs a namespace scope</p>{/if}
		</div>
		<fieldset class="border-y border-rule py-3">
			<legend class="field-label float-left w-full">Events <span class="field-hint">(none means a run's start, endings and resumption; every other event is opt-in)</span></legend>
			<div class="clear-left flex flex-wrap gap-x-4 gap-y-2" data-testid="webhook-run-events">{#each [...RUN_EVENTS, ...OPT_IN_RUN_EVENTS] as event (event)}<label class="flex items-center gap-1.5 font-mono text-xs text-ink"><input type="checkbox" data-testid="webhook-event-{label(event)}" checked={selected.includes(event)} onchange={(e) => toggle(event, e.currentTarget.checked)} />{label(event)}</label>{/each}</div>
			<div class="mt-2 flex flex-wrap gap-x-4 gap-y-2" data-testid="webhook-task-events">{#each TASK_EVENTS as event (event)}<label class="flex items-center gap-1.5 font-mono text-xs text-ink"><input type="checkbox" data-testid="webhook-event-{label(event)}" checked={selected.includes(event)} onchange={(e) => toggle(event, e.currentTarget.checked)} />{label(event)}</label>{/each}</div>
			<p class="mt-2 max-w-prose text-xs text-ink-muted" data-testid="webhook-task-caveat">Task events are best-effort hints with a short retry budget. A subscriber that must not miss one should reconcile with GetRun.</p>
		</fieldset>
		<div>
			<label class="field-label" for="webhook-secret">Signing secret <span class="field-hint">(optional)</span></label>
			<input id="webhook-secret" data-testid="webhook-secret" bind:value={secret} class={inputClass} />
		</div>
		<div>
			<label class="flex items-center gap-2 text-sm text-ink"><input type="checkbox" data-testid="webhook-plaintext" bind:checked={plaintextRuns} aria-describedby="webhook-plaintext-hint" />Send encrypted runs to this address in plaintext</label>
			<p id="webhook-plaintext-hint" class="mt-1 max-w-prose text-xs text-ink-muted">A run whose data is encrypted carries its input, output and origin in the request body. Without this, none is sent here. It holds for this URL and scope only.</p>
		</div>
		{#if formError}<ErrorPanel testid="webhook-register-error" message={formError} />{/if}
		<button type="submit" data-testid="register-webhook" disabled={busy} class="btn btn-primary">{busy ? 'Registering…' : 'Register webhook'}</button>
	</form>
	{#if shownSecret}<div data-testid="webhook-secret-once" class="note mt-4 max-w-3xl border-ink p-3 text-sm text-ink-secondary"><p class="font-semibold text-ink">Copy this signing secret now. It will not be shown again.</p><code class="mt-1 block break-all font-mono text-xs">{shownSecret}</code></div>{/if}
</section>

{#if deleting}<ConfirmDialog testid="delete-webhook-confirm" title="Delete webhook {deleting}?" glyph="trash" acceptLabel="Delete" acceptTestid="delete-webhook-accept" cancelTestid="delete-webhook-cancel" busy={busy} error={deleteError} destructive onaccept={remove} oncancel={() => { deleting = ''; deleteError = ''; }}>{#snippet body()}<p>Future matching events will no longer be delivered. In-flight delivery is not cancelled.</p>{/snippet}</ConfirmDialog>{/if}

{#if editing}
	<Dialog title="Edit webhook {editing.id}" testid="webhook-edit-dialog" onclose={closeEdit} widthClass="max-w-xl">
		{#snippet body()}
			<p class="mb-3 text-sm text-ink-secondary">Editing keeps this subscription's id and signing secret.</p>
			<form class="space-y-3" onsubmit={(event) => { event.preventDefault(); void saveEdit(); }}>
				<div><label class="field-label" for="webhook-edit-name">Name <span class="field-hint">(needs a namespace; empty makes it unnamed)</span></label><input id="webhook-edit-name" data-testid="webhook-edit-name" bind:value={editName} pattern={SCOPE_SLUG_PATTERN} maxlength={200} data-tip={slugTitle} class={inputClass} /></div>
				<div><label class="field-label" for="webhook-edit-url">URL</label><input id="webhook-edit-url" data-testid="webhook-edit-url" bind:value={editUrl} required class={inputClass} /></div>
				<div class="grid gap-3 sm:grid-cols-3">
					<div><label class="field-label" for="webhook-edit-namespace">Namespace</label><input id="webhook-edit-namespace" data-testid="webhook-edit-namespace" bind:value={editNamespace} pattern={SCOPE_NAMESPACE_PATTERN} maxlength={200} data-tip={namespaceTitle} class={inputClass} /></div>
					<div><label class="field-label" for="webhook-edit-orkflow">Orkflow</label><input id="webhook-edit-orkflow" data-testid="webhook-edit-orkflow" bind:value={editOrkflow} pattern={SCOPE_SLUG_PATTERN} maxlength={200} data-tip={slugTitle} class={inputClass} aria-describedby="webhook-edit-orkflow-hint" /><p class="mt-1 text-xs text-ink-muted" id="webhook-edit-orkflow-hint">the namespace's own, never another's shared one</p></div>
					<div><label class="field-label" for="webhook-edit-task">Task</label><input id="webhook-edit-task" data-testid="webhook-edit-task" bind:value={editTask} pattern={SCOPE_SLUG_PATTERN} maxlength={200} data-tip={slugTitle} class={inputClass} /></div>
				</div>
				<fieldset class="border-y border-rule py-3"><legend class="field-label float-left w-full">Events <span class="field-hint">(none means a run's start, endings and resumption)</span></legend>
					<div class="clear-left flex flex-wrap gap-x-4 gap-y-2">{#each [...RUN_EVENTS, ...OPT_IN_RUN_EVENTS, ...TASK_EVENTS] as event (event)}<label class="flex items-center gap-1.5 font-mono text-xs text-ink"><input type="checkbox" data-testid="webhook-edit-event-{label(event)}" checked={editEvents.includes(event)} onchange={(e) => toggleEdit(event, e.currentTarget.checked)} />{label(event)}</label>{/each}</div>
				</fieldset>
				<div>
					<label class="flex items-center gap-2 text-sm text-ink"><input type="checkbox" data-testid="webhook-edit-plaintext" bind:checked={editPlaintext} aria-describedby="webhook-edit-plaintext-hint" />Send encrypted runs to this address in plaintext</label>
					<p id="webhook-edit-plaintext-hint" class="mt-1 text-xs text-ink-muted" data-testid="webhook-edit-plaintext-hint">{#if editMoves && editPlaintext}Saving gives it again, for the new URL and scope.{:else}It holds for this URL and scope only.{/if}</p>
				</div>
				{#if editError}<ErrorPanel testid="webhook-edit-error" message={editError} />{/if}
				<div class="flex items-center justify-between gap-3">
					<button type="submit" data-testid="webhook-edit-submit" disabled={saving} class="btn btn-primary">{saving ? 'Saving…' : 'Save'}</button>
					<CliEquivalent command={webhookUpdateCli(editing?.id ?? "", { name: editName.trim(), url: editUrl.trim(), events: editEvents, namespace: editNamespace.trim(), orkflowName: editOrkflow.trim(), taskId: editTask.trim(), plaintextRuns: editPlaintext })} testid="webhook-edit-cli" />
				</div>
			</form>
		{/snippet}
	</Dialog>
{/if}
