<script lang="ts">
	// Namespace → Payload key (surfaces.md §4): the key this namespace's runs
	// are encrypted under in the execution cluster, whether it admits new
	// runs and since when, the current data key's age, and the webhook
	// subscriptions that are sent none of its runs. Selected or cleared in an
	// update of the identity policy that changes nothing else, under the
	// policy's own etag; the server decides every rule and its refusal is
	// shown in the form as it said it.
	import { invalidateAll } from '$app/navigation';
	import Icon from '#lib/components/Icon.svelte';
	import TimeAgo from '#lib/components/TimeAgo.svelte';
	import { isStaleEtagConflict } from '#lib/adminErrors.ts';
	import { errorMessage } from '#lib/client.ts';
	import { namespaceClient } from '#lib/clients/namespaces.ts';
	import { editHref } from '#lib/editParam.ts';
	import type { Namespace } from '#lib/gen/orkstack/v1/namespace_pb.ts';
	import type { Webhook } from '#lib/gen/orkstack/v1/webhook_service_pb.ts';
	import { keyProblems, keyState, withPayloadKey, type KeyEdit } from '#lib/payloadKey.ts';
	import { can, missing, permissionRefusal, type Grants } from '#lib/permissions.ts';

	let {
		record,
		grants,
		enabled,
		withheld,
		withheldError
	}: { record: Namespace; grants: Grants; enabled: boolean | undefined; withheld: Webhook[]; withheldError: string } = $props();
	const name = $derived(record.name);
	const pe = $derived(record.identity?.payloadEncryption);
	const said = $derived(keyState(pe));
	const canEdit = $derived(can(grants, 'namespace.policy.update', { namespace: record.name }));
	const hooksPage = { pathname: '/admin/webhooks', search: '' };

	let edit = $state<KeyEdit | null>(null);
	let busy = $state(false);
	let error = $state('');
	let refusedByEngines = $state(false);
	let saved = $state('');
	// The parts a selection lacks are named once a save was tried, not as the form opens.
	let tried = $state(false);
	const problems = $derived(edit ? keyProblems(edit) : []);

	function openEdit() {
		edit = { provider: pe?.provider ?? '', principal: pe?.principal ?? '', key: pe?.key ?? '' };
		error = '';
		saved = '';
		tried = false;
	}

	async function save(key: KeyEdit | null) {
		busy = true;
		tried = true;
		error = '';
		saved = '';
		refusedByEngines = false;
		try {
			await namespaceClient(fetch).updateNamespace({ namespace: { ...record, identity: withPayloadKey(record.identity, key) } });
		} catch (e) {
			const msg = errorMessage(e);
			const refused = permissionRefusal(msg);
			refusedByEngines = msg.includes('ENGINES_NO_PAYLOAD_ENCRYPTION');
			error = refused ? `Refused: you need ${refused.permission} at ${refused.scope}.` : isStaleEtagConflict(e) ? `${msg} Read the page again and select the key once more.` : msg;
			busy = false;
			return;
		}
		saved = key ? 'Saved: new runs are encrypted under this key.' : 'Cleared: new runs are not encrypted.';
		edit = null;
		tried = false;
		// The save stands; a page that could not be read again says so beside it.
		try {
			await invalidateAll();
		} catch (e) {
			saved += ` The page could not be read again (${errorMessage(e)}): reload it to see the key's state.`;
		} finally {
			busy = false;
		}
	}
</script>

<section class="card mt-6" aria-labelledby="ns-key-h-{name}" data-testid="ns-key-{name}">
	<div class="card-head flex flex-wrap items-center gap-3">
		<h2 id="ns-key-h-{name}">Payload key</h2>
		<span class={said.stamp} data-testid="ns-key-state-{name}">{said.word}</span>
		<div class="card-end">
			{#if !edit}
				<button type="button" class="btn btn-sm" disabled={!canEdit || enabled === false} aria-describedby={canEdit && enabled !== false ? undefined : `ns-key-reason-${name}`} onclick={openEdit} data-testid="ns-key-edit-{name}"><Icon name="edit" />{pe?.key ? 'Change key' : 'Select a key'}</button>
			{/if}
		</div>
	</div>
	{#if !canEdit}<p id="ns-key-reason-{name}" class="px-4 pt-3 text-sm text-ink-3" data-testid="ns-key-reason-{name}">{missing('namespace.policy.update', { namespace: name })}</p>
	{:else if enabled === false}<p id="ns-key-reason-{name}" class="px-4 pt-3 text-sm text-ink-3" data-testid="ns-key-reason-{name}">This deployment does not encrypt run data: its engines run with <code>payload_encryption.enabled</code> off.</p>{/if}
	{#if saved}<p class="confirm mx-4 mt-3 text-sm" role="status" data-testid="ns-key-saved-{name}">{saved}</p>{/if}

	{#if !edit}
		<dl class="divide-y divide-rule text-sm">
			<div class="fact">
				<dt class="caps text-ink-muted">Key</dt>
				<dd data-testid="ns-key-key-{name}">
					{#if pe?.key}<span class="font-mono break-all">{pe.key}</span><span class="block text-sm text-ink-3">at <span class="font-mono">{pe.provider}</span>, as <span class="font-mono break-all">{pe.principal}</span></span>{:else}None{/if}
				</dd>
			</div>
			<div class="fact">
				<dt class="caps text-ink-muted">State</dt>
				<dd data-testid="ns-key-sentence-{name}">{said.sentence}{#if pe?.key && pe.stateSince}<span class="block text-sm text-ink-3">Since <TimeAgo at={pe.stateSince} testid="ns-key-since-{name}" /></span>{/if}</dd>
			</div>
			{#if pe?.key}
				<div class="fact">
					<dt class="caps text-ink-muted">Current data key</dt>
					<dd data-testid="ns-key-data-key-{name}">
						{#if pe.currentKeyId}<span class="font-mono">{pe.currentKeyId}</span><span class="block text-sm text-ink-3">{#if pe.currentKeySince}made <TimeAgo at={pe.currentKeySince} testid="ns-key-data-key-age-{name}" />{/if}</span>{:else}None yet: one is made for the first new run{/if}
					</dd>
				</div>
				<div class="fact">
					<dt class="caps text-ink-muted">Webhooks</dt>
					<dd data-testid="ns-key-webhooks-{name}">
						{#if withheldError}<span class="text-ink-3">The subscriptions could not be read: {withheldError}</span>
						{:else if withheld.length}
							<p>Sent none of its runs: they have not accepted encrypted runs in plaintext.</p>
							<ul class="mt-1 text-sm">{#each withheld as hook (hook.id)}<li><a class="link font-mono" href={editHref(hooksPage, hook.id)} data-testid="ns-key-webhook-{hook.id}">{hook.name || hook.id}</a> <span class="font-mono break-all text-ink-3">{hook.url}</span></li>{/each}</ul>
						{:else}Every subscription that receives its runs accepts them in plaintext, or there is none.{/if}
					</dd>
				</div>
			{/if}
		</dl>
	{:else}
		<form
			class="flex flex-col gap-4 p-4"
			data-testid="ns-key-form-{name}"
			onsubmit={(e) => {
				e.preventDefault();
				tried = true;
				if (edit && !problems.length) void save(edit);
			}}
		>
			<div class="grid max-w-3xl gap-3 sm:grid-cols-2">
				<label class="flex flex-col gap-1"><span class="text-sm font-semibold text-ink-2">Provider</span><input class="field h-9 w-full px-3 font-mono text-sm" bind:value={edit.provider} placeholder="aws" data-testid="ns-key-form-provider" /></label>
				<label class="flex flex-col gap-1"><span class="text-sm font-semibold text-ink-2">Principal the engine acts as</span><input class="field h-9 w-full px-3 font-mono text-sm" bind:value={edit.principal} placeholder="arn:aws:iam::123456789012:role/ork-keys" data-testid="ns-key-form-principal" /></label>
				<label class="flex flex-col gap-1 sm:col-span-2">
					<span class="text-sm font-semibold text-ink-2">Key</span>
					<input class="field h-9 w-full px-3 font-mono text-sm" bind:value={edit.key} placeholder="alias/ork-payments" data-testid="ns-key-form-key" aria-describedby="ns-key-hint-{name}" />
					<span id="ns-key-hint-{name}" class="text-sm text-ink-3">A KMS key's id, alias or ARN, or a Transit key's name. It must be one the deployment's <code>payload_encryption.allowed_keys</code> lists.</span>
				</label>
			</div>
			{#if tried && problems.length}<ul class="alert alert-fail" role="alert" data-testid="ns-key-form-problems">{#each problems as p (p)}<li>{p}</li>{/each}</ul>{/if}
			{#if error}
				<div class="flex flex-col gap-1" role="alert" data-testid="ns-key-form-error">
					<p class="text-fail">{error}</p>
					{#if refusedByEngines}<p class="text-sm text-ink-2">An engine of an earlier release cannot encrypt runs yet. <a class="link" href="/admin/releases" data-testid="ns-key-form-releases">Admin → Releases</a> names its processes.</p>{/if}
				</div>
			{/if}
			<div class="flex flex-wrap gap-2">
				<button type="submit" class="btn btn-primary" disabled={busy || (tried && problems.length > 0)} data-testid="ns-key-form-save"><Icon name="apply" />{busy ? 'Saving…' : 'Encrypt new runs under this key'}</button>
				<button type="button" class="btn" onclick={() => (edit = null)} disabled={busy} data-testid="ns-key-form-cancel">Keep as it was</button>
				{#if pe?.key}<button type="button" class="btn ml-auto" onclick={() => void save(null)} disabled={busy} data-testid="ns-key-form-clear"><Icon name="trash" />Clear the key</button>{/if}
			</div>
			<p class="max-w-prose text-sm text-ink-3">Saved on its own: nothing else of the namespace changes. Clearing it stops encrypting new runs; runs already admitted keep the key they were admitted with.</p>
		</form>
	{/if}
</section>

<style>
	.fact {
		display: grid;
		column-gap: calc(var(--spacing) * 4);
		padding: calc(var(--spacing) * 2) calc(var(--spacing) * 4);
	}
	@media (min-width: 640px) {
		.fact {
			grid-template-columns: 12rem 1fr;
		}
	}
</style>
