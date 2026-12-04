<script lang="ts">
	// Namespace → Identity (UX35, surfaces.md §4): the namespace's identity
	// policy, its audiences and grants, and its id. Edited with the policy's own
	// etag, in an update that changes nothing else; a policy that changed since
	// it was read is read again with the edit kept. The server decides every
	// rule; the form only refuses what it would surely refuse.
	import { invalidateAll } from '$app/navigation';
	import Icon from '#lib/components/Icon.svelte';
	import NamespaceIdentityHistory from '#lib/components/NamespaceIdentityHistory.svelte';
	import { isStaleEtagConflict } from '#lib/adminErrors.ts';
	import { errorMessage } from '#lib/client.ts';
	import { namespaceClient } from '#lib/clients/namespaces.ts';
	import type { Namespace } from '#lib/gen/orkstack/v1/namespace_pb.ts';
	import { GRANT_ORIGINS, grantWords, policyEdit, policyFrom, policyProblems, type PolicyEdit } from '#lib/namespaceIdentity.ts';
	import { can, missing, permissionRefusal, type Grants } from '#lib/permissions.ts';

	let { record, grants }: { record: Namespace; grants: Grants } = $props();
	const policy = $derived(record.identity);
	const name = $derived(record.name);
	const canEdit = $derived(can(grants, 'namespace.policy.update', { namespace: record.name }));
	const grantNames = $derived(Object.keys(policy?.grants ?? {}).sort());

	let edit = $state<PolicyEdit | null>(null);
	// The etag the form's save names: the one it was read at, or, after a
	// conflict, the one read again under it.
	let etag = $state('');
	let busy = $state(false);
	let error = $state('');
	let conflict = $state(false);
	let saved = $state('');
	// The deployment's bound on the allowance, answered with the policy.
	const attemptsMax = $derived(policy ? policy.attemptsExtraMax : undefined);
	const problems = $derived(edit ? policyProblems(edit, attemptsMax) : []);

	function openEdit() {
		edit = policyEdit(policy);
		etag = policy?.etag ?? '';
		error = '';
		conflict = false;
		saved = '';
	}

	function addGrant() {
		edit?.grants.push({ name: '', provider: '', principal: '', orkflows: '', origins: [], currentOnly: false });
	}

	async function readAgain() {
		await invalidateAll();
		// Keep the edit; save it over the policy as it is now.
		etag = record.identity?.etag ?? '';
		conflict = false;
		error = '';
	}

	async function save() {
		if (!edit || problems.length) return;
		busy = true;
		error = '';
		try {
			const res = await namespaceClient(fetch).updateNamespace({ namespace: { ...record, identity: policyFrom(edit, etag, record.identity?.payloadEncryption) } });
			saved = `Saved: revision ${res.namespace?.identity?.revision ?? ''}.`;
			edit = null;
			await invalidateAll();
		} catch (e) {
			conflict = isStaleEtagConflict(e);
			const msg = errorMessage(e);
			const refused = permissionRefusal(msg);
			error = refused ? `Refused: you need ${refused.permission} at ${refused.scope}.` : msg;
		} finally {
			busy = false;
		}
	}
</script>

<section class="card mt-6" aria-labelledby="ns-identity-h" data-testid="ns-identity-{name}">
	<div class="card-head flex flex-wrap items-center gap-3">
		<h2 id="ns-identity-h">Identity</h2>
		{#if policy?.revision}<span class="tag tabular-nums" data-testid="ns-identity-revision-{name}">revision {policy.revision}</span>{/if}
		<div class="card-end">
			{#if !edit}
				<button type="button" class="btn btn-sm" disabled={!canEdit} aria-describedby={canEdit ? undefined : 'ns-identity-reason'} onclick={openEdit} data-testid="ns-identity-edit-{name}"><Icon name="edit" />Edit identity</button>
			{/if}
		</div>
	</div>
	{#if !canEdit}<p id="ns-identity-reason" class="px-4 pt-3 text-sm text-ink-3" data-testid="ns-identity-reason-{name}">{missing('namespace.policy.update', { namespace: name })}</p>{/if}
	{#if saved}<p class="confirm mx-4 mt-3 text-sm" role="status" data-testid="ns-identity-saved-{name}">{saved}</p>{/if}

	{#if !edit}
		<dl class="divide-y divide-rule text-sm">
			<div class="fact"><dt class="caps text-ink-muted">Namespace id</dt><dd class="font-mono" data-testid="ns-identity-id-{name}">{policy?.namespaceId || 'None yet: one is made when first needed'}</dd></div>
			<div class="fact">
				<dt class="caps text-ink-muted">Audiences</dt>
				<dd data-testid="ns-identity-audiences-{name}">
					{#if policy?.audiences.length}<ul class="font-mono break-all">{#each policy.audiences as a (a)}<li>{a}</li>{/each}</ul>{:else}None: its tasks may ask for no token{/if}
				</dd>
			</div>
			<div class="fact">
				<dt class="caps text-ink-muted">Versions</dt>
				<dd>{policy?.identitiesCurrentOnly ? 'Only a run of its Orkflow’s current version is given an identity.' : 'A run of any version is given an identity.'}</dd>
			</div>
			<div class="fact">
				<dt class="caps text-ink-muted">Extra attempts</dt>
				<dd data-testid="ns-identity-attempts-{name}">
					{#if policy?.attemptsExtra !== undefined}<span class="tabular-nums">{policy.attemptsExtra}</span> past a task’s own retries may hold its identity{:else}The deployment’s default (<code>identity.attempts.extra</code>){/if}{#if attemptsMax !== undefined}<span class="block text-sm text-ink-3" data-testid="ns-identity-attempts-max-{name}">The deployment allows at most <span class="tabular-nums">{attemptsMax}</span>.</span>{/if}
				</dd>
			</div>
		</dl>
		<div class="overflow-x-auto border-t border-rule">
			<table class="register register-stacked register-pairs" data-testid="ns-identity-grants-{name}">
				<caption class="sr-only">Grants</caption>
				<thead class="max-sm:sr-only"><tr><th>Grant</th><th>Acts as</th><th>For Orkflows</th><th>Starts</th><th>Versions</th></tr></thead>
				<tbody>
					{#each grantNames as g (g)}
						{@const grant = policy!.grants[g]}
						{@const words = grantWords(grant)}
						<tr data-testid="ns-identity-grant-{g}">
							<td class="font-mono">{g}</td>
							<td data-label="Acts as"><span class="font-mono break-all">{grant.principal}</span><span class="block text-sm text-ink-3">through <span class="font-mono">{grant.provider}</span></span></td>
							<td data-label="For Orkflows">{words.orkflows}</td>
							<td data-label="Starts">{words.origins}</td>
							<td data-label="Versions">{words.versions}</td>
						</tr>
					{:else}
						<tr><td colspan="5" class="text-ink-3" data-testid="ns-identity-no-grants-{name}">No grants: its tasks may act as no principal.</td></tr>
					{/each}
				</tbody>
			</table>
		</div>
		{#key policy?.revision}<NamespaceIdentityHistory namespace={name} />{/key}
	{:else}
		<form
			class="flex flex-col gap-4 p-4"
			data-testid="ns-identity-form-{name}"
			onsubmit={(e) => {
				e.preventDefault();
				void save();
			}}
		>
			<label class="flex max-w-2xl flex-col gap-1">
				<span class="text-sm font-semibold text-ink-2">Audiences, one a line</span>
				<textarea class="field w-full px-3 py-2 font-mono text-sm" rows="3" bind:value={edit.audiences} spellcheck="false" data-testid="ns-identity-form-audiences" aria-describedby="ns-aud-hint"></textarea>
				<span id="ns-aud-hint" class="text-sm text-ink-3">A trailing <code>*</code> matches any rest.</span>
			</label>
			<fieldset class="flex flex-col gap-3">
				<legend class="mb-1 text-sm font-semibold text-ink-2">Grants</legend>
				{#each edit.grants as g, i (i)}
					<div class="grant-edit" data-testid="ns-identity-form-grant-{i}">
						<label class="flex flex-col gap-1"><span class="text-sm text-ink-2">Name</span><input class="field h-9 w-full px-3 font-mono text-sm" bind:value={g.name} data-testid="ns-identity-form-grant-name-{i}" /></label>
						<label class="flex flex-col gap-1"><span class="text-sm text-ink-2">Provider</span><input class="field h-9 w-full px-3 font-mono text-sm" bind:value={g.provider} data-testid="ns-identity-form-grant-provider-{i}" /></label>
						<label class="flex flex-col gap-1 sm:col-span-2"><span class="text-sm text-ink-2">Principal</span><input class="field h-9 w-full px-3 font-mono text-sm" bind:value={g.principal} data-testid="ns-identity-form-grant-principal-{i}" /></label>
						<label class="flex flex-col gap-1 sm:col-span-2">
							<span class="text-sm text-ink-2">Orkflows, one a line: a name, <code>*</code>, or <code>owner/name</code></span>
							<textarea class="field w-full px-3 py-2 font-mono text-sm" rows="2" bind:value={g.orkflows} spellcheck="false" data-testid="ns-identity-form-grant-orkflows-{i}"></textarea>
						</label>
						<fieldset class="sm:col-span-2">
							<legend class="text-sm text-ink-2">Serves these starts (none ticked serves every kind)</legend>
							<div class="mt-1 flex flex-wrap gap-x-4 gap-y-1">
								{#each GRANT_ORIGINS as o (o)}
									<label class="flex items-center gap-1.5 text-sm"><input type="checkbox" bind:group={g.origins} value={o} data-testid="ns-identity-form-grant-origin-{i}-{o}" />{o}</label>
								{/each}
							</div>
						</fieldset>
						<label class="flex items-center gap-2 text-sm"><input type="checkbox" bind:checked={g.currentOnly} data-testid="ns-identity-form-grant-current-{i}" />Only its Orkflow’s current version</label>
						<div class="text-right"><button type="button" class="btn btn-sm" onclick={() => edit?.grants.splice(i, 1)} data-testid="ns-identity-form-grant-remove-{i}"><Icon name="trash" />Remove grant</button></div>
					</div>
				{/each}
				<div><button type="button" class="btn btn-sm" onclick={addGrant} data-testid="ns-identity-form-add-grant">Add grant</button></div>
			</fieldset>
			<label class="flex items-center gap-2 text-sm"><input type="checkbox" bind:checked={edit.identitiesCurrentOnly} data-testid="ns-identity-form-current-only" />Give an identity only to a run of its Orkflow’s current version</label>
			<label class="flex max-w-xs flex-col gap-1">
				<span class="text-sm font-semibold text-ink-2">Extra attempts</span>
				<input class="field tabular-nums" inputmode="numeric" bind:value={edit.attemptsExtra} placeholder="the deployment’s default" data-testid="ns-identity-form-attempts" aria-describedby="ns-att-hint" />
				<span id="ns-att-hint" class="text-sm text-ink-3">Attempts past a task’s own retries that may hold its identity{#if attemptsMax !== undefined}: at most <span class="tabular-nums">{attemptsMax}</span>, the deployment’s bound{:else}, within the deployment’s <code>identity.attempts.max_extra</code>{/if}.</span>
			</label>
			{#if problems.length}
				<ul class="alert alert-fail" role="alert" data-testid="ns-identity-form-problems">{#each problems as p (p)}<li>{p}</li>{/each}</ul>
			{/if}
			{#if error}
				<div class="flex flex-wrap items-center gap-3" role="alert" data-testid="ns-identity-form-error">
					<p class="text-fail">{error}</p>
					{#if conflict}<button type="button" class="btn btn-sm" onclick={readAgain} data-testid="ns-identity-form-read-again">Read it again, keeping my edit</button>{/if}
				</div>
			{/if}
			<div class="flex gap-2">
				<button type="submit" class="btn btn-primary" disabled={busy || problems.length > 0} data-testid="ns-identity-form-save"><Icon name="apply" />{busy ? 'Saving…' : 'Save identity'}</button>
				<button type="button" class="btn" onclick={() => (edit = null)} disabled={busy} data-testid="ns-identity-form-cancel">Keep as it was</button>
			</div>
			<p class="max-w-prose text-sm text-ink-3">Saved in an update of its own: nothing else of the namespace changes. A run already admitted keeps the identities it was admitted with.</p>
		</form>
	{/if}
</section>

<style>
	.fact {
		display: grid;
		column-gap: calc(var(--spacing) * 4);
		padding: calc(var(--spacing) * 2) calc(var(--spacing) * 4);
	}
	.grant-edit {
		display: grid;
		gap: calc(var(--spacing) * 3);
		padding: calc(var(--spacing) * 3);
		border: var(--rule-hair) solid var(--color-line);
		border-radius: var(--radius-md);
	}
	@media (min-width: 640px) {
		.fact {
			grid-template-columns: 12rem 1fr;
		}
		.grant-edit {
			grid-template-columns: 1fr 1fr;
		}
	}
</style>
