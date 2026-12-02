<script lang="ts">
	// Identity → Issuer (UX35, surfaces.md §4): the task identity issuer as the
	// answering engine serves it. Its URL and subject format, what the engine
	// last read of the published keys and of the issuer URL, an example
	// subject in each form, every signing key and where it is in its life,
	// and the documents as served. Retiring a key asks whether it was rotated
	// or compromised, and for a compromise, from when (docs/TASK_IDENTITY.md,
	// "Rotation, with no outage"). Nothing here is read from metrics.
	import { invalidateAll } from '$app/navigation';
	import { timestampDate } from '@bufbuild/protobuf/wkt';
	import ConfirmDialog from '#lib/components/ConfirmDialog.svelte';
	import ErrorPanel from '#lib/components/ErrorPanel.svelte';
	import Icon from '#lib/components/Icon.svelte';
	import ScopeNote from '#lib/components/ScopeNote.svelte';
	import SheetHeader from '#lib/components/SheetHeader.svelte';
	import TimeAgo from '#lib/components/TimeAgo.svelte';
	import { errorMessage } from '#lib/client.ts';
	import { identityClient } from '#lib/clients/identity.ts';
	import type { SigningKey } from '#lib/gen/orkstack/v1/identity_pb.ts';
	import { exampleSubjects, instantWords, keyLife, liveCheck, parseInstant, retireEffect, type RetireKind } from '#lib/issuer.ts';
	import { providerDeclaration, providerLastCall } from '#lib/orkers.ts';
	import { can, missing, permissionRefusal } from '#lib/permissions.ts';
	import type { PageProps } from './$types';

	let { data }: PageProps = $props();
	const issuer = $derived(data.issuer);
	const enabled = $derived(issuer?.enabled ?? false);
	const canRetire = $derived(can(data.grants, 'identity.keys.retire'));
	const retireReason = missing('identity.keys.retire');
	const anySigning = $derived(data.keys.some((k) => k.signing));
	const live = $derived(issuer ? liveCheck(issuer, data.keys.filter((k) => k.published && !k.retiredAt).map((k) => k.keyId)) : null);
	const subjects = $derived(issuer?.enabled ? exampleSubjects(issuer.subjectFormat, issuer.trustDomain) : []);

	const cli = [
		{ label: 'The issuer and what the engine last read', command: 'orkctl admin identity issuer get' },
		{ label: 'Write its documents for an HTTPS host', command: 'orkctl admin identity issuer export --out DIR' },
		{ label: 'The signing keys', command: 'orkctl admin identity keys list' },
		{ label: 'Retire a key a newer one replaced', command: 'orkctl admin identity keys retire -- KID' },
		{ label: 'Retire a key that may have leaked', command: 'orkctl admin identity keys retire --compromised-from T -- KID' }
	];

	// The datetime field's bound, in the browser's own zone as the field reads it.
	function localNow(): string {
		const d = new Date();
		return new Date(d.getTime() - d.getTimezoneOffset() * 60000).toISOString().slice(0, 16);
	}

	function pretty(json: string): string {
		try {
			return JSON.stringify(JSON.parse(json), null, 2);
		} catch {
			return json;
		}
	}

	// ── the retire dialog ───────────────────────────────────────────────
	let retiring = $state.raw<SigningKey | null>(null);
	let kind = $state<RetireKind>('rotated');
	let fromText = $state('');
	let busy = $state(false);
	let error = $state('');
	let done = $state('');
	const from = $derived(kind === 'compromised' ? parseInstant(fromText, new Date()) : null);
	const effect = $derived(retireEffect(kind, from && 'at' in from ? from.at : null));
	// A key retired before can still be marked compromised; one marked
	// compromised can only have its moment moved earlier.
	const onlyCompromise = $derived(!!retiring?.retiredAt);

	function openRetire(k: SigningKey) {
		retiring = k;
		kind = k.retiredAt ? 'compromised' : 'rotated';
		fromText = '';
		error = '';
		done = '';
	}

	async function confirmRetire() {
		if (!retiring) return;
		error = '';
		let compromisedFrom: Date | undefined;
		if (kind === 'compromised') {
			if (!from || 'error' in from) {
				error = from && 'error' in from ? from.error : 'Give the earliest moment the key may have leaked.';
				return;
			}
			compromisedFrom = from.at;
		}
		busy = true;
		try {
			const res = await identityClient(fetch).retireSigningKey({
				keyId: retiring.keyId,
				compromisedFrom: compromisedFrom ? { seconds: BigInt(Math.floor(compromisedFrom.getTime() / 1000)), nanos: 0 } : undefined
			});
			const kept = res.key;
			done = kept?.compromisedFrom
				? `Retired ${retiring.keyId} as compromised from ${instantWords(timestampDate(kept.compromisedFrom))}.`
				: `Retired ${retiring.keyId}.`;
			retiring = null;
			await invalidateAll();
		} catch (e) {
			const msg = errorMessage(e);
			const refused = permissionRefusal(msg);
			error = refused ? `Refused: you need ${refused.permission} at ${refused.scope}.` : msg;
		} finally {
			busy = false;
		}
	}
</script>

<svelte:head><title>Admin — Identity — OrkStack</title></svelte:head>

<SheetHeader title="Identity" testid="identity-title" commands={cli} />

<ScopeNote testid="identity-scope">
	Deployment-wide: the namespace selector above does not scope it. A namespace's audiences and grants are on its own page under
	<a href="/admin/namespaces">Namespaces</a>.
</ScopeNote>

{#if data.issuerError}
	<ErrorPanel testid="identity-error" retryTestid="identity-retry" subject="the task identity issuer" message={data.issuerError} busy={false} onretry={() => invalidateAll()} />
{:else if !enabled}
	<section class="card max-w-prose p-5" data-testid="identity-off">
		<h2 class="text-md font-semibold">Task identity is off</h2>
		<p class="mt-2 text-ink-2">
			This engine issues no token: <code>identity.issuer</code> is not set. Tasks that declare <code>identities:</code> are refused at
			submit. TASK_IDENTITY.md says how to turn it on.
		</p>
		{#if issuer?.keysReadError}
			<p class="alert alert-fail mt-3" role="alert" data-testid="identity-keys-read-error"><span class="alert-ic"><Icon name="alert" /></span><span class="min-w-0 flex-1">{issuer.keysReadError}</span></p>
		{/if}
	</section>
{:else if issuer}
	{#if done}<p class="confirm mb-4 text-sm" role="status" data-testid="identity-retired">{done}</p>{/if}

	<section class="mb-8" aria-labelledby="issuer-h" data-testid="identity-issuer">
		<h2 id="issuer-h" class="mb-3 text-md font-semibold">Issuer</h2>
		<div class="border-t-(length:--rule-frame) border-b border-ink">
			<dl class="divide-y divide-rule text-sm">
				<div class="fact"><dt class="caps text-ink-muted">Issuer URL</dt><dd class="font-mono break-all" data-testid="identity-issuer-url">{issuer.issuer}</dd></div>
				<div class="fact">
					<dt class="caps text-ink-muted">Documents</dt>
					<dd data-testid="identity-serves">
						{issuer.serveDiscovery ? 'This engine serves them at the issuer URL.' : 'Exported: this engine does not serve them. Upload them again after every key change.'}
					</dd>
				</div>
				<div class="fact"><dt class="caps text-ink-muted">Subject format</dt><dd><code data-testid="identity-subject-format">{issuer.subjectFormat}</code></dd></div>
				<div class="fact">
					<dt class="caps text-ink-muted">Trust domain</dt>
					<dd data-testid="identity-trust-domain">{#if issuer.trustDomain}<code>{issuer.trustDomain}</code>, with its SPIFFE bundle below{:else}None: tokens carry one form of subject{/if}</dd>
				</div>
				<div class="fact">
					<dt class="caps text-ink-muted">Published keys</dt>
					<dd data-testid="identity-keys-read">
						{#if issuer.keysReadError}
							<span class="text-fail" role="alert">{issuer.keysReadError}</span>
						{:else if issuer.keysReadAt}
							Read <TimeAgo at={issuer.keysReadAt} />, sequence <span class="tabular-nums">{issuer.keysSequence}</span>
						{:else}
							Not read yet: this engine serves no key set until it has.
						{/if}
					</dd>
				</div>
				<div class="fact">
					<dt class="caps text-ink-muted">Issuer URL, as served</dt>
					<dd data-testid="identity-live">
						{#if live?.state === 'unchecked'}
							Not read yet. The engine reads it before a key first signs.
						{:else if live?.state === 'failed'}
							<span class="text-fail">Could not be read <TimeAgo at={issuer.liveCheckedAt} />: {issuer.liveError}</span>
						{:else if live}
							Read <TimeAgo at={issuer.liveCheckedAt} />: it served
							{#if issuer.liveKeyIds.length}<span class="font-mono">{issuer.liveKeyIds.join(', ')}</span>{:else}no key{/if}.
							{#if live.missing.length}<span class="mt-1 block" data-testid="identity-live-missing">Published and not served there then: <span class="font-mono">{live.missing.join(', ')}</span>. Export and upload if the issuer is exported.</span>{/if}
						{/if}
					</dd>
				</div>
			</dl>
		</div>
	</section>

	<section class="mb-8" aria-labelledby="subject-h" data-testid="identity-subjects">
		<h2 id="subject-h" class="mb-1 text-md font-semibold">A token's subject</h2>
		<p class="mb-3 max-w-prose text-sm text-ink-3">For a task <code>upload</code> of the Orkflow <code>settle</code> in the namespace <code>payments</code>.</p>
		<ul class="flex flex-col gap-2">
			{#each subjects as s (s.form)}
				<li class="flex flex-wrap items-baseline gap-2" data-testid="identity-subject-{s.form}">
					<span class="{s.chosen ? 'tag' : 'pill-plain stamp-sm'}">{s.chosen ? 'sub' : s.form === 'spiffe' ? 'ork_spiffe_id claim' : 'ork_subject claim'}</span>
					<code class="break-all">{s.subject}</code>
				</li>
			{/each}
		</ul>
	</section>

	<section class="card mb-8" aria-labelledby="keys-h">
		<div class="card-head"><h2 id="keys-h">Signing keys <span class="tag">{data.keys.length}</span></h2></div>
		{#if data.keysError}
			<p class="alert alert-fail m-4" role="alert" data-testid="identity-keys-error"><span class="alert-ic"><Icon name="alert" /></span><span class="min-w-0 flex-1">{data.keysError}</span></p>
		{:else}
			<div class="overflow-x-auto">
				<table class="register register-stacked register-pairs keys-reg" data-testid="identity-keys">
					<thead class="max-sm:sr-only">
						<tr><th>Key</th><th>State</th><th>Published</th><th>Began signing</th><th>Retired</th><th>Held by</th><th><span class="sr-only">Actions</span></th></tr>
					</thead>
					<tbody>
						{#each data.keys as k (k.keyId)}
							{@const life = keyLife(k, anySigning)}
							<tr data-testid="identity-key-{k.keyId}">
								<td><span class="key-id font-mono" data-testid="identity-key-id-{k.keyId}">{k.keyId}</span><span class="block text-sm text-ink-3">{k.algorithm}</span></td>
								<td data-label="State">
									<span class="stamp stamp-sm {life.mark}" data-testid="identity-key-state-{k.keyId}" data-stage={life.stage}>{life.word}</span>
									{#if life.detail}<span class="mt-1 block text-sm text-ink-3">{life.detail}</span>{/if}
									{#if life.unheld && !k.retiredAt}<span class="mt-1 block text-sm text-ink-2" data-testid="identity-key-unheld-{k.keyId}">No engine has confirmed holding it this week.</span>{/if}
								</td>
								<td data-label="Published">{#if k.publishedAt}<TimeAgo at={k.publishedAt} />{#if k.publishedBy}<span class="block text-sm text-ink-3">by <span class="font-mono">{k.publishedBy}</span></span>{/if}{:else}<span class="text-ink-3">—</span>{/if}</td>
								<td data-label="Began signing">{#if k.activatedAt}<TimeAgo at={k.activatedAt} />{:else}<span class="text-ink-3">Not yet</span>{/if}</td>
								<td data-label="Retired">{#if k.retiredAt}<TimeAgo at={k.retiredAt} />{#if k.retiredBy}<span class="block text-sm text-ink-3">by <span class="font-mono">{k.retiredBy}</span></span>{/if}{:else}<span class="text-ink-3">—</span>{/if}</td>
								<td data-label="Held by">
									{#if k.holders.length}
										<ul class="text-sm">
											{#each k.holders as h (h.engine)}
												<li><span class="font-mono">{h.engine}</span> <span class="text-ink-3">{h.live ? 'running' : 'not running'}, confirmed <TimeAgo at={h.confirmedAt} /></span></li>
											{/each}
										</ul>
									{:else}<span class="text-ink-3">No engine</span>{/if}
								</td>
								<td class="row-acts text-right whitespace-nowrap max-sm:col-span-2">
										<button
											type="button"
											class="btn btn-sm"
											disabled={!canRetire}
											aria-describedby={canRetire ? undefined : 'retire-reason'}
											onclick={() => openRetire(k)}
											data-testid="identity-key-retire-{k.keyId}"><Icon name="ban" />{k.compromisedFrom ? 'Move compromise earlier' : k.retiredAt ? 'Mark compromised' : 'Retire'}</button
										>
								</td>
							</tr>
						{:else}
							<tr><td colspan="7" class="text-ink-3" data-testid="identity-keys-none">No signing key is published or held.</td></tr>
						{/each}
					</tbody>
				</table>
			</div>
			{#if !canRetire}<p id="retire-reason" class="px-4 pb-3 text-sm text-ink-3" data-testid="identity-retire-reason">{retireReason}</p>{/if}
		{/if}
	</section>

	<!-- Each pool's providers, as its live Orkers declare them. A provider an
	     Orker of the pool lacks, or declares otherwise, is marked: every Orker
	     of a pool has the same settings (AGENTS.md §5). -->
	<section class="card mb-8" aria-labelledby="providers-h" data-testid="identity-providers">
		<div class="card-head flex flex-wrap items-center gap-3">
			<h2 id="providers-h">Providers</h2>
			{#if data.providersReadAt}<span class="text-sm text-ink-3">read <TimeAgo at={data.providersReadAt} /></span>{/if}
		</div>
		{#if data.providersError}
			<p class="alert alert-fail m-4" role="alert" data-testid="identity-providers-error"><span class="alert-ic"><Icon name="alert" /></span><span class="min-w-0 flex-1">{data.providersError}</span></p>
		{:else if data.providerPools.length === 0}
			<p class="p-4 text-ink-3" data-testid="identity-providers-none">No live Orker serves a pool.</p>
		{:else}
			{#each data.providerPools as pool (pool.pool)}
				<div class="border-t border-rule" data-testid="identity-providers-pool-{pool.pool}">
					<h3 class="px-4 pt-3 text-sm font-semibold text-ink-2">Pool <span class="font-mono">{pool.pool}</span></h3>
					<div class="overflow-x-auto">
						<table class="register register-stacked register-pairs">
							<caption class="sr-only">Providers of pool {pool.pool}</caption>
							<thead class="max-sm:sr-only"><tr><th>Provider</th><th>Type</th><th>Across the pool</th><th>Declared by</th></tr></thead>
							<tbody>
								{#each pool.providers as p (p.name)}
									<tr data-testid="identity-provider-{pool.pool}-{p.name}">
										<td class="font-mono">{p.name}</td>
										<td data-label="Type">{p.type || '—'}</td>
										<td data-label="Across the pool">
											{#if p.differs}
												<span class="stamp stamp-sm bg-fail-tint text-fail mark-tri" data-testid="identity-provider-differs-{pool.pool}-{p.name}">Differs</span>
												<span class="mt-1 block text-sm text-ink-3">An Orker of the pool lacks it, or declares it otherwise.</span>
											{:else}
												<span class="stamp stamp-sm bg-succeeded-bg text-succeeded-fg mark-square">Same on every Orker</span>
											{/if}
										</td>
										<td data-label="Declared by">
											<ul class="text-sm">
												{#each p.orkers as o (o.orkerId)}
													<li><span class="font-mono">{o.orkerId}</span>{#if o.info}<span class="text-ink-3">: <span class="break-all">{providerDeclaration(o.info)}</span></span>{@const last = providerLastCall(o.info)}{#if last}<span class="block {o.info.lastResult?.ok === false ? 'text-fail' : 'text-ink-3'}" data-testid="identity-provider-last-{pool.pool}-{p.name}-{o.orkerId}">{last}</span>{/if}{/if}</li>
												{/each}
											</ul>
										</td>
									</tr>
								{:else}
									<tr><td colspan="4" class="text-ink-3" data-testid="identity-providers-none-{pool.pool}">Its Orkers declare no provider.</td></tr>
								{/each}
							</tbody>
						</table>
					</div>
					{#if pool.unansweredOrkers.length}
						<p class="px-4 pb-3 text-sm text-ink-2" data-testid="identity-providers-unanswered-{pool.pool}">Did not answer, so what they declare is unknown: <span class="font-mono">{pool.unansweredOrkers.join(', ')}</span>.</p>
					{/if}
				</div>
			{/each}
		{/if}
	</section>

	<section class="mb-8" aria-labelledby="docs-h" data-testid="identity-documents">
		<h2 id="docs-h" class="mb-3 text-md font-semibold">Documents, as served</h2>
		<div class="flex flex-col gap-2">
			{#each [{ id: 'discovery', name: '.well-known/openid-configuration', body: issuer.discovery }, { id: 'jwks', name: 'jwks.json', body: issuer.jwks }, { id: 'bundle', name: 'spiffe-bundle.json', body: issuer.spiffeBundle }].filter((d) => d.id !== 'bundle' || issuer.trustDomain) as d (d.id)}
				<details class="card" data-testid="identity-doc-{d.id}">
					<summary class="card-head cursor-pointer font-mono text-sm">{d.name}</summary>
					{#if d.body}
						<pre class="overflow-x-auto p-4 text-xs"><code>{pretty(d.body)}</code></pre>
					{:else}
						<p class="p-4 text-sm text-ink-3">Not served yet: the engine has not read the published keys.</p>
					{/if}
				</details>
			{/each}
		</div>
	</section>
{/if}

{#if retiring}
	<ConfirmDialog
		title="Retire {retiring.keyId}?"
		testid="identity-retire-dialog"
		acceptLabel={kind === 'compromised' ? 'Retire as compromised' : 'Retire key'}
		cancelLabel="Keep it"
		acceptTestid="identity-retire-confirm"
		cancelTestid="identity-retire-cancel"
		destructive
		glyph="ban"
		{busy}
		{error}
		acceptDisabled={kind === 'compromised' && (!from || 'error' in from)}
		acceptDisabledReason={from && 'error' in from ? from.error : ''}
		onaccept={confirmRetire}
		oncancel={() => (retiring = null)}
	>
		{#snippet body()}
			<fieldset class="flex flex-col gap-2">
				<legend class="mb-1 text-sm font-semibold text-ink-2">Rotated, or compromised?</legend>
				<label class="flex items-start gap-2" class:opacity-60={onlyCompromise}>
					<input type="radio" name="retire-kind" value="rotated" bind:group={kind} disabled={onlyCompromise} data-testid="identity-retire-rotated" />
					<span><strong>Rotated</strong>: a newer key replaced it.{#if onlyCompromise} <span class="text-ink-3">It is retired already.</span>{/if}</span>
				</label>
				<label class="flex items-start gap-2">
					<input type="radio" name="retire-kind" value="compromised" bind:group={kind} data-testid="identity-retire-compromised" />
					<span><strong>Compromised</strong>: it may have leaked.</span>
				</label>
			</fieldset>
			{#if kind === 'compromised'}
				<label class="mt-3 flex flex-col gap-1">
					<span class="text-sm font-semibold text-ink-2">From when</span>
					<input type="datetime-local" class="field" bind:value={fromText} max={localNow()} data-testid="identity-retire-from" aria-describedby="retire-from-hint" />
					<span id="retire-from-hint" class="text-sm text-ink-3">The earliest moment it may have leaked, in your own time zone.{#if retiring?.compromisedFrom} Now from {instantWords(timestampDate(retiring.compromisedFrom))}: it can only move earlier.{/if}</span>
				</label>
			{/if}
			<p class="mt-3" data-testid="identity-retire-effect">{effect}</p>
		{/snippet}
	</ConfirmDialog>
{/if}

<style>
	.fact {
		display: grid;
		column-gap: calc(var(--spacing) * 4);
		padding: calc(var(--spacing) * 2) calc(var(--spacing) * 3);
	}
	.fact dt {
		padding-top: calc(var(--spacing) * 0.5);
	}
	@media (min-width: 640px) {
		.fact {
			grid-template-columns: 12rem 1fr;
		}
		.keys-reg {
			min-width: 900px;
		}
		/* A key id reads whole on one line; the table scrolls where it must. */
		.keys-reg .key-id {
			white-space: nowrap;
		}
	}
	@media (max-width: 639.98px) {
		.row-acts {
			text-align: left;
		}
	}
</style>
