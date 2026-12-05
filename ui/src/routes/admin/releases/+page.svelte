<script lang="ts">
	// Admin → Releases (docs/DEPLOY.md §3): which build of OrkStack takes new
	// runs, the one write that changes it, and what still holds a release
	// that takes none — the parity of `orkctl release …`.
	//
	// Nothing here is stored or polled: the page is one ListReleases read,
	// re-read on Refresh (the parity of `status --watch`) and after every
	// write. Each action's dialog re-reads its release on open and shows THAT
	// read's blockers, so a decision is made on what is true now, and the
	// write carries that read's revision: a routing that changed in between
	// is refused by the engine, and the refusal is shown in the dialog.
	import VersionText from '#lib/components/VersionText.svelte';
	import { goto, invalidateAll } from '$app/navigation';
	import { navigating, page } from '$app/state';
	import CliEquivalent from '#lib/components/CliEquivalent.svelte';
	import CliPopover from '#lib/components/CliPopover.svelte';
	import ConfirmDialog from '#lib/components/ConfirmDialog.svelte';
	import ErrorPanel from '#lib/components/ErrorPanel.svelte';
	import ListFilter from '#lib/components/ListFilter.svelte';
	import ReleaseHandovers from '#lib/components/ReleaseHandovers.svelte';
	import ScopeNote from '#lib/components/ScopeNote.svelte';
	import SheetHeader from '#lib/components/SheetHeader.svelte';
	import { listHref } from '#lib/browsing.ts';
	import { errorMessage } from '#lib/client.ts';
	import { systemClient } from '#lib/clients/system.ts';
	import { FilterOperator, filterFlags, filterOf, type FieldFilter } from '#lib/listFilter.ts';
	import { ListReleasesRequestSchema, ReleaseRole, type ListReleasesResponse, type Release } from '#lib/gen/orkstack/v1/system_service_pb.ts';
	import { withNamespace } from '#lib/namespace.ts';
	import {
		canPromote,
		canRamp,
		canRollBack,
		hasHolds,
		holdsSummary,
		encryptedRunsNote,
		identityRunsNote,
		noCurrentSentence,
		promoteResult,
		rampResult,
		refusedForEncryptedRuns,
		refusedForIdentityRuns,
		releaseCommand,
		releaseRowCommands,
		roleLabel,
		runsLabel,
		stateLabel,
		unversionedEncryptedLine,
		unversionedIdentityLine,
		validRampPercent,
		versioningOffSentence
	} from '#lib/releases.ts';
	import { fmtTimestamp } from '#lib/status.ts';
	import type { PageProps } from './$types';

	let { data }: PageProps = $props();

	let refreshing = $state(false);
	async function refresh() {
		refreshing = true;
		try {
			await invalidateAll();
		} finally {
			refreshing = false;
		}
	}
	const navigatingHere = $derived(
		navigating.to !== null && navigating.to.url.pathname === page.url.pathname
	);
	const busy = $derived(refreshing || navigatingHere);

	const resp = $derived(data.releases);
	const identityLine = $derived(resp ? unversionedIdentityLine(resp) : '');
	const encryptedLine = $derived(resp ? unversionedEncryptedLine(resp) : '');
	const current = $derived(resp?.releases.find((r) => r.role === ReleaseRole.CURRENT));
	// Filters select release ROWS (ListFilter); every other field of the answer
	// is the deployment's. So "no release is current" is only said of an
	// unfiltered answer: a filter that leaves the current release out of the
	// rows says nothing about whether one exists.
	const filtered = $derived(data.applied.length > 0);
	function applyFilters(filters: FieldFilter[]) {
		void goto(listHref('/admin/releases', {}, { filter: filters }), { reset: false });
	}
	const clearHref = listHref('/admin/releases', {});

	let expanded = $state<Record<string, boolean>>({});
	let result = $state('');

	// ── the dialog ──────────────────────────────────────────────────────
	type DialogKind = 'promote' | 'rollback' | 'ramp' | 'ramp-stop';
	let dialog = $state<{ kind: DialogKind; build: string } | null>(null);
	let dialogRead = $state<ListReleasesResponse | null>(null);
	let dialogLoading = $state(false);
	let dialogBusy = $state(false);
	let dialogError = $state('');
	let percent = $state('10');

	const dialogRelease = $derived(dialogRead?.releases.find((r) => r.buildId === dialog?.build));
	const dialogBlockers = $derived(dialogRelease?.blockers ?? []);
	const rampPercent = $derived(validRampPercent(percent));
	const judged = $derived(dialog?.kind !== 'ramp-stop');
	const acceptDisabled = $derived(
		dialogLoading ||
			!dialogRelease ||
			(judged && dialogBlockers.length > 0) ||
			(dialog?.kind === 'ramp' && rampPercent === null)
	);

	const titles: Record<DialogKind, string> = {
		promote: 'Promote release',
		rollback: 'Roll back to release',
		ramp: 'Ramp release',
		'ramp-stop': 'Stop the ramp of release'
	};
	const acceptLabels: Record<DialogKind, string> = {
		promote: 'Promote',
		rollback: 'Roll back',
		ramp: 'Ramp',
		'ramp-stop': 'Stop ramp'
	};

	// The command the dialog would run, or null while the typed ramp percent is
	// invalid: `--percent 0` there would be a stop-the-ramp, not what was typed.
	function dialogCommand(kind: DialogKind, build: string): string | null {
		switch (kind) {
			case 'promote':
				return releaseCommand('promote', build);
			case 'rollback':
				return releaseCommand('rollback', build);
			case 'ramp':
				return rampPercent === null ? null : releaseCommand('ramp', build, rampPercent);
			case 'ramp-stop':
				return releaseCommand('ramp', build, 0);
		}
	}

	async function openDialog(kind: DialogKind, build: string): Promise<void> {
		dialog = { kind, build };
		dialogRead = null;
		dialogError = '';
		percent = '10';
		dialogLoading = true;
		try {
			dialogRead = await systemClient(fetch).listReleases({ filters: [filterOf('build_id', FilterOperator.EQUALS, [build])] });
			if (!dialogRead.releases.some((r) => r.buildId === build)) {
				dialogError = `no release ${build} is known to the cluster any more; refresh the page`;
			}
		} catch (err) {
			dialogError = errorMessage(err);
		} finally {
			dialogLoading = false;
		}
	}

	function closeDialog(): void {
		dialog = null;
		dialogRead = null;
		dialogError = '';
	}

	async function accept(): Promise<void> {
		if (!dialog || !dialogRead) return;
		const { kind, build } = dialog;
		const pageRead = resp;
		dialogBusy = true;
		dialogError = '';
		try {
			if (kind === 'promote' || kind === 'rollback') {
				const res = await systemClient(fetch).promoteRelease({
					buildId: build,
					expectedRevision: dialogRead.revision
				});
				result = promoteResult(pageRead, build, res, kind === 'rollback');
			} else {
				const p = kind === 'ramp' ? (rampPercent ?? 0) : 0;
				const res = await systemClient(fetch).rampRelease({
					buildId: build,
					percent: p,
					expectedRevision: dialogRead.revision
				});
				result = rampResult(pageRead, build, p, res);
			}
			closeDialog();
			await invalidateAll();
		} catch (err) {
			// Shown in the dialog, never as a silently unchanged table; the
			// table is re-read so what changed underneath is visible.
			dialogError = errorMessage(err);
			await invalidateAll();
		} finally {
			dialogBusy = false;
		}
	}

	const roleClass = (r: Release): string => {
		switch (r.role) {
			case ReleaseRole.CURRENT:
				return 'border-ink bg-paper-sunken text-ink';
			case ReleaseRole.RAMPING:
				return 'border-blue bg-blue-tint text-blue-strong';
			case ReleaseRole.CANDIDATE:
				return 'border-dashed border-rule-strong text-ink';
			default:
				return 'border-rule-strong text-ink-muted';
		}
	};

	const actionClass =
		'btn btn-sm';

	// The page's commands.
	const cli = $derived([{ label: 'The releases', command: ['orkctl', 'release', 'status', ...filterFlags(data.applied)].join(' ') }]);
</script>

<svelte:head><title>Admin — Releases — OrkStack</title></svelte:head>

<SheetHeader title="Releases" commands={cli}>
	{#snippet meta()}
		<span class="figure text-xs text-ink-muted" data-testid="releases-observed-at"
			>observed at {fmtTimestamp(resp?.observedAt)}</span
		>
	{/snippet}
	{#snippet actions()}
		<button type="button" data-testid="releases-refresh" disabled={busy} onclick={() => void refresh()} class="btn">
			{busy ? 'Refreshing…' : 'Refresh'}
		</button>
	{/snippet}
</SheetHeader>

<ScopeNote testid="releases-scope">
	Releases of deployment <strong class="text-ink">{resp?.deploymentName || '—'}</strong>. A release
	is one build of the engine and Orkers, deployed together. Deployment-wide: the namespace switcher
	does not scope this page.
</ScopeNote>

{#if result}
	<p
		class="confirm mb-4 border-y border-rule py-2 text-sm text-ink"
		role="status"
		data-testid="releases-result"
	>
		{result}
	</p>
{/if}

<div class="mb-3"><ListFilter request={ListReleasesRequestSchema} applied={data.applied} testid="releases" onapply={applyFilters} {clearHref} /></div>

{#if data.releasesError}
	<ErrorPanel
		testid="releases-error"
		retryTestid="releases-retry"
		subject="this deployment's releases"
		message={data.releasesError}
		busy={refreshing}
		onretry={() => void refresh()}
	/>
{:else if !resp}
	<p class="text-sm text-ink-muted" data-testid="releases-loading">Loading releases…</p>
{:else if !resp.versioned}
	<p
		class="note max-w-prose px-4 py-3 text-sm text-ink-secondary"
		data-testid="releases-versioning-off"
	>
		{versioningOffSentence}
	</p>
{:else}
	{#if !current && !filtered}
		<p
			class="severity-warning mb-4 border border-red px-4 py-3 text-sm"
			data-testid="releases-no-current"
		>
			No release is current: {noCurrentSentence(resp.unversionedEngineReplicas)}
		</p>
	{:else if current && current.engineReplicas === 0}
		<p
			class="severity-error mb-4 border border-red bg-red-tint px-4 py-3 text-sm"
			role="alert"
			data-testid="releases-current-no-engine"
		>
			The current release has no running engine: new runs will not start.
		</p>
	{/if}

	{#if filtered && resp.releases.length === 0}
		<p class="mb-4 text-sm text-ink-muted" data-testid="releases-empty">No releases match these filters.</p>
	{/if}
	<div class="overflow-x-auto border-t-2 border-ink">
		<table class="register min-w-[960px]" data-testid="releases-table">
			<thead>
				<tr>
					<th scope="col">Release</th>
					<th scope="col">Role</th>
					<th scope="col" class="text-right">Engines</th>
					<th scope="col" class="text-right">Orkers</th>
					<th scope="col">Pools served</th>
					<th scope="col" class="text-right">Runs</th>
					<th scope="col">State</th>
					<th scope="col">Actions</th>
				</tr>
			</thead>
			{#each resp.releases as release (release.buildId)}
				{@const build = release.buildId}
				<tbody>
					<tr data-testid="release-row-{build}">
						<td class="figure font-semibold text-ink">{build}</td>
						<td>
							<span
								class="stamp {roleClass(release)}"
								data-testid="release-role-{build}">{roleLabel(release)}</span
							>
						</td>
						<td class="figure text-right text-ink" data-testid="release-engine-{build}"
							>{release.engineReplicas}</td
						>
						<td class="figure text-right text-ink" data-testid="release-orkers-{build}"
							>{release.orkers.length}</td
						>
						<td class="font-mono text-xs text-ink-secondary" data-testid="release-pools-{build}"
							>{release.poolsServed.length ? release.poolsServed.join(', ') : '—'}</td
						>
						<td
							class="figure text-right text-ink"
							data-testid="release-runs-{build}"
							data-tip={release.runsUnavailableReason || undefined}>{runsLabel(release)}{#if release.eventSources > 0 || release.eventSourceInstances > 0n}<span
									class="block text-xs text-ink-3"
									data-testid="release-sources-{build}">{release.eventSources} {release.eventSources === 1 ? 'source' : 'sources'}, {release.eventSourceInstances} {release.eventSourceInstances === 1n ? 'instance' : 'instances'}</span
								>{/if}</td
						>
						<td class="text-ink-secondary" data-testid="release-state-{build}"
							>{stateLabel(release)}</td
						>
						<td>
							<div class="flex flex-wrap items-center gap-1.5">
								{#if canPromote(release)}
									<button type="button" class={actionClass} data-testid="release-promote-{build}" onclick={() => void openDialog('promote', build)}>Promote</button>
								{/if}
								{#if canRollBack(release)}
									<button type="button" class={actionClass} data-testid="release-rollback-{build}" onclick={() => void openDialog('rollback', build)}>Roll back</button>
								{/if}
								{#if canRamp(release)}
									<button type="button" class={actionClass} data-testid="release-ramp-{build}" onclick={() => void openDialog('ramp', build)}>Ramp</button>
								{/if}
								{#if release.role === ReleaseRole.RAMPING}
									<button type="button" class={actionClass} data-testid="release-ramp-stop-{build}" onclick={() => void openDialog('ramp-stop', build)}>Stop ramp</button>
								{/if}
								{#if releaseRowCommands(release).length > 0}
									<!-- The row's one terminal icon: every action this release offers (ui/DESIGN.md, the Shell Icon Rule). -->
									<CliPopover testid="release-cli-{build}" title="Command line: release {build}" commands={releaseRowCommands(release)} />
								{/if}
							</div>
						</td>
					</tr>
					{#if (release.blockers.length > 0 && release.role !== ReleaseRole.CURRENT) || hasHolds(release) || release.runsUnavailableReason || identityRunsNote(release) || encryptedRunsNote(release)}
						<tr>
							<td colspan="8" class="pt-0 pb-3">
								{#if release.blockers.length > 0 && release.role !== ReleaseRole.CURRENT}
									<div
										class="note px-3 py-2 text-xs text-ink-secondary"
										data-testid="release-blockers-{build}"
									>
										<p class="font-semibold text-ink">
											{release.role === ReleaseRole.RAMPING
												? `${build} is ramping but cannot take more new runs — the runs it takes now are affected too:`
												: `${build} cannot take new runs yet:`}
										</p>
										<ul class="mt-1 list-disc space-y-0.5 pl-4">
											{#each release.blockers as blocker, i (i)}
												<li data-testid="release-blocker-{build}-{i}">{blocker.message}</li>
											{/each}
										</ul>
									</div>
								{/if}
								{#if release.runsUnavailableReason}
									<p class="mt-1 text-xs text-ink-muted" data-testid="release-runs-unknown-{build}">
										Runs in flight could not be counted: {release.runsUnavailableReason}
									</p>
								{/if}
								{#if identityRunsNote(release)}
									<p class="mt-1 text-xs text-ink-muted" data-testid="release-identity-runs-{build}">{identityRunsNote(release)}</p>
								{/if}
								{#if encryptedRunsNote(release)}
									<p class="mt-1 text-xs text-ink-muted" data-testid="release-encrypted-runs-{build}">{encryptedRunsNote(release)}</p>
								{/if}
								{#if hasHolds(release)}
									<button
										type="button"
										class="btn-disclosure mt-2 inline-flex items-center gap-1 text-xs font-semibold text-blue hover:underline"
										data-testid="release-holds-toggle-{build}"
										aria-expanded={!!expanded[build]}
										onclick={() => (expanded[build] = !expanded[build])}
									>
										{expanded[build] ? 'Hide' : 'Show'} what {build} is still finishing ({holdsSummary(release) || 'runs'})
									</button>
									{#if expanded[build]}
										<div class="mt-2 space-y-1 text-xs" data-testid="release-holds-{build}">
											{#if release.runs.length > 0}
												<ul class="space-y-0.5">
													{#each release.runs as run (run.id)}
														<li>
															<a
																class="link font-mono"
																href={withNamespace('/runs/' + run.id, run.namespace)}
																data-testid="release-run-{build}-{run.id}">{run.id}</a
															>
															<span class="text-ink-secondary"
																>{run.namespace || 'default'}/{run.orkflowName}@<VersionText version={run.orkflowVersion} /></span
															>
														</li>
													{/each}
												</ul>
												{#if release.runsInFlight > release.runs.length}
													<p class="text-ink-muted">and {release.runsInFlight - release.runs.length} more</p>
												{/if}
											{/if}
											{#each release.orkers as orker (orker.orkerId)}
												{#each orker.pins as pin, i (pin.runId + ':' + i)}
													{@const pinRun = release.runs.find((r) => r.id === pin.runId)}
													<div class="flex items-center gap-2" data-testid="release-pin-{build}-{orker.orkerId}-{pin.runId}">
														<span>
															pin {pin.pin || '-'} of run
															<!-- A pin names its run but not the run's namespace; only a run
															     listed for the release has one to link to. Any other
															     run id is text, never a link guessed into `default`. -->
															{#if pinRun}
																<a
																	class="link font-mono"
																	href={withNamespace('/runs/' + pin.runId, pinRun.namespace)}
																	data-testid="release-pin-run-{pin.runId}">{pin.runId}</a
																>
															{:else}
																<span class="font-mono" data-testid="release-pin-run-{pin.runId}">{pin.runId}</span>
															{/if}
															on <span class="font-mono">{orker.orkerId}</span>, expires {pin.expiresAt
																? fmtTimestamp(pin.expiresAt)
																: '-'}
														</span>
													</div>
												{/each}
											{/each}
											<p class="text-ink-muted">
												Keep one of its engines and one of its Orkers in every pool it serves running until it
												is drained, and stop no Orker that hosts an open pin.
											</p>
										</div>
									{/if}
								{/if}
							</td>
						</tr>
					{/if}
				</tbody>
			{/each}
		</table>
	</div>

	{#if resp.orkersUnavailableReason}
		<p
			class="severity-warning mt-4 border border-red px-3 py-2 text-sm"
			data-testid="releases-orkers-error"
		>
			{resp.orkersUnavailableReason}
		</p>
	{/if}

	<ReleaseHandovers />

	{#if resp.unattributedOrkers.length > 0}
		<section class="region mt-8 pt-3" data-testid="releases-unattributed">
			<h2 class="mb-2 text-md font-semibold text-ink">Orkers that belong to no release</h2>
			<ul class="text-sm text-ink-secondary">
				{#each resp.unattributedOrkers as orker (orker.orkerId)}
					<li class="border-b border-rule py-1.5" data-testid="releases-unattributed-{orker.orkerId}">
						<span class="font-mono">{orker.orkerId}</span>:
						{#if orker.unavailableReason}
							did not answer ({orker.unavailableReason})
						{:else if !orker.buildId}
							pool {orker.pool || '—'}, started without ORK_BUILD_ID
						{:else}
							pool {orker.pool || '—'}, release {orker.buildId} is no longer known to the cluster
						{/if}
					</li>
				{/each}
			</ul>
		</section>
	{/if}
{/if}

<!-- Said on a deployment that is not versioned too, where every such run is on no release. -->
{#if identityLine && !data.releasesError}
	<p class="mt-3 max-w-prose text-sm text-ink-secondary" data-testid="releases-unversioned-identity-runs">{identityLine}</p>
{/if}
{#if encryptedLine && !data.releasesError}
	<p class="mt-3 max-w-prose text-sm text-ink-secondary" data-testid="releases-unversioned-encrypted-runs">{encryptedLine}</p>
{/if}

{#if dialog}
	<ConfirmDialog
		title="{titles[dialog.kind]} {dialog.build}"
		testid="release-dialog"
		acceptTestid="release-dialog-accept"
		cancelTestid="release-dialog-cancel"
		acceptLabel={acceptLabels[dialog.kind]}
		busy={dialogBusy}
		error={dialogError}
		{acceptDisabled}
		onaccept={() => void accept()}
		oncancel={closeDialog}
	>
		{#snippet body()}
			{#if dialog}
				{#if dialog.kind === 'ramp'}
					<label class="mb-3 flex items-center gap-2">
						<span>Share of new runs (%)</span>
						<input
							data-testid="release-ramp-percent"
							bind:value={percent}
							inputmode="numeric"
							class="field h-8 w-20 px-2 text-sm"
						/>
					</label>
					{#if rampPercent === null}
						<p class="mb-2 text-xs text-red-strong" data-testid="release-ramp-percent-error">
							A ramp is a whole percent from 1 to 100; stop a ramp with Stop ramp.
						</p>
					{/if}
				{/if}
				{#if dialogLoading}
					<p data-testid="release-dialog-loading">Reading the release as it is now…</p>
				{:else if dialog.kind === 'ramp-stop'}
					<p data-testid="release-dialog-blockers">
						Stopping a ramp only takes new runs away from a release, so nothing is checked. The runs it
						took finish on it.
					</p>
				{:else if dialogRelease}
					<div data-testid="release-dialog-blockers">
						{#if dialogBlockers.length === 0}
							<p>No blockers: this release can take new runs.</p>
						{:else}
							<p class="font-medium text-ink-secondary">{dialog.build} cannot take new runs yet:</p>
							<ul class="mt-1 list-disc space-y-0.5 pl-4 text-ink-secondary">
								{#each dialogBlockers as blocker, i (i)}
									<li>{blocker.message}</li>
								{/each}
							</ul>
						{/if}
					</div>
				{/if}
				{@const command = dialogCommand(dialog.kind, dialog.build)}
				{#if command}
					<div class="mt-3 flex items-center gap-2 text-xs text-ink-muted">
						<span>CLI equivalent</span>
						<CliEquivalent {command} testid="release-dialog-cli" />
					</div>
				{/if}
				{#if (dialog.kind === 'promote' || dialog.kind === 'rollback') && refusedForIdentityRuns(dialogError)}
					<!-- The override stays a command a person types: it strands the runs it lets through. -->
					<div class="mt-3 text-xs text-ink-muted" data-testid="release-dialog-abandon">
						<p class="mb-1">Those runs stop until an engine with task identity returns, or are ended from the cluster (docs/UPGRADING.md). To go ahead anyway:</p>
						<CliEquivalent command={releaseCommand(dialog.kind, dialog.build, undefined, true)} testid="release-dialog-abandon-cli" />
					</div>
				{/if}
				{#if (dialog.kind === 'promote' || dialog.kind === 'rollback') && refusedForEncryptedRuns(dialogError)}
					<!-- The override stays a command a person types: it strands the runs it lets through. -->
					<div class="mt-3 text-xs text-ink-muted" data-testid="release-dialog-abandon-encrypted">
						<p class="mb-1">Those runs stop until an engine with payload encryption and their key returns, or are ended from the cluster (docs/UPGRADING.md). To go ahead anyway:</p>
						<CliEquivalent command={releaseCommand(dialog.kind, dialog.build, undefined, false, true)} testid="release-dialog-abandon-encrypted-cli" />
					</div>
				{/if}
			{/if}
		{/snippet}
	</ConfirmDialog>
{/if}
