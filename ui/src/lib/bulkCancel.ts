// Bulk cancel from the runs list (E88 P11), pure and unit-tested: whether it
// is offered, the bound on what a preview lists, the confirm built from
// exactly what a preview listed, the words of each outcome, and the four
// refusals (docs/REASONS.md "Bulk cancel"). The server decides every request:
// it checks each run again before it acts.
import { create, type MessageInitShape } from '@bufbuild/protobuf';
import { ConnectError } from '@connectrpc/connect';
import { CancelRunsOutcome, CancelRunsRequestSchema, type CancelRunsResponse } from './gen/orkstack/v1/run_service_pb';
import type { FieldFilter } from './listFilter';
import { can, type Grants } from './permissions';

/** What a preview lists when no bound is given: the deployment's default. */
export const BULK_DEFAULT_MAX = 100;
/** The most runs one preview may list (engine.runs.bulk_cancel_max). */
export const BULK_MAX = 500;

/** Whether "Cancel matching runs" is offered, and why it is held. */
export interface BulkCancelOffer {
	shown: boolean;
	disabled: string;
}

/**
 * bulkCancelOffer: to a caller holding run.cancel.bulk and run.read in the
 * namespace, whom the server would otherwise refuse; held while the list is
 * not filtered, since a bulk cancel never acts on a whole namespace.
 */
export function bulkCancelOffer(g: Grants, namespace: string, applied: FieldFilter[]): BulkCancelOffer {
	const target = { namespace };
	if (!can(g, 'run.cancel.bulk', target) || !can(g, 'run.read', target)) return { shown: false, disabled: '' };
	if (applied.length === 0) return { shown: true, disabled: 'Filter the list first: a bulk cancel acts only on the runs a filter matches.' };
	return { shown: true, disabled: '' };
}

/** maxRunsProblem is why a bound cannot be sent, '' when it can (empty is the default). */
export function maxRunsProblem(text: string): string {
	const t = text.trim();
	if (t === '') return '';
	if (!/^\d+$/.test(t)) return 'The most runs is a whole number.';
	const n = Number(t);
	if (n < 1) return 'The most runs is at least 1.';
	if (n > BULK_MAX) return `The most runs is at most ${BULK_MAX}; cancel the rest in a second pass.`;
	return '';
}

/** The fields of the dialog a preview and its confirm both send. */
export interface BulkCancelAsk {
	namespace: string;
	filters: FieldFilter[];
	reason: string;
	/** 0 is the deployment's default. */
	maxRuns: number;
}

/** previewRequest asks which runs a confirm would act on; nothing is cancelled. */
export function previewRequest(ask: BulkCancelAsk): MessageInitShape<typeof CancelRunsRequestSchema> {
	return { namespace: ask.namespace, filters: ask.filters, reason: ask.reason.trim(), maxRuns: ask.maxRuns, confirm: false };
}

/** wouldCancel is a preview's would-cancel run ids, in its order. */
export function wouldCancel(preview: CancelRunsResponse): string[] {
	return preview.results.filter((r) => r.outcome === CancelRunsOutcome.WOULD_CANCEL).map((r) => r.runId);
}

/** confirmRequest acts on exactly the runs preview listed, bound to it by its digest. */
export function confirmRequest(ask: BulkCancelAsk, preview: CancelRunsResponse) {
	return create(CancelRunsRequestSchema, {
		...previewRequest(ask),
		confirm: true,
		runIds: wouldCancel(preview),
		previewDigest: preview.previewDigest
	});
}

const plural = (n: number, one: string, many: string) => `${n} ${n === 1 ? one : many}`;

/** What the dialog says of a preview. */
export interface PreviewSummary {
	headline: string;
	notes: string[];
	/** Why the list may be incomplete, '' when it is not. */
	cut: string;
}

export function previewSummary(preview: CancelRunsResponse, maxRuns: number): PreviewSummary {
	const children = preview.results.filter((r) => r.outcome === CancelRunsOutcome.EXCLUDED_CHILD).length;
	const headline = preview.matched === 0 ? 'No open run matches' : `${plural(preview.matched, 'run', 'runs')} would be asked to cancel`;
	const notes = [`${plural(preview.scanned, 'open run', 'open runs')} read`];
	if (children > 0) {
		notes.push(`${plural(children, 'child run is', 'child runs are')} excluded: cancelling ${children === 1 ? 'its' : 'their'} root reaches ${children === 1 ? 'it' : 'them'}`);
	}
	const cut = preview.truncated
		? `Not every matching run was read: the preview stops at ${maxRuns} runs, its scan bound or its time bound. Cancel these, then preview again for the rest.`
		: '';
	return { headline, notes, cut };
}

/** How one run's outcome reads; attention marks one that did not go as asked. */
export function outcomeWords(o: CancelRunsOutcome): { label: string; attention: boolean } {
	switch (o) {
		case CancelRunsOutcome.WOULD_CANCEL:
			return { label: 'Would cancel', attention: false };
		case CancelRunsOutcome.EXCLUDED_CHILD:
			return { label: 'Child run, excluded', attention: false };
		case CancelRunsOutcome.CANCEL_REQUESTED:
			return { label: 'Cancel requested', attention: false };
		case CancelRunsOutcome.ALREADY_ENDED:
			return { label: 'Already ended', attention: false };
		case CancelRunsOutcome.SKIPPED_CHANGED:
			return { label: 'Skipped: changed', attention: true };
		case CancelRunsOutcome.FAILED:
			return { label: 'Failed', attention: true };
		case CancelRunsOutcome.NOT_REACHED:
			return { label: 'Not reached', attention: true };
		default:
			return { label: 'Unknown', attention: true };
	}
}

/** tally counts a confirm's requested cancels and the runs that need a look. */
export function tally(done: CancelRunsResponse): { requested: number; attention: number } {
	let requested = 0;
	let attention = 0;
	for (const r of done.results) {
		if (r.outcome === CancelRunsOutcome.CANCEL_REQUESTED) requested++;
		else if (outcomeWords(r.outcome).attention) attention++;
	}
	return { requested, attention };
}

/** A refusal of CancelRuns: its reason code, what to tell the caller, and whether to preview again. */
export interface Refusal {
	code: string;
	text: string;
	previewAgain: boolean;
}

const REFUSALS: Record<string, { text: string; previewAgain: boolean }> = {
	BULK_CANCEL_FILTER_REQUIRED: { text: 'A bulk cancel needs a namespace and at least one filter. Filter the list, then try again.', previewAgain: false },
	BULK_CANCEL_TOO_MANY: { text: `That is more runs than one bulk cancel takes (at most ${BULK_MAX}). Ask for fewer and cancel the rest in a second pass.`, previewAgain: false },
	BULK_CANCEL_PREVIEW_REQUIRED: { text: 'A confirm needs the preview it confirms. Preview again.', previewAgain: true },
	BULK_CANCEL_PREVIEW_MISMATCH: { text: 'The confirm is not of the preview it names: the runs or the filter changed. Preview again and confirm what it lists.', previewAgain: true }
};

/** refusalOf reads a refusal's reason code from its message (`CODE: detail`). */
export function refusalOf(err: unknown): Refusal {
	const message = err instanceof ConnectError ? err.rawMessage : err instanceof Error ? err.message : String(err);
	const code = /^([A-Z][A-Z0-9_]+):/.exec(message)?.[1] ?? '';
	const known = REFUSALS[code];
	if (known) return { code, ...known };
	return { code: '', text: message, previewAgain: false };
}
