// Run → task's reading of what the engine recorded for an awaited or a
// composed task, in a run whose results the engine records (surfaces.md §4,
// docs/TASK_IDENTITY.md "Reading what is on record"). Every line is the
// record's (ListRecordedResults); "could not be read" is never "not on
// record", and a state this page does not know is never shown as on record.
import { timestampDate, type Timestamp } from '@bufbuild/protobuf/wkt';
import { Code, ConnectError } from '@connectrpc/connect';
import { Status } from '#lib/gen/orkstack/v1/common_pb.ts';
import { AwaitResolvedVia } from '#lib/gen/orkstack/v1/run_pb.ts';
import { RecordedResultKind, RecordedResultState, type RecordedResult, type ResolveAwaitResponse } from '#lib/gen/orkstack/v1/run_service_pb.ts';
import { instantWords } from '#lib/issuer.ts';

export interface RecordLine {
	/** The whole line in words, the principal's name inside it. */
	headline: string;
	/** The line drawn around its principal: before, the principal with its mark, after. */
	before: string;
	after: string;
	/** Who gave the answer, for a resolution on record. */
	by?: { name: string; verified: boolean };
	door: string;
	times: string;
	/** A sentence under the headline. */
	note: string;
	/** Offer Deliver now: on record, not taken, and the task still awaits. */
	deliverNow: boolean;
	/** The record says nothing is wrong. */
	ok: boolean;
}

const when = (t?: Timestamp) => (t ? instantWords(timestampDate(t)) : 'an unknown time');

/** recordLine is what one record, or a result that has none, says. */
export function recordLine(r: RecordedResult): RecordLine {
	const base: RecordLine = { headline: '', before: '', after: '', door: '', times: '', note: '', deliverNow: false, ok: false };
	// A line that names who gave the answer draws the principal with its mark
	// (verified or asserted), never as plain text.
	const naming = (before: string, after: string, rest: Partial<RecordLine>): RecordLine =>
		r.principal
			? { ...base, ...rest, headline: `${before}${r.principal}${after}`, before, after, by: { name: r.principal, verified: r.principalVerified } }
			: { ...base, ...rest, headline: `${before}its callback${after}`, before: `${before}its callback${after}` };
	const composed = r.kind === RecordedResultKind.COMPOSED || r.kind === RecordedResultKind.OUTPUTS;
	const times = r.askedAt || r.storedAt ? `asked ${when(r.askedAt)}, stored ${when(r.storedAt)}` : '';
	switch (r.state) {
		case RecordedResultState.ON_RECORD:
			if (composed) return { ...base, headline: 'Values recorded by the engine', before: 'Values recorded by the engine', times, ok: true };
			return {
				...base,
				headline: 'Recorded by the engine',
				before: r.principal ? 'Recorded by the engine: ' : 'Recorded by the engine',
				by: r.principal ? { name: r.principal, verified: r.principalVerified } : undefined,
				door: r.via === AwaitResolvedVia.CALLBACK ? 'through its callback' : r.via === AwaitResolvedVia.API ? 'through the API' : '',
				times,
				ok: true
			};
		case RecordedResultState.NOT_APPLIED:
			if (r.inChildRun) return naming('An answer from ', ` at ${when(r.storedAt)} is on record and was not applied`, { times, note: 'Run the parent again; this answer is not carried over.' });
			if (r.taskStatus === Status.AWAITING) {
				return naming('Recorded by ', ` at ${when(r.storedAt)}; the run has not taken it`, { times, note: 'The run takes this answer when it is told again, or at its deadline.', deliverNow: true });
			}
			return naming('An answer from ', ` at ${when(r.storedAt)} is on record and was not applied`, { times });
		case RecordedResultState.NOT_TAKEN:
			return { ...base, headline: 'Came after the task stopped waiting; not used', before: 'Came after the task stopped waiting; not used', times };
		case RecordedResultState.NOT_ON_RECORD:
			return { ...base, headline: composed ? 'Not on record' : 'Not on record: no engine recorded this resolution', before: composed ? 'Not on record' : 'Not on record: no engine recorded this resolution' };
		case RecordedResultState.UNREAD:
			return { ...base, headline: 'Could not be read', before: 'Could not be read', note: 'The store did not answer for this record. It says nothing about the answer.' };
		case RecordedResultState.RECLAIMED:
			return { ...base, headline: 'Removed with the run’s records', before: 'Removed with the run’s records' };
		case RecordedResultState.RECORDED_NEWER_FORMAT:
			return { ...base, headline: 'Recorded in a newer format than this engine reads', before: 'Recorded in a newer format than this engine reads', note: 'An engine of the newer release answers it.' };
	}
	return { ...base, headline: 'Unknown: this page does not know what became of it', before: 'Unknown: this page does not know what became of it' };
}

/** An instant as the run page carries one: a Timestamp's two fields. */
export type Instant = { seconds: bigint; nanos: number };

/** instantMs is an instant's milliseconds since the epoch. */
export function instantMs(t: Instant): number {
	return Number(t.seconds) * 1000 + Math.floor(t.nanos / 1e6);
}

/** deadlinePassedLine is said of an awaiting task whose deadline has passed, from the row's deadline alone. */
export function deadlinePassedLine(status: Status, deadline: Instant | undefined, nowMs: number): string {
	if (status !== Status.AWAITING || !deadline || instantMs(deadline) > nowMs) return '';
	return 'Past its deadline: the run reads its record, and if the store does not answer, reads it once more a few minutes later.';
}

/** resolveWords is what a resolve request did, beyond delivered or repeated. */
export function resolveWords(res: ResolveAwaitResponse): string {
	if (res.deadlinePassed) return 'On record after the deadline passed: the run decides whether it takes it.';
	if (res.deliveryPending) return 'Accepted and on record. The run will take it; resolve again to deliver it now.';
	return '';
}

/** deliverWords is Deliver now's answer: when the run was told, never that it applied it. */
export function deliverWords(res: ResolveAwaitResponse): string {
	return res.toldAt ? `The run was told at ${when(res.toldAt)}; check the task.` : 'The run was told; check the task.';
}

/** How long to wait before each asking again of a listing the engine was too busy to answer. */
const ASK_AGAIN_MS = [1_200, 2_500, 5_000];

/**
 * askAgainMs is how long to wait before listing again after the failure of the
 * asked-th listing in a row, or undefined to say it failed. Only a listing the
 * engine put off (one caller's listings are limited, and a page that follows a
 * run can ask faster) is asked again: it says nothing is wrong.
 */
export function askAgainMs(err: unknown, asked: number): number | undefined {
	return ConnectError.from(err).code === Code.ResourceExhausted ? ASK_AGAIN_MS[asked - 1] : undefined;
}
