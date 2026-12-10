import { expect, test } from 'bun:test';
import { create } from '@bufbuild/protobuf';
import { timestampFromMs } from '@bufbuild/protobuf/wkt';
import { Code, ConnectError } from '@connectrpc/connect';
import { Status } from '../src/lib/gen/orkstack/v1/common_pb';
import { AwaitResolvedVia } from '../src/lib/gen/orkstack/v1/run_pb';
import { RecordedResultKind, RecordedResultSchema, RecordedResultState, ResolveAwaitResponseSchema } from '../src/lib/gen/orkstack/v1/run_service_pb';
import { askAgainMs, deadlinePassedLine, deliverWords, recordLine, resolveWords } from '../src/lib/awaitRecord';

const at = (iso: string) => timestampFromMs(Date.parse(iso));
const rec = (o: Parameters<typeof create<typeof RecordedResultSchema>>[1]) =>
	create(RecordedResultSchema, { taskId: 'approve', kind: RecordedResultKind.RESOLUTION, principal: 'user:dex:ana', principalVerified: true, via: AwaitResolvedVia.API, askedAt: at('2026-12-01T10:00:00Z'), storedAt: at('2026-12-01T10:00:01Z'), ...o });

test('on record names who, by which door and when, read from the engine’s record', () => {
	const l = recordLine(rec({ state: RecordedResultState.ON_RECORD, taskStatus: Status.SUCCEEDED }));
	expect(l.headline).toBe('Recorded by the engine');
	expect(l.by).toEqual({ name: 'user:dex:ana', verified: true });
	expect(l.door).toBe('through the API');
	expect(l.times).toBe('asked 2026-12-01 10:00 UTC, stored 2026-12-01 10:00 UTC');
	expect(l.deliverNow).toBe(false);
	expect(recordLine(rec({ state: RecordedResultState.ON_RECORD, via: AwaitResolvedVia.CALLBACK, principal: '' })).door).toBe('through its callback');
});

test('recorded and not taken while the task awaits offers Deliver now, with what it is for', () => {
	const l = recordLine(rec({ state: RecordedResultState.NOT_APPLIED, taskStatus: Status.AWAITING }));
	expect(l.headline).toBe('Recorded by user:dex:ana at 2026-12-01 10:00 UTC; the run has not taken it');
	expect(l.deliverNow).toBe(true);
	// Its principal keeps its mark: verified or asserted, never plain text.
	expect(l.by).toEqual({ name: 'user:dex:ana', verified: true });
	expect(`${l.before}${l.by?.name}${l.after}`).toBe(l.headline);
	const asserted = recordLine(rec({ state: RecordedResultState.NOT_APPLIED, taskStatus: Status.FAILED, principalVerified: false }));
	expect(asserted.by).toEqual({ name: 'user:dex:ana', verified: false });
	expect(l.note).toBe('The run takes this answer when it is told again, or at its deadline.');
});

test('recorded in time and the run ended without it', () => {
	const l = recordLine(rec({ state: RecordedResultState.NOT_APPLIED, taskStatus: Status.FAILED }));
	expect(l.headline).toBe('An answer from user:dex:ana at 2026-12-01 10:00 UTC is on record and was not applied');
	expect(l.deliverNow).toBe(false);
});

test('a child run’s record not applied sends the reader to the parent, never to a resume', () => {
	const l = recordLine(rec({ state: RecordedResultState.NOT_APPLIED, taskStatus: Status.FAILED, inChildRun: true }));
	expect(l.note).toBe('Run the parent again; this answer is not carried over.');
	expect(l.deliverNow).toBe(false);
});

test('each other state has its own words, and none reads as on record', () => {
	expect(recordLine(rec({ state: RecordedResultState.NOT_TAKEN })).headline).toBe('Came after the task stopped waiting; not used');
	expect(recordLine(rec({ state: RecordedResultState.NOT_ON_RECORD })).headline).toBe('Not on record: no engine recorded this resolution');
	expect(recordLine(rec({ state: RecordedResultState.UNREAD })).headline).toBe('Could not be read');
	expect(recordLine(rec({ state: RecordedResultState.RECLAIMED })).headline).toBe('Removed with the run’s records');
	expect(recordLine(rec({ state: RecordedResultState.RECORDED_NEWER_FORMAT })).headline).toBe('Recorded in a newer format than this engine reads');
	expect(recordLine(rec({ state: RecordedResultState.UNSPECIFIED })).headline).toBe('Unknown: this page does not know what became of it');
	for (const s of [RecordedResultState.NOT_TAKEN, RecordedResultState.NOT_ON_RECORD, RecordedResultState.UNREAD, RecordedResultState.RECLAIMED, RecordedResultState.RECORDED_NEWER_FORMAT]) {
		expect(recordLine(rec({ state: s })).headline).not.toContain('Recorded by the engine');
	}
});

test('a composed task’s values say so', () => {
	expect(recordLine(rec({ kind: RecordedResultKind.COMPOSED, state: RecordedResultState.ON_RECORD })).headline).toBe('Values recorded by the engine');
	expect(recordLine(rec({ kind: RecordedResultKind.COMPOSED, state: RecordedResultState.NOT_ON_RECORD })).headline).toBe('Not on record');
});

test('deadlinePassedLine is read from the row’s deadline alone, only while it awaits', () => {
	const now = Date.parse('2026-12-01T12:00:00Z');
	expect(deadlinePassedLine(Status.AWAITING, at('2026-12-01T11:00:00Z'), now)).toBe('Past its deadline: the run reads its record, and if the store does not answer, reads it once more a few minutes later.');
	expect(deadlinePassedLine(Status.AWAITING, at('2026-12-01T13:00:00Z'), now)).toBe('');
	expect(deadlinePassedLine(Status.SUCCEEDED, at('2026-12-01T11:00:00Z'), now)).toBe('');
	expect(deadlinePassedLine(Status.AWAITING, undefined, now)).toBe('');
});

test('resolveWords says what a resolve request did in a run whose results the engine records', () => {
	expect(resolveWords(create(ResolveAwaitResponseSchema, { deliveryPending: true }))).toBe('Accepted and on record. The run will take it; resolve again to deliver it now.');
	expect(resolveWords(create(ResolveAwaitResponseSchema, { deadlinePassed: true }))).toBe('On record after the deadline passed: the run decides whether it takes it.');
	expect(resolveWords(create(ResolveAwaitResponseSchema, { repeat: true }))).toBe('');
	expect(resolveWords(create(ResolveAwaitResponseSchema, {}))).toBe('');
});

test('deliverWords names when the run was told, never that it applied it', () => {
	expect(deliverWords(create(ResolveAwaitResponseSchema, { toldAt: at('2026-12-01T12:00:00Z') }))).toBe('The run was told at 2026-12-01 12:00 UTC; check the task.');
	expect(deliverWords(create(ResolveAwaitResponseSchema, {}))).toBe('The run was told; check the task.');
});

test('a listing the engine put off is asked again, later each time, and then said to have failed', () => {
	const busy = new ConnectError('too many listings of recorded results; ask again in a second', Code.ResourceExhausted);
	const waits = [1, 2, 3].map((asked) => askAgainMs(busy, asked) ?? 0);
	expect(waits[0] > 1_000).toBe(true);
	expect(waits[1] > waits[0]).toBe(true);
	expect(waits[2] > waits[1]).toBe(true);
	expect(askAgainMs(busy, 4)).toBeUndefined();
});

test('any other failure of a listing is said at once', () => {
	expect(askAgainMs(new ConnectError('no', Code.PermissionDenied), 1)).toBeUndefined();
	expect(askAgainMs(new ConnectError('away', Code.Unavailable), 1)).toBeUndefined();
	expect(askAgainMs(new Error('offline'), 1)).toBeUndefined();
});
