import { expect, test } from 'bun:test';
import { create } from '@bufbuild/protobuf';
import { Code, ConnectError } from '@connectrpc/connect';
import { CancelRunsOutcome, CancelRunsResponseSchema, CancelRunsResultSchema } from '../src/lib/gen/orkstack/v1/run_service_pb';
import { FilterOperator, filterOf } from '../src/lib/listFilter';
import {
	BULK_DEFAULT_MAX,
	BULK_MAX,
	bulkCancelOffer,
	confirmRequest,
	maxRunsProblem,
	outcomeWords,
	previewSummary,
	refusalOf,
	tally,
	wouldCancel
} from '../src/lib/bulkCancel';

const filters = [filterOf('status', FilterOperator.EQUALS, ['RUNNING'])];
const enforced = (permissions: string[], scope = 'namespace:team') => ({ enforced: true, held: [{ scope, permissions }] });

test('offered only to a caller with run.cancel.bulk and run.read in the namespace, and held with no filter', () => {
	expect(bulkCancelOffer(enforced(['run.cancel.bulk', 'run.read']), 'team', filters)).toEqual({ shown: true, disabled: '' });
	expect(bulkCancelOffer(enforced(['run.cancel.bulk']), 'team', filters).shown).toBe(false);
	expect(bulkCancelOffer(enforced(['run.read']), 'team', filters).shown).toBe(false);
	expect(bulkCancelOffer(enforced(['run.cancel.bulk', 'run.read'], 'namespace:other'), 'team', filters).shown).toBe(false);
	expect(bulkCancelOffer({ enforced: false, held: [] }, 'team', filters).shown).toBe(true);
	const unfiltered = bulkCancelOffer(enforced(['run.cancel.bulk', 'run.read']), 'team', []);
	expect(unfiltered.shown).toBe(true);
	expect(unfiltered.disabled).toContain('Filter');
});

test('max runs: empty is the default, 1 to the cap, and nothing else', () => {
	expect(BULK_DEFAULT_MAX).toBe(100);
	expect(BULK_MAX).toBe(500);
	expect(maxRunsProblem('')).toBe('');
	expect(maxRunsProblem('1')).toBe('');
	expect(maxRunsProblem('500')).toBe('');
	expect(maxRunsProblem('501')).toContain('500');
	expect(maxRunsProblem('0')).not.toBe('');
	expect(maxRunsProblem('2.5')).not.toBe('');
	expect(maxRunsProblem('ten')).not.toBe('');
});

const result = (runId: string, outcome: CancelRunsOutcome, message = '') =>
	create(CancelRunsResultSchema, { runId, orkflow: 'etl', outcome, message });

test('a confirm carries exactly the would-cancel ids of the preview and its digest', () => {
	const preview = create(CancelRunsResponseSchema, {
		matched: 2, scanned: 9, previewDigest: 'sha256:abc',
		results: [result('ork-a', CancelRunsOutcome.WOULD_CANCEL), result('ork-b', CancelRunsOutcome.EXCLUDED_CHILD),
			result('ork-c', CancelRunsOutcome.WOULD_CANCEL)]
	});
	expect(wouldCancel(preview)).toEqual(['ork-a', 'ork-c']);
	const req = confirmRequest({ namespace: 'team', filters, reason: '  drain  ', maxRuns: 50 }, preview);
	expect(req.confirm).toBe(true);
	expect(req.runIds).toEqual(['ork-a', 'ork-c']);
	expect(req.previewDigest).toBe('sha256:abc');
	expect(req.reason).toBe('drain');
	expect(req.maxRuns).toBe(50);
	expect(req.filters).toEqual(filters);
});

test('the preview summary names the matches, excluded children, what was read, and the cut', () => {
	const cut = create(CancelRunsResponseSchema, {
		matched: 100, scanned: 340, truncated: true,
		results: [result('ork-a', CancelRunsOutcome.WOULD_CANCEL), result('ork-b', CancelRunsOutcome.EXCLUDED_CHILD)]
	});
	const s = previewSummary(cut, 100);
	expect(s.headline).toBe('100 runs would be asked to cancel');
	expect(s.notes.join(' ')).toContain('1 child run is excluded');
	expect(s.notes.join(' ')).toContain('340 open runs read');
	expect(s.cut).toContain('100');
	expect(previewSummary(create(CancelRunsResponseSchema, { matched: 0, scanned: 4 }), 100).headline).toBe('No open run matches');
	expect(previewSummary(create(CancelRunsResponseSchema, { matched: 1, scanned: 1 }), 100).cut).toBe('');
});

test('each outcome has its words, and a confirm is tallied', () => {
	for (const o of [CancelRunsOutcome.WOULD_CANCEL, CancelRunsOutcome.EXCLUDED_CHILD, CancelRunsOutcome.CANCEL_REQUESTED,
		CancelRunsOutcome.ALREADY_ENDED, CancelRunsOutcome.SKIPPED_CHANGED, CancelRunsOutcome.FAILED, CancelRunsOutcome.NOT_REACHED]) {
		expect(outcomeWords(o).label).not.toBe('');
	}
	expect(outcomeWords(CancelRunsOutcome.FAILED).attention).toBe(true);
	expect(outcomeWords(CancelRunsOutcome.CANCEL_REQUESTED).attention).toBe(false);
	const done = create(CancelRunsResponseSchema, {
		results: [result('a', CancelRunsOutcome.CANCEL_REQUESTED), result('b', CancelRunsOutcome.CANCEL_REQUESTED),
			result('c', CancelRunsOutcome.FAILED, 'boom'), result('d', CancelRunsOutcome.NOT_REACHED)]
	});
	expect(tally(done)).toEqual({ requested: 2, attention: 2 });
});

test('the four refusals are read from their code, and a mismatch asks for a new preview', () => {
	const refusal = (code: Code, text: string) => refusalOf(new ConnectError(text, code));
	const mismatch = refusal(Code.FailedPrecondition, 'BULK_CANCEL_PREVIEW_MISMATCH: the digest is not that of these run ids');
	expect(mismatch.code).toBe('BULK_CANCEL_PREVIEW_MISMATCH');
	expect(mismatch.previewAgain).toBe(true);
	expect(mismatch.text).toContain('Preview again');
	for (const code of ['BULK_CANCEL_FILTER_REQUIRED', 'BULK_CANCEL_TOO_MANY', 'BULK_CANCEL_PREVIEW_REQUIRED']) {
		const r = refusal(Code.InvalidArgument, `${code}: details`);
		expect(r.code).toBe(code);
		expect(r.text).not.toBe('');
	}
	expect(refusal(Code.InvalidArgument, 'BULK_CANCEL_PREVIEW_REQUIRED: x').previewAgain).toBe(true);
	const other = refusalOf(new ConnectError('permission denied: run.cancel.bulk', Code.PermissionDenied));
	expect(other.code).toBe('');
	expect(other.text).toContain('run.cancel.bulk');
});
