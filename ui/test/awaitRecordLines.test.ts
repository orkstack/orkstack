import { expect, test } from 'bun:test';
import { create } from '@bufbuild/protobuf';
import { readFileSync } from 'node:fs';
import {
	ListRecordedResultsResponseSchema,
	RecordedReadStop,
	RecordedResultKind,
	RecordedResultSchema,
	type ListRecordedResultsResponse,
	type RecordedResult
} from '../src/lib/gen/orkstack/v1/run_service_pb';
import {
	recordLinesAnswer,
	recordLinesBegin,
	recordLinesFailure,
	recordLinesInitial,
	recordLinesReset,
	recordLinesStale,
	recordLinesStart
} from '../src/lib/awaitRecord';

const row = (): RecordedResult =>
	create(RecordedResultSchema, {
		taskId: 'approve',
		kind: RecordedResultKind.RESOLUTION,
		principal: 'user:dex:ana',
		principalVerified: true
	});

const page = (
	results: RecordedResult[] = [],
	edit: { readComplete?: boolean; incompleteReason?: RecordedReadStop; nextPageToken?: string } = {}
): ListRecordedResultsResponse => create(ListRecordedResultsResponseSchema, { results, readComplete: true, ...edit });

test('settles on an empty answer', () => {
	let state = recordLinesStart(recordLinesInitial);
	const begun = recordLinesBegin(state);
	state = recordLinesAnswer(begun.state, begun.mine, page());
	expect(state.settled).toBe(true);
	expect(state.rows).toHaveLength(0);
	expect(state.readError).toBe('');
	expect(state.incomplete).toBe('');
	expect(state.more).toBe(false);
});

test('does not settle on a retryable error then settles on the answer', () => {
	let state = recordLinesStart(recordLinesInitial);
	let begun = recordLinesBegin(state);
	state = begun.state;
	state = recordLinesFailure(state, begun.mine, 'busy', true);
	expect(state.settled).toBe(false);
	begun = recordLinesBegin(state);
	state = begun.state;
	expect(state.settled).toBe(false);
	state = recordLinesAnswer(state, begun.mine, page());
	expect(state.settled).toBe(true);
});

test('ignores a stale answer', () => {
	let state = recordLinesStart(recordLinesInitial);
	const first = recordLinesBegin(state);
	state = first.state;
	const second = recordLinesBegin(state);
	state = second.state;
	state = recordLinesAnswer(state, first.mine, page([row()]));
	expect(state.settled).toBe(false);
	expect(state.rows).toHaveLength(0);
	state = recordLinesAnswer(state, second.mine, page());
	expect(state.settled).toBe(true);
	expect(state.rows).toHaveLength(0);
});

test('the reset and stale helpers keep an in-flight answer from landing', () => {
	let state = recordLinesStart(recordLinesInitial);
	const inFlight = recordLinesBegin(state);
	state = inFlight.state;
	state = recordLinesStale(state);
	state = recordLinesReset(state);
	expect(state.settled).toBe(false);
	expect(recordLinesAnswer(state, inFlight.mine, page([row()])).rows).toHaveLength(0);
});

test('the component always renders its root with data-settled and keeps its content conditional', () => {
	const source = readFileSync(`${import.meta.dir}/../src/lib/components/AwaitRecordLines.svelte`, 'utf8');
	const root = source.match(/<div[\s\S]*?data-settled=[^>]*>/);
	expect(root).not.toBeNull();
	expect(root![0]).toContain('data-testid="task-{taskId}-records"');
	expect(root![0]).toContain('data-settled={lines.settled ? \'true\' : \'false\'}');
	expect(source.indexOf('{#if hasContent}') > source.indexOf('data-settled')).toBe(true);
});
