import { expect, test } from 'bun:test';
import { archiveDroppedInput, archiveDroppedRows, reducedRunsSentence, runAgainNeedsInput, runAgainNote } from '../src/lib/runArchive';

// The loss lines a run read from its archive carries (orkstack.v1.Run
// archive_losses) are the engine's own sentences
// (internal/engine/archive.go, RunRowsTooLargeSentence and
// RunPayloadsTooLargeSentence). These helpers read which of them a run holds.
const ROWS = "this run's task rows are larger than its archive can hold, so the archive keeps its outcome and not these";
const PAYLOADS = "this run's input and output are not kept either, because the run is still larger than its archive can hold";

test('archiveDroppedRows and archiveDroppedInput read the engine sentences', () => {
	expect(archiveDroppedRows([ROWS])).toBe(true);
	expect(archiveDroppedInput([ROWS])).toBe(false);
	expect(archiveDroppedInput([ROWS, PAYLOADS])).toBe(true);
	expect(archiveDroppedRows([])).toBe(false);
	expect(archiveDroppedInput(['events 3 to 9 are not kept'])).toBe(false);
});

test('reducedRunsSentence is the CLI sentence for each report, and empty for none', () => {
	expect(reducedRunsSentence(0n, 'usage')).toBe('');
	expect(reducedRunsSentence(3n, 'usage')).toBe('3 runs were archived without their task rows: their tasks are NOT in these numbers');
	expect(reducedRunsSentence(3n, 'flakes')).toBe('3 runs were archived without their task rows: their retries are NOT in any group above');
	expect(reducedRunsSentence(3n, 'failures')).toBe(
		'3 runs were archived without their task rows: they are grouped as run-level failures, whatever failed them'
	);
	expect(reducedRunsSentence(3n, 'cache')).toBe('3 runs were archived without their task rows: their cache results are NOT counted');
});

test('runAgainNote speaks only for a run whose archive kept no input', () => {
	expect(runAgainNote([ROWS])).toBe('');
	expect(runAgainNote([ROWS, PAYLOADS])).toBe(
		"This run's archive does not hold its input, so the form starts empty. Enter the input to run it again with."
	);
});

test('runAgainNeedsInput holds Submit while a run whose input was dropped has an empty form', () => {
	expect(runAgainNeedsInput(true, '{}')).toBe(true);
	expect(runAgainNeedsInput(true, ' { } ')).toBe(true);
	expect(runAgainNeedsInput(true, '{"n": 1}')).toBe(false);
	expect(runAgainNeedsInput(false, '{}')).toBe(false);
	// A form that does not parse is the form's own error, not this one.
	expect(runAgainNeedsInput(true, '{')).toBe(false);
});
