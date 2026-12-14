// What a run read from its archive says it lost (orkstack.v1.Run
// archive_losses). The sentences are the engine's own
// (internal/engine/archive.go, RunRowsTooLargeSentence and
// RunPayloadsTooLargeSentence); a run is read by which of them it holds, so
// the checks name the part of the sentence that says what was dropped.

/** True when the archive kept the run's outcome and not its task rows. */
export function archiveDroppedRows(losses: readonly string[]): boolean {
	return losses.some((loss) => loss.includes('task rows are larger than its archive can hold'));
}

/** True when the archive kept neither the run's input nor its output, so it cannot be run again. */
export function archiveDroppedInput(losses: readonly string[]): boolean {
	return losses.some((loss) => loss.includes('input and output are not kept either'));
}

export type ReducedReport = 'usage' | 'flakes' | 'failures' | 'cache';

const REDUCED_EFFECT: Record<ReducedReport, string> = {
	usage: 'their tasks are NOT in these numbers',
	flakes: 'their retries are NOT in any group above',
	failures: 'they are grouped as run-level failures, whatever failed them',
	cache: 'their cache results are NOT counted'
};

/**
 * reducedRunsSentence is the sentence under a stats report about the runs it
 * scanned whose archive kept no task rows, as `orkctl` prints it
 * (cmd/orkctl/stats_usage.go and its siblings). Empty when there are none.
 */
export function reducedRunsSentence(runsReduced: bigint, report: ReducedReport): string {
	if (runsReduced <= 0n) return '';
	return `${runsReduced} runs were archived without their task rows: ${REDUCED_EFFECT[report]}`;
}

/**
 * runAgainNote is what the Run again dialog says first about a run whose
 * archive kept no input: the form starts empty, and the run is started with
 * the input typed into it. Empty for any other run.
 */
export function runAgainNote(losses: readonly string[]): string {
	return archiveDroppedInput(losses)
		? "This run's archive does not hold its input, so the form starts empty. Enter the input to run it again with."
		: '';
}

/**
 * runAgainNeedsInput is true while the Run again form of a run whose archive
 * kept no input is still empty: the engine would refuse it (a form that is
 * sent, even as {}, counts as an input), so Submit waits for one.
 */
export function runAgainNeedsInput(inputDropped: boolean, inputJson: string): boolean {
	if (!inputDropped) return false;
	try {
		const value: unknown = JSON.parse(inputJson);
		return typeof value === 'object' && value !== null && !Array.isArray(value) && Object.keys(value).length === 0;
	} catch {
		return false;
	}
}
