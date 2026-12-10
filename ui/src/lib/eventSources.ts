// The words of an event source (E90, events/07 §5), for Operate → Event
// sources and one source's page. A state, a reason and a receipt's reason are
// the server's: a banner shows its sentence (EventSourceStatus.message) as it
// comes, and this file composes none. What a broker or an image reported is
// shown as text, never as markup or a link.
import {
	DeliveryClass,
	EventSourceState,
	HandoverBlock,
	HandoverState,
	InstanceState,
	ReceiptOutcome,
	type EventSource,
	type EventSourceHandover,
	type EventSourceHandoverRow,
	type EventSourceStatus,
	type Receipt
} from '#lib/gen/orkstack/v1/event_source_pb.ts';
import type { BindingRef } from '#lib/gen/orkstack/v1/access_pb.ts';
import { NAMESPACE_PARAM, namespaceLabel } from '#lib/namespace.ts';
import { shellQuote } from '#lib/runDetail.ts';

export type Tone = 'ok' | 'wait' | 'fail' | 'paused' | 'plain';

const STATES: Record<Exclude<EventSourceState, EventSourceState.UNSPECIFIED>, { word: string; tone: Tone }> = {
	[EventSourceState.ACTIVE]: { word: 'Active', tone: 'ok' },
	[EventSourceState.STARTING]: { word: 'Starting', tone: 'wait' },
	[EventSourceState.WAITING]: { word: 'Waiting', tone: 'wait' },
	[EventSourceState.PAUSED]: { word: 'Paused', tone: 'paused' },
	[EventSourceState.HELD]: { word: 'Held', tone: 'wait' },
	[EventSourceState.INVALID]: { word: 'Invalid', tone: 'fail' },
	[EventSourceState.UNREACHABLE]: { word: 'Unreachable', tone: 'fail' },
	[EventSourceState.DISABLED]: { word: 'Disabled', tone: 'plain' },
	[EventSourceState.DELETING]: { word: 'Deleting', tone: 'wait' }
};

const known = <K extends number, V>(table: Partial<Record<K, V>>, key: K): V | undefined => table[key];

/** A source's state in a word; one this build does not know is named by its number. */
export function stateWord(s: EventSourceState): string {
	return known(STATES, s)?.word ?? `Unknown (${String(s)})`;
}

/** How a state is drawn; one this build does not know is never drawn as fine. */
export function stateTone(s: EventSourceState): Tone {
	return known(STATES, s)?.tone ?? 'wait';
}

/** The states a source's page puts a banner over (07 §5); ACTIVE and DISABLED say all in their pill. */
const BANNERED = new Set([
	EventSourceState.PAUSED,
	EventSourceState.STARTING,
	EventSourceState.WAITING,
	EventSourceState.HELD,
	EventSourceState.INVALID,
	EventSourceState.UNREACHABLE,
	EventSourceState.DELETING
]);

/** The banner over a source that does not run as it should: its state, and the server's code and sentence. */
export function stateBanner(status: EventSourceStatus | undefined): { word: string; tone: Tone; code: string; message: string } | null {
	if (!status || !BANNERED.has(status.state)) return null;
	return { word: stateWord(status.state), tone: stateTone(status.state), code: status.reason, message: status.message };
}

/** A broker's figure as the image reported it; -1 is one it did not report. */
export function brokerFigure(n: bigint | number): string {
	return Number(n) === -1 ? 'not reported' : Number(n).toLocaleString('en-US');
}

/** How long a broker keeps a message nobody read; 0 is an image that keeps by size only or does not know. */
export function brokerRetention(d: { seconds: bigint } | undefined): string {
	return d && d.seconds > 0n ? `${String(d.seconds)} s` : 'no time limit reported';
}

/** How many instances a source asks for; 0 on the wire is unset, which the engine runs as one. */
export function instancesWanted(source: Pick<EventSource, 'instances'>): number {
	return source.instances || 1;
}

const INSTANCE_STATES: Record<Exclude<InstanceState, InstanceState.UNSPECIFIED>, string> = {
	[InstanceState.STARTING]: 'Starting',
	[InstanceState.ACTIVE]: 'Active',
	[InstanceState.WAITING]: 'Waiting',
	[InstanceState.INVALID]: 'Invalid',
	[InstanceState.UNREACHABLE]: 'Unreachable',
	[InstanceState.STOPPING]: 'Stopping'
};

export function instanceStateWord(s: InstanceState): string {
	return known(INSTANCE_STATES, s) ?? `Unknown (${String(s)})`;
}

/** A delivery class as the DSL writes it, in words. */
export function deliveryWord(d: DeliveryClass): string {
	switch (d) {
		case DeliveryClass.AT_LEAST_ONCE:
			return 'at least once';
		case DeliveryClass.AT_MOST_ONCE:
			return 'at most once';
		default:
			return 'not declared';
	}
}

const OUTCOMES: Record<Exclude<ReceiptOutcome, ReceiptOutcome.UNSPECIFIED>, string> = {
	[ReceiptOutcome.ACCEPTED]: 'accepted',
	[ReceiptOutcome.DUPLICATE]: 'duplicate',
	[ReceiptOutcome.FILTERED]: 'filtered',
	[ReceiptOutcome.REJECTED]: 'rejected',
	[ReceiptOutcome.RELEASED]: 'released',
	[ReceiptOutcome.DEAD_LETTERED]: 'dead-lettered',
	[ReceiptOutcome.DROPPED]: 'dropped'
};

/** A receipt's outcome as orkctl spells it. */
export function receiptOutcomeWord(o: ReceiptOutcome): string {
	return known(OUTCOMES, o) ?? `unknown (${String(o)})`;
}

/**
 * The marks beside a receipt's outcome: a dead letter is expected, and
 * superseded when the server found the same message accepted later. Never
 * worked out here: Receipt.superseded is derived on read by the engine.
 */
export function receiptMarks(r: Receipt): string[] {
	const marks: string[] = [];
	if (r.outcome === ReceiptOutcome.DEAD_LETTERED) marks.push('expected');
	if (r.superseded) marks.push('superseded');
	if (r.retiredRun) marks.push('run retired');
	return marks;
}

/** The run a receipt's message started or was found to have started; '' for any other outcome. */
export function receiptRun(r: Receipt): string {
	return r.outcome === ReceiptOutcome.ACCEPTED || r.outcome === ReceiptOutcome.DUPLICATE ? r.runId : '';
}

const HANDOVER_STATES: Record<Exclude<HandoverState, HandoverState.UNSPECIFIED>, string> = {
	[HandoverState.WAITING]: 'Waiting to be handed over',
	[HandoverState.HELD]: 'Held',
	[HandoverState.BLOCKED]: 'Blocked'
};

const HANDOVER_BLOCKS: Record<Exclude<HandoverBlock, HandoverBlock.UNSPECIFIED>, string> = {
	[HandoverBlock.RAMP]: 'a ramp stands',
	[HandoverBlock.CANNOT_CARRY]: 'the current release cannot carry it',
	[HandoverBlock.TASK_FAILING]: 'its release keeps failing to run it',
	[HandoverBlock.NO_ENGINE]: 'no engine of its release is left to run it'
};

/** Why a source is still on a release no longer routed to, in words; null when it is not. */
export function handoverWords(h: EventSourceHandover | undefined): { state: string; block: string } | null {
	if (!h) return null;
	const block = h.block === HandoverBlock.UNSPECIFIED ? '' : (known(HANDOVER_BLOCKS, h.block) ?? `unknown (${String(h.block)})`);
	return { state: known(HANDOVER_STATES, h.state) ?? `Unknown (${String(h.state)})`, block };
}

/**
 * The rows a Releases reader must see: a source with a hand-over (waiting,
 * blocked, or carried), one being deleted, and one whose document is gone or
 * cannot be told. A source on a routed release that is not blocked has none
 * of these and is left out.
 */
export function heldOffRelease<R extends Pick<EventSourceHandoverRow, 'handover' | 'deleting' | 'documentMissing' | 'documentNotKnown'>>(rows: R[]): R[] {
	return rows.filter((row) => row.handover !== undefined || row.deleting || row.documentMissing || row.documentNotKnown);
}

/** One source's page. Its name is a slug, but a query value it would survive anything. */
export function eventSourceHref(namespace: string, name: string): string {
	return `/admin/event-sources/${encodeURIComponent(name)}?${new URLSearchParams({ [NAMESPACE_PARAM]: namespaceLabel(namespace) })}`;
}

/** The commands of one source, as orkctl spells them (docs/EVENT_SOURCES.md "Commands"). */
export function eventSourceCommands(s: Pick<EventSource, 'namespace' | 'name'>) {
	const base = ['orkctl', '-n', shellQuote(namespaceLabel(s.namespace)), 'event-source'];
	const line = (...args: string[]) => [...base, ...args].join(' ');
	const name = shellQuote(s.name);
	return {
		get: line('get', name),
		resume: line('resume', name),
		pause: (reason: string) => line('pause', name, '--reason', shellQuote(reason || 'REASON')),
		delete: line('delete', name),
		restart: (inPlace = false, refreshImage = false) =>
			line('restart', name, ...(inPlace ? ['--in-place'] : []), ...(refreshImage ? ['--refresh-image'] : []))
	};
}

/** The receipts table's own filter parameter on a source's page: the page's `filter` is never theirs. */
export const RECEIPT_FILTER_PARAM = 'receiptFilter';

/** What a log pane holds: the last `cap` whole lines, and the line still being written. */
export interface LogLines {
	lines: string[];
	partial: string;
	/** Lines let go of at the top, so the pane can say it shows only the last ones. */
	trimmed: number;
}

/** The longest unfinished line a pane holds; a container that never writes a newline keeps only its tail. */
export const LOG_PARTIAL_MAX = 64 * 1024;

/** appendLog adds a chunk of text to what a pane holds, splitting it into lines and keeping the last `cap`. */
export function appendLog(held: LogLines, text: string, cap: number): LogLines {
	const parts = (held.partial + text).split('\n');
	let partial = parts.pop() ?? '';
	if (partial.length > LOG_PARTIAL_MAX) partial = partial.slice(partial.length - LOG_PARTIAL_MAX);
	const lines = [...held.lines, ...parts];
	const over = Math.max(0, lines.length - cap);
	return { lines: over ? lines.slice(over) : lines, partial, trimmed: held.trimmed + over };
}

/**
 * binderBindingLine names the binding that granted the source's binder
 * run.submit when it bound the source (EventSource.binder_binding), as it
 * read when recorded: its name, role and scope, and the subject entry that
 * matched. Empty when none was recorded (an asserted binder, or none grants).
 */
export function binderBindingLine(ref: BindingRef | undefined): string {
	if (!ref?.name) return '';
	const grant = ref.role && ref.scope ? `: role ${ref.role} at ${ref.scope}` : '';
	const matching = ref.selector ? `, matching ${ref.selector}` : '';
	return `bound through binding ${ref.name}${grant}${matching}`;
}
