import { expect, test } from 'bun:test';
import { create } from '@bufbuild/protobuf';
import { BindingRefSchema } from '../src/lib/gen/orkstack/v1/access_pb.ts';
import {
	DeliveryClass,
	EventSourceHandoverRowSchema,
	EventSourceHandoverSchema,
	EventSourceSchema,
	EventSourceState,
	EventSourceStatusSchema,
	HandoverBlock,
	HandoverState,
	InstanceState,
	ReceiptOutcome,
	ReceiptSchema
} from '../src/lib/gen/orkstack/v1/event_source_pb';
import {
	binderBindingLine,
	appendLog,
	LOG_PARTIAL_MAX,
	brokerFigure,
	brokerRetention,
	deliveryWord,
	eventSourceCommands,
	eventSourceHref,
	handoverWords,
	heldOffRelease,
	instanceStateWord,
	instancesWanted,
	receiptMarks,
	receiptOutcomeWord,
	receiptRun,
	stateBanner,
	stateTone,
	stateWord
} from '../src/lib/eventSources';

test('every state has its word and its tone, and one this build does not know is named, never fine', () => {
	const known = Object.values(EventSourceState).filter((s): s is EventSourceState => typeof s === 'number' && s !== EventSourceState.UNSPECIFIED);
	const words = known.map(stateWord);
	expect(new Set(words).size).toBe(known.length);
	expect(words.filter((w) => w.startsWith('Unknown'))).toEqual([]);
	expect([stateWord(EventSourceState.ACTIVE), stateTone(EventSourceState.ACTIVE)]).toEqual(['Active', 'ok']);
	expect([stateWord(EventSourceState.UNREACHABLE), stateTone(EventSourceState.UNREACHABLE)]).toEqual(['Unreachable', 'fail']);
	expect([stateWord(EventSourceState.PAUSED), stateTone(EventSourceState.PAUSED)]).toEqual(['Paused', 'paused']);
	expect([stateWord(99 as EventSourceState), stateTone(99 as EventSourceState)]).toEqual(['Unknown (99)', 'wait']);
	expect(stateTone(EventSourceState.UNSPECIFIED)).not.toBe('ok');
});

test('a state that is not running as it should has a banner with the server\'s own sentence and code', () => {
	const status = (state: EventSourceState) =>
		create(EventSourceStatusSchema, { state, reason: 'EVENT_SOURCE_ALL_REJECTED', message: 'every message an instance received in a row was rejected' });
	for (const state of [EventSourceState.PAUSED, EventSourceState.STARTING, EventSourceState.WAITING, EventSourceState.HELD, EventSourceState.INVALID, EventSourceState.UNREACHABLE, EventSourceState.DELETING]) {
		expect(stateBanner(status(state))).toEqual({
			word: stateWord(state),
			tone: stateTone(state),
			code: 'EVENT_SOURCE_ALL_REJECTED',
			message: 'every message an instance received in a row was rejected'
		});
	}
	expect(stateBanner(status(EventSourceState.ACTIVE))).toBeNull();
	expect(stateBanner(undefined)).toBeNull();
});

test('a broker figure the image did not report says so, and a zero is a zero', () => {
	expect([brokerFigure(-1n), brokerFigure(-1), brokerFigure(0n), brokerFigure(1234n), brokerFigure(7)]).toEqual(['not reported', 'not reported', '0', '1,234', '7']);
});

test('a source that names no instance count runs one, as the engine reads it', () => {
	expect([instancesWanted({ instances: 0 }), instancesWanted({ instances: 1 }), instancesWanted({ instances: 3 })]).toEqual([1, 1, 3]);
});

test('a broker that keeps messages with no time limit is never said to keep them for 0 s', () => {
	expect(brokerRetention(undefined)).toBe('no time limit reported');
	expect(brokerRetention({ seconds: 0n })).toBe('no time limit reported');
	expect(brokerRetention({ seconds: 604800n })).toBe('604800 s');
});

test('an instance state, a delivery class and a receipt outcome each have their word', () => {
	expect(instanceStateWord(InstanceState.STOPPING)).toBe('Stopping');
	expect(instanceStateWord(42 as InstanceState)).toBe('Unknown (42)');
	expect([DeliveryClass.AT_LEAST_ONCE, DeliveryClass.AT_MOST_ONCE, DeliveryClass.UNSPECIFIED].map(deliveryWord)).toEqual(['at least once', 'at most once', 'not declared']);
	const outcomes = Object.values(ReceiptOutcome).filter((o): o is ReceiptOutcome => typeof o === 'number' && o !== ReceiptOutcome.UNSPECIFIED);
	expect(outcomes.map(receiptOutcomeWord)).toEqual(['accepted', 'duplicate', 'filtered', 'rejected', 'released', 'dead-lettered', 'dropped']);
	expect(receiptOutcomeWord(9 as ReceiptOutcome)).toBe('unknown (9)');
});

test('a receipt says what the server derived of it, and never derives superseded itself', () => {
	const dead = create(ReceiptSchema, { outcome: ReceiptOutcome.DEAD_LETTERED });
	expect(receiptMarks(dead)).toEqual(['expected']);
	expect(receiptMarks(create(ReceiptSchema, { outcome: ReceiptOutcome.DEAD_LETTERED, superseded: true }))).toEqual(['expected', 'superseded']);
	// superseded on another outcome is the server's word too, shown as it comes.
	expect(receiptMarks(create(ReceiptSchema, { outcome: ReceiptOutcome.DUPLICATE, retiredRun: true }))).toEqual(['run retired']);
	expect(receiptMarks(create(ReceiptSchema, { outcome: ReceiptOutcome.ACCEPTED }))).toEqual([]);
	expect(receiptRun(create(ReceiptSchema, { outcome: ReceiptOutcome.ACCEPTED, runId: 'ork-1' }))).toBe('ork-1');
	expect(receiptRun(create(ReceiptSchema, { outcome: ReceiptOutcome.DUPLICATE, runId: 'ork-1' }))).toBe('ork-1');
	// A run named by any other outcome is not one the message started.
	expect(receiptRun(create(ReceiptSchema, { outcome: ReceiptOutcome.REJECTED, runId: 'ork-1' }))).toBe('');
});

test('a hand-over says its state and what holds it', () => {
	expect(handoverWords(undefined)).toBeNull();
	expect(handoverWords(create(EventSourceHandoverSchema, { state: HandoverState.WAITING }))).toEqual({ state: 'Waiting to be handed over', block: '' });
	expect(handoverWords(create(EventSourceHandoverSchema, { state: HandoverState.HELD, block: HandoverBlock.RAMP }))).toEqual({ state: 'Held', block: 'a ramp stands' });
	expect(handoverWords(create(EventSourceHandoverSchema, { state: HandoverState.BLOCKED, block: HandoverBlock.CANNOT_CARRY }))).toEqual({
		state: 'Blocked',
		block: 'the current release cannot carry it'
	});
	expect(handoverWords(create(EventSourceHandoverSchema, { state: HandoverState.BLOCKED, block: HandoverBlock.TASK_FAILING }))?.block).toBe('its release keeps failing to run it');
	expect(handoverWords(create(EventSourceHandoverSchema, { state: HandoverState.BLOCKED, block: HandoverBlock.NO_ENGINE }))?.block).toBe('no engine of its release is left to run it');
	expect(handoverWords(create(EventSourceHandoverSchema, { state: 9 as HandoverState, block: 9 as HandoverBlock }))).toEqual({ state: 'Unknown (9)', block: 'unknown (9)' });
});

test('a source\'s address and its commands carry its namespace and its name, quoted', () => {
	expect(eventSourceHref('payments', 'order-created')).toBe('/admin/event-sources/order-created?ns=payments');
	const source = create(EventSourceSchema, { namespace: 'payments', name: 'orders', id: 'evs-1' });
	const commands = eventSourceCommands(source);
	expect(commands.get).toBe('orkctl -n payments event-source get orders');
	expect(commands.resume).toBe('orkctl -n payments event-source resume orders');
	expect(commands.pause("it's late")).toBe(`orkctl -n payments event-source pause orders --reason 'it'"'"'s late'`);
	expect(commands.delete).toBe('orkctl -n payments event-source delete orders');
	expect([commands.restart(), commands.restart(true, true)]).toEqual([
		'orkctl -n payments event-source restart orders',
		'orkctl -n payments event-source restart orders --in-place --refresh-image'
	]);
	expect(eventSourceCommands(create(EventSourceSchema, { name: 'orders' })).get).toBe('orkctl -n default event-source get orders');
});

test('a log pane keeps whole lines, the one still being written, and only the last ones', () => {
	let held = { lines: [] as string[], partial: '', trimmed: 0 };
	held = appendLog(held, 'one\ntw', 3);
	expect(held).toEqual({ lines: ['one'], partial: 'tw', trimmed: 0 });
	held = appendLog(held, 'o\nthree\nfour\nfive\n', 3);
	expect(held).toEqual({ lines: ['three', 'four', 'five'], partial: '', trimmed: 2 });
	expect(appendLog(held, '', 3)).toEqual(held);
});

test('a line that never ends keeps only its tail', () => {
	const long = 'a'.repeat(LOG_PARTIAL_MAX) + 'tail';
	const held = appendLog({ lines: [], partial: '', trimmed: 0 }, long, 3);
	expect(held.partial.length).toBe(LOG_PARTIAL_MAX);
	expect(held.partial.endsWith('tail')).toBe(true);
	expect(held.lines).toEqual([]);
});

test('Releases lists a source only when something holds it off the current release', () => {
	const row = (fields: Parameters<typeof create<typeof EventSourceHandoverRowSchema>>[1]) => create(EventSourceHandoverRowSchema, { name: 'x', ...fields });
	const rows = [
		row({ id: 'routed' }),
		row({ id: 'waiting', handover: create(EventSourceHandoverSchema, { state: HandoverState.WAITING }) }),
		row({ id: 'deleting', deleting: true }),
		row({ id: 'missing', documentMissing: true }),
		row({ id: 'unknown', documentNotKnown: true })
	];
	expect(heldOffRelease(rows).map((r) => r.id)).toEqual(['waiting', 'deleting', 'missing', 'unknown']);
});

// The binding that let the binder bind (EventSource.binder_binding): named
// beside "Bound by" as it read when recorded, and nothing when none was.
test('binderBindingLine names the binding, its role, scope and the subject entry that matched', () => {
	expect(binderBindingLine(undefined)).toBe('');
	expect(binderBindingLine(create(BindingRefSchema, {}))).toBe('');
	expect(binderBindingLine(create(BindingRefSchema, { name: 'payments-submit', selector: 'user:alice@example.test', role: 'submitter', scope: 'namespace:payments' }))).toBe(
		'bound through binding payments-submit: role submitter at namespace:payments, matching user:alice@example.test'
	);
	expect(binderBindingLine(create(BindingRefSchema, { name: 'ops', role: 'admin', scope: 'deployment' }))).toBe('bound through binding ops: role admin at deployment');
	expect(binderBindingLine(create(BindingRefSchema, { name: 'ops' }))).toBe('bound through binding ops');
});
