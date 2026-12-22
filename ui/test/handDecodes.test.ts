import { expect, test } from 'bun:test';
import { create, toJson } from '@bufbuild/protobuf';
import { TaskLogChunkSchema } from '../src/lib/gen/orkstack/v1/run_service_pb';
import { EventType } from '../src/lib/gen/orkstack/v1/run_pb';
import { watchRunEvents, type RunSocketState } from '../src/lib/runEvents';
import { followTaskLogs, type LogDelivery, type LogSocketState } from '../src/lib/taskLogs';
import { listTree, readSource, scanTest } from './sourceTree';

// PROTO-BREAKING point 6: a response or event field added by a newer release
// must not make a page of this release drop the frame. Every hand-written
// fromJson / fromJsonString call outside gen/ passes ignoreUnknownFields, and
// both sockets decode a frame carrying a field this build does not know.

const src = new URL('../src/', import.meta.url).pathname;

/** stripComments removes // and block comments without touching strings. */
function stripComments(source: string): string {
	let out = '';
	let i = 0;
	while (i < source.length) {
		const c = source[i];
		const next = source[i + 1];
		if (c === '"' || c === "'" || c === '`') {
			const quote = c;
			out += c;
			i++;
			while (i < source.length) {
				const ch = source[i];
				out += ch;
				i++;
				if (ch === '\\') {
					if (i < source.length) out += source[i++];
					continue;
				}
				if (ch === quote) break;
			}
			continue;
		}
		if (c === '/' && next === '/') {
			while (i < source.length && source[i] !== '\n') i++;
			continue;
		}
		if (c === '/' && next === '*') {
			i += 2;
			while (i < source.length && !(source[i] === '*' && source[i + 1] === '/')) {
				if (source[i] === '\n') out += '\n';
				i++;
			}
			i += 2;
			continue;
		}
		out += c;
		i++;
	}
	return out;
}

/** balancedCall returns the text inside the parentheses opening at `open`. */
function balancedCall(source: string, open: number): { text: string; end: number } | null {
	let depth = 0;
	let i = open;
	while (i < source.length) {
		const c = source[i];
		if (c === '"' || c === "'" || c === '`') {
			const quote = c;
			i++;
			while (i < source.length) {
				if (source[i] === '\\') {
					i += 2;
					continue;
				}
				if (source[i] === quote) {
					i++;
					break;
				}
				i++;
			}
			continue;
		}
		if (c === '(') depth++;
		if (c === ')') {
			depth--;
			if (depth === 0) return { text: source.slice(open + 1, i), end: i + 1 };
		}
		i++;
	}
	return null;
}

/** topLevelArgs splits one argument list on its top-level commas. */
function topLevelArgs(text: string): string[] {
	const args: string[] = [];
	let start = 0;
	let depth = 0;
	for (let i = 0; i < text.length; i++) {
		const c = text[i];
		if (c === '"' || c === "'" || c === '`') {
			const quote = c;
			i++;
			while (i < text.length) {
				if (text[i] === '\\') {
					i += 2;
					continue;
				}
				if (text[i] === quote) break;
				i++;
			}
			continue;
		}
		if (c === '(' || c === '[' || c === '{') depth++;
		if (c === ')' || c === ']' || c === '}') depth--;
		if (c === ',' && depth === 0) {
			args.push(text.slice(start, i).trim());
			start = i + 1;
		}
	}
	args.push(text.slice(start).trim());
	return args;
}

/** handDecodeViolations lists hand-written decodes that omit ignoreUnknownFields. */
function handDecodeViolations(source: string): string[] {
	const code = stripComments(source);
	const violations: string[] = [];
	for (const match of code.matchAll(/\b(fromJson|fromJsonString)\s*(?:<[^>]*>)?\s*\(/g)) {
		const open = (match.index ?? 0) + match[0].length - 1;
		const call = balancedCall(code, open);
		if (!call) {
			violations.push(`${match[1]}( has no closing parenthesis`);
			continue;
		}
		const args = topLevelArgs(call.text);
		const options = args[2] ?? '';
		if (args.length < 3 || !/\bignoreUnknownFields\s*:\s*true\b/.test(options)) {
			violations.push(`${match[1]}(${call.text.slice(0, 80)})`);
		}
	}
	return violations;
}

scanTest('every hand-written fromJson and fromJsonString passes ignoreUnknownFields: true', () => {
	const files = listTree(src)
		.filter((path) => /\.(ts|svelte)$/.test(path) && !/(^|\/)gen\//.test(path))
		.sort();
	let calls = 0;
	const violations: string[] = [];
	for (const file of files) {
		const offenders = handDecodeViolations(readSource(src + file));
		calls += [...stripComments(readSource(src + file)).matchAll(/\b(?:fromJson|fromJsonString)\s*(?:<[^>]*>)?\s*\(/g)].length;
		for (const offender of offenders) violations.push(`src/${file}: ${offender}`);
	}
	expect(calls).toBeGreaterThanOrEqual(2);
	expect(violations).toEqual([]);
});

test('the check refuses a hand-written call without ignoreUnknownFields', () => {
	expect(handDecodeViolations('const x = fromJson(Schema, JSON.parse(text));')).toHaveLength(1);
	expect(handDecodeViolations('const x = fromJsonString(Schema, text);')).toHaveLength(1);
	expect(handDecodeViolations("const x = fromJson(Schema, JSON.parse(text), { ignoreUnknownFields: true });")).toEqual([]);
	expect(
		handDecodeViolations('const x = fromJson(Schema, JSON.parse(text), { ignoreUnknownFields: false });')
	).toHaveLength(1);
});

class fakeSocket {
	static opened: fakeSocket[] = [];
	onopen: (() => void) | null = null;
	onmessage: ((event: { data: string }) => void) | null = null;
	onerror: (() => void) | null = null;
	onclose: ((event?: { code?: number; reason?: string }) => void) | null = null;
	closed = false;
	constructor(readonly url: string) {
		fakeSocket.opened.push(this);
	}
	open() {
		this.onopen?.();
	}
	close(event?: { code?: number; reason?: string }) {
		if (this.closed) return;
		this.closed = true;
		this.onclose?.(event);
	}
}

test('a run event frame with a field this build does not know is decoded, not dropped', () => {
	fakeSocket.opened = [];
	(globalThis as { WebSocket?: unknown }).WebSocket = fakeSocket;
	const events: { type: EventType; sequence: bigint }[] = [];
	const watch = watchRunEvents(
		'ork-1',
		'alpha',
		(event) => events.push({ type: event.type, sequence: event.sequence }),
		() => {}
	);
	const socket = fakeSocket.opened[0];
	socket.open();
	socket.onmessage?.({
		data: JSON.stringify({
			runId: 'ork-1',
			sequence: '2',
			type: 'RUN_STARTED',
			aFieldFromTheNextRelease: { nested: true }
		})
	});
	expect(events).toEqual([{ type: EventType.RUN_STARTED, sequence: 2n }]);
	watch();
});

test('a task log frame with a field this build does not know is decoded, not dropped', () => {
	fakeSocket.opened = [];
	(globalThis as { WebSocket?: unknown }).WebSocket = fakeSocket;
	const deliveries: LogDelivery[] = [];
	const states: LogSocketState[] = [];
	const follow = followTaskLogs({
		runId: 'ork-1',
		taskId: 'build',
		namespace: 'alpha',
		retryBaseMs: 0,
		schedule: () => () => {},
		onState: (state) => states.push(state),
		onLines: (delivery) => deliveries.push(delivery)
	});
	const socket = fakeSocket.opened[0];
	socket.open();
	const chunk = create(TaskLogChunkSchema, {
		runId: 'ork-1',
		taskId: 'build',
		attempt: 1,
		seq: 1n,
		data: new TextEncoder().encode('hello\n'),
		last: true
	});
	const wire: Record<string, unknown> = toJson(TaskLogChunkSchema, chunk) as Record<string, unknown>;
	socket.onmessage?.({
		data: JSON.stringify({
			...wire,
			aFieldFromTheNextRelease: 'new'
		})
	});
	expect(deliveries.flatMap((delivery) => delivery.lines.map((line) => line.text))).toEqual(['hello']);
	expect(states.at(-1)).toBe('ended');
	follow();
});
