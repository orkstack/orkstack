import { expect, test } from 'bun:test';
import { watchRunEvents, type RunSocketState } from '../src/lib/runEvents';
import { EventType, PauseTransition } from '../src/lib/gen/orkstack/v1/run_pb';
import { Status } from '../src/lib/gen/orkstack/v1/common_pb';

// F-ui-ux-7: a run whose socket dies stops saying CONNECTING. Reconnects that
// deliver no frame are bounded, a delivered frame resets the budget, the
// backoff doubles until one arrives, and Retry resumes from the last sequence.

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
	frame(sequence: number, type = 'TASK_STARTED') {
		this.onmessage?.({ data: JSON.stringify({ runId: 'ork-1', sequence: String(sequence), type, taskId: 'a' }) });
	}
}

function watcher(opts: { fromSequence?: bigint } = {}) {
	fakeSocket.opened = [];
	(globalThis as { WebSocket?: unknown }).WebSocket = fakeSocket;
	const states: RunSocketState[] = [];
	const failures: string[] = [];
	const delays: number[] = [];
	const events: bigint[] = [];
	let pending: (() => void) | null = null;
	const stop = watchRunEvents(
		'ork-1',
		'alpha',
		(event) => events.push(event.sequence),
		(state, detail) => {
			states.push(state);
			if (state === 'failed') failures.push(detail ?? '');
		},
		{
			...opts,
			retryBaseMs: 100,
			schedule: (fn, ms) => {
				delays.push(ms);
				pending = fn;
				return 1;
			},
			cancel: () => (pending = null)
		}
	);
	return {
		states,
		failures,
		delays,
		events,
		stop,
		socket: () => fakeSocket.opened[fakeSocket.opened.length - 1],
		count: () => fakeSocket.opened.length,
		/** The reconnect timer fires. */
		elapse: () => {
			const fn = pending;
			pending = null;
			fn?.();
		}
	};
}

test('six reconnects that deliver nothing end in failed, with a reason, and stop', () => {
	const w = watcher();
	for (let i = 0; i < 7; i++) {
		w.socket().close({ code: 1006 });
		w.elapse();
	}
	expect(w.count()).toBe(7);
	expect(w.states[w.states.length - 1]).toBe('failed');
	expect(w.failures).toHaveLength(1);
	expect(w.failures[0]).toContain('could not be opened after 7 attempts (close 1006)');
	// Nothing reconnects after failed.
	w.elapse();
	expect(w.count()).toBe(7);
});

test('opening is not progress: open-then-drop also ends in failed', () => {
	const w = watcher();
	for (let i = 0; i < 7; i++) {
		w.socket().open();
		w.socket().close();
		w.elapse();
	}
	expect(w.states[w.states.length - 1]).toBe('failed');
	expect(w.failures[0]).toContain('opened and closed 7 times without delivering anything');
});

test('the backoff doubles until a frame arrives, and a frame resets the count', () => {
	const w = watcher();
	for (let i = 0; i < 4; i++) {
		w.socket().close();
		w.elapse();
	}
	expect(w.delays).toEqual([100, 200, 400, 800]);
	w.socket().open();
	w.socket().frame(1);
	w.socket().close();
	w.elapse();
	expect(w.delays[w.delays.length - 1]).toBe(100);
	// The budget is whole again: six reconnects that deliver nothing (the
	// one just made and five more) before the next close gives up.
	for (let i = 0; i < 5; i++) {
		w.socket().close();
		w.elapse();
	}
	expect(w.states.includes('failed')).toBe(false);
	w.socket().close();
	expect(w.states[w.states.length - 1]).toBe('failed');
	expect(w.events).toEqual([1n]);
});

test('a gap in the stream is delivered and the stream goes on to the run end', () => {
	const w = watcher();
	const socket = w.socket();
	socket.open();
	socket.frame(1);
	socket.frame(4, 'STREAM_GAP');
	expect(w.events).toEqual([1n, 4n]);
	expect(socket.closed).toBe(false);
	socket.frame(5, 'RUN_FAILED');
	expect(w.events).toEqual([1n, 4n, 5n]);
	// The engine closes the stream once it has sent the run's end.
	socket.close({ code: 1000, reason: 'run finished' });
	expect(w.states.at(-1)).toBe('closed');
	expect(w.delays).toEqual([]);
});

// E85: a resumed run's stream holds an ending, then RUN_RESUMED and what
// ran again, then another ending. The page reads past the first ending to
// the run's last, which the engine closes the stream after; nothing
// reconnects then.
test("a resumed run's stream is read past its first ending to its last", () => {
	const w = watcher();
	const socket = w.socket();
	socket.open();
	socket.frame(4, 'TASK_FAILED');
	socket.frame(5, 'RUN_FAILED');
	expect(socket.closed).toBe(false);
	socket.frame(6, 'RUN_RESUMED');
	socket.frame(7, 'TASK_STARTED');
	socket.frame(8, 'RUN_SUCCEEDED');
	expect(w.events).toEqual([4n, 5n, 6n, 7n, 8n]);
	socket.close({ code: 1000, reason: 'run finished' });
	expect(w.states.at(-1)).toBe('closed');
	expect(w.delays).toEqual([]);
	expect(w.failures).toEqual([]);
});

// A stream that drops after an ending and a resume, before the run's next
// end, is resumed from where it was: the run goes on.
test('a stream that drops after a resume reconnects from its last sequence', () => {
	const w = watcher();
	const socket = w.socket();
	socket.open();
	socket.frame(5, 'RUN_FAILED');
	socket.frame(6, 'RUN_RESUMED');
	socket.close({ code: 1006 });
	expect(w.delays).toEqual([100]);
	w.elapse();
	expect(w.socket().url).toContain('from_sequence=6');
});

test('a reconnect resumes from the last sequence, and dedupes', () => {
	const w = watcher();
	w.socket().frame(1);
	w.socket().frame(2);
	w.socket().close();
	w.elapse();
	expect(w.socket().url).toContain('from_sequence=2');
	expect(w.socket().url).toContain('namespace=alpha');
	w.socket().frame(2);
	w.socket().frame(3);
	expect(w.events).toEqual([1n, 2n, 3n]);
});

test('Retry starts from the sequence the stopped stream reached', () => {
	const w = watcher({ fromSequence: 41n });
	expect(w.socket().url).toContain('from_sequence=41');
	w.socket().frame(41);
	w.socket().frame(42);
	expect(w.events).toEqual([42n]);
});

test('stopping cancels a pending reconnect', () => {
	const w = watcher();
	w.socket().close();
	w.stop();
	w.elapse();
	expect(w.count()).toBe(1);
});

// E103: the bridge writes EVERY enum without its proto prefix. A RUN_PAUSED
// frame carries pauseTransition too; restoring only type and status made the
// decode throw and the frame vanish, so the page never showed Paused.
test('every enum of a frame is decoded, a pause transition included', () => {
	const seen: { type: EventType; status: Status; transition: PauseTransition }[] = [];
	fakeSocket.opened = [];
	(globalThis as { WebSocket?: unknown }).WebSocket = fakeSocket;
	watchRunEvents('ork-1', 'alpha', (e) => seen.push({ type: e.type, status: e.status, transition: e.pauseTransition }), () => {});
	const socket = fakeSocket.opened[0];
	socket.open();
	socket.onmessage?.({
		data: JSON.stringify({ runId: 'ork-1', sequence: '5', type: 'RUN_PAUSED', status: 'PAUSED', requestId: 'pause-1', pauseTransition: 'PAUSED' })
	});
	socket.onmessage?.({
		data: JSON.stringify({ runId: 'ork-1', sequence: '6', type: 'RUN_CANCELED', status: 'CANCELED', pauseTransition: 'ENDED_RUN_ENDED' })
	});
	expect(seen).toEqual([
		{ type: EventType.RUN_PAUSED, status: Status.PAUSED, transition: PauseTransition.PAUSED },
		{ type: EventType.RUN_CANCELED, status: Status.CANCELED, transition: PauseTransition.ENDED_RUN_ENDED }
	]);
});

// The bridge writes every enum short, nested ones too: a task's interruption
// notice (interruption.phase) once failed to decode and was dropped, so the
// page never showed it.
test('an interruption notice reaches the page', () => {
	const w = watcher();
	w.socket().open();
	w.socket().onmessage?.({
		data: JSON.stringify({
			runId: 'ork-1',
			sequence: '3',
			type: 'TASK_LOG',
			taskId: 'a',
			status: 'PENDING',
			message: 'interrupted: its Orker was lost',
			interruption: { reason: 'ORKER_HEARTBEAT_LOST', phase: 'RUNNING' }
		})
	});
	expect(w.events).toEqual([3n]);
});

// Only the engine's own close after an ending ends the stream: a drop after
// it (a proxy's idle timeout, a deploy) reconnects, and the engine, with
// nothing more to send, closes the new stream at once.
test('a drop after an ending reconnects; the engine closing after it ends the stream', () => {
	const w = watcher();
	const socket = w.socket();
	socket.open();
	socket.frame(5, 'RUN_FAILED');
	socket.close({ code: 1006 });
	expect(w.delays).toEqual([100]);
	w.elapse();
	expect(w.socket().url).toContain('from_sequence=5');
	w.socket().close({ code: 1000, reason: 'run finished' });
	expect(w.states.at(-1)).toBe('closed');
	expect(w.delays).toEqual([100]);
});
