import { fromJson } from '@bufbuild/protobuf';
import { EventSchema, type Event } from './gen/orkstack/v1/run_pb';
import { withProtoEnumNames } from './protoEnumNames';
import { isTerminalEventType } from './status';
import { describeClose } from './taskLogs';
import { wsBaseUrl } from './ws';

// 'failed' is TERMINAL: the stream stopped reconnecting, and the detail says why.
export type RunSocketState = 'connecting' | 'open' | 'closed' | 'error' | 'failed';

export interface WatchRunEventsOptions {
	/**
	 * Resume after this sequence rather than replaying from 0: what Retry
	 * passes after a stream stopped, so the events already applied are not
	 * delivered twice.
	 */
	fromSequence?: bigint;
	/**
	 * maxRetries bounds the reconnects that deliver NO frame — taskLogs.ts'
	 * rule, for its reason: a socket the server will never serve (the engine
	 * down, the origin refused, the run gone) closes exactly like a network
	 * blip, and an unbounded loop shows CONNECTING for ever without saying
	 * what is wrong. A delivered frame resets it; an open does not, because a
	 * server that accepts and then drops is as unusable as one that refuses.
	 */
	maxRetries?: number;
	/** The first reconnect delay; each one after doubles it, up to 8 s. */
	retryBaseMs?: number;
	/** The reconnect timer, a seam for tests. */
	schedule?: (fn: () => void, ms: number) => unknown;
	cancel?: (handle: unknown) => void;
}

// watchRunEvents subscribes to the engine's WebSocket bridge for a run. It
// replays the backlog (from_sequence=0, or opts.fromSequence), delivers every
// event in order, dedupes by sequence, and reconnects with a resume cursor
// until the engine closes the stream after the run's end — or until maxRetries
// reconnects in a row delivered nothing, when it stops for good with state
// 'failed' and a reason naming what the browser could tell. Returns an
// unsubscribe function.
//
// A terminal event is not where the stream ends: a resumed run's stream goes
// on past an ending (RUN_RESUMED, then what ran again, then another ending).
// The engine sends the whole of it and closes the stream after the last, with
// a normal closure; the client stops once the stream closes so with an ending
// as the last thing it delivered. Any other close reconnects: the engine, with
// nothing more to send, closes the new stream at once.
//
// namespace is where the run is addressed. It travels as a query parameter
// because the path is the run's address and a socket has no request body; the
// bridge answers 404 for a run of another namespace, on the same rule as the
// RPC, and an empty value means the default namespace.
export function watchRunEvents(
	runId: string,
	namespace: string,
	onEvent: (event: Event) => void,
	onState?: (state: RunSocketState, detail?: string) => void,
	opts: WatchRunEventsOptions = {}
): () => void {
	const maxRetries = opts.maxRetries ?? 6;
	const retryBase = opts.retryBaseMs ?? 1000;
	const schedule = opts.schedule ?? ((fn, ms) => setTimeout(fn, ms));
	const cancel = opts.cancel ?? ((handle) => clearTimeout(handle as ReturnType<typeof setTimeout>));
	let stopped = false;
	let socket: WebSocket | null = null;
	let reconnect: unknown = undefined;
	let lastSequence = opts.fromSequence ?? 0n;
	// CONSECUTIVE connections that delivered no frame.
	let retries = 0;
	let everOpened = false;
	// ended: the last event delivered was an ending, so a close is the stream's
	// end rather than a drop.
	let ended = false;
	let lastClose = 'the connection dropped';

	const setState = (s: RunSocketState, detail?: string) => onState?.(s, detail);

	const failureReason = (): string => {
		const attempts = retries + 1;
		return everOpened
			? `the event stream opened and closed ${attempts} times without delivering anything (${lastClose})`
			: `the event stream could not be opened after ${attempts} attempts (${lastClose}); the engine may be ` +
					`unreachable, or refusing this page's origin (ORK_WS_ALLOWED_ORIGINS)`;
	};

	const connect = () => {
		if (stopped) return;
		setState('connecting');
		const query = new URLSearchParams({ from_sequence: lastSequence.toString() });
		if (namespace) query.set('namespace', namespace);
		const url = `${wsBaseUrl()}/ws/runs/${encodeURIComponent(runId)}?${query.toString()}`;
		socket = new WebSocket(url);

		socket.onopen = () => {
			everOpened = true;
			setState('open');
		};

		socket.onmessage = (msg) => {
			let event: Event;
			try {
				event = fromJson(
					EventSchema,
					withProtoEnumNames(JSON.parse(String(msg.data)), EventSchema),
					{ ignoreUnknownFields: true }
				);
			} catch (err) {
				// A frame the client cannot read is skipped, never silently:
				// the page would otherwise miss a transition with no trace.
				console.error('run event stream: an undecodable frame was skipped', err);
				return;
			}
			// A frame is progress: this connection is serving.
			retries = 0;
			if (event.sequence <= lastSequence) return; // dedupe on resume
			lastSequence = event.sequence;
			ended = isTerminalEventType(event.type);
			onEvent(event);
		};

		socket.onerror = () => setState('error');

		socket.onclose = (event?: { code?: number; reason?: string }) => {
			socket = null;
			if (stopped) return;
			if (ended && event?.code === 1000) {
				// The engine closed the stream after the run's end.
				stopped = true;
				setState('closed');
				return;
			}
			lastClose = describeClose(event);
			if (retries >= maxRetries) {
				// TERMINAL, and it says why: nothing reconnects after this.
				stopped = true;
				setState('failed', failureReason());
				return;
			}
			setState('closed');
			// Resume from the last delivered sequence with a bounded backoff.
			const delay = Math.min(retryBase * 2 ** retries, 8000);
			retries += 1;
			reconnect = schedule(connect, delay);
		};
	};

	connect();

	return () => {
		stopped = true;
		if (reconnect !== undefined) cancel(reconnect);
		socket?.close();
		socket = null;
	};
}
