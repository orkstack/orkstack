import { expect, test } from 'bun:test';
import { shallowWrite } from '../src/lib/shallowWrite';

// The address bar, as shallowWrite reads it (location) and as the router
// writes it (replaceState): each test plays the router, with writes that land
// when the test says, and puts the page's own location back after.
type Router = (url: string, state: unknown) => Promise<void>;
type G = typeof globalThis & { __replaceState?: Router };
const g = globalThis as G;

async function withAddress(start: string, router: (set: (url: string) => void, written: string[]) => Router, run: (read: () => URL, written: string[]) => Promise<void>): Promise<void> {
	const saved = Object.getOwnPropertyDescriptor(globalThis, 'location');
	let address = new URL(start);
	const written: string[] = [];
	Object.defineProperty(globalThis, 'location', { get: () => address, configurable: true });
	g.__replaceState = router((url) => (address = new URL(url, address)), written);
	try {
		await run(() => address, written);
	} finally {
		delete g.__replaceState;
		if (saved) Object.defineProperty(globalThis, 'location', saved);
		else delete (globalThis as { location?: unknown }).location;
	}
}

const landsAtOnce = (set: (url: string) => void, written: string[]): Router => async (url) => {
	written.push(url);
	set(url);
};

const withParam = (current: URL, key: string, value: string) => {
	const u = new URL(current);
	u.searchParams.set(key, value);
	return u.pathname + u.search;
};

test('two writes started back to back land in order, the second built from the address the first left', async () => {
	let land!: () => void;
	const landed = new Promise<void>((r) => (land = r));
	let firstStarted!: () => void;
	const started = new Promise<void>((r) => (firstStarted = r));
	await withAddress(
		'http://127.0.0.1:19999/runs/ork-1',
		(set, written) => async (url) => {
			written.push(url);
			if (written.length === 1) {
				firstStarted();
				await landed; // the first write is slow
			}
			set(url);
		},
		async (read, written) => {
			const builtFrom: string[] = [];
			const first = shallowWrite((current) => {
				builtFrom.push(current.search);
				return withParam(current, 'ns', 'default');
			});
			const second = shallowWrite((current) => {
				builtFrom.push(current.search);
				return withParam(current, 'task', 'mint');
			});
			await started;
			// The second has not even read the address while the first is in flight.
			expect(builtFrom).toEqual(['']);
			land();
			await Promise.all([first, second]);
			expect(builtFrom).toEqual(['', '?ns=default']);
			expect(written).toEqual(['/runs/ork-1?ns=default', '/runs/ork-1?ns=default&task=mint']);
			expect(read().search).toBe('?ns=default&task=mint');
		}
	);
});

test('a write equal to the current address, or one its builder declines, does not call replaceState', async () => {
	await withAddress('http://127.0.0.1:19999/runs/ork-1?ns=default', landsAtOnce, async (_read, written) => {
		await shallowWrite((current) => current.pathname + current.search);
		await shallowWrite(() => null);
		expect(written).toEqual([]);
	});
});

test('a write keeps the address’s hash', async () => {
	await withAddress('http://127.0.0.1:19999/runs/ork-1#log', landsAtOnce, async (read) => {
		await shallowWrite((current) => withParam(current, 'task', 'mint'));
		expect(read().hash).toBe('#log');
		expect(read().search).toBe('?task=mint');
	});
});

test('a rejected write is answered as rejected and does not wedge the writes after it', async () => {
	await withAddress(
		'http://127.0.0.1:19999/runs/ork-1',
		(set, written) => async (url) => {
			written.push(url);
			if (url.includes('bad')) throw new Error('router not ready');
			set(url);
		},
		async (read, written) => {
			const bad = shallowWrite((current) => withParam(current, 'bad', '1'));
			const good = shallowWrite((current) => withParam(current, 'task', 'mint'));
			const refused = await bad.then(
				() => null,
				(e: unknown) => e
			);
			expect(refused instanceof Error && refused.message).toBe('router not ready');
			await good;
			expect(read().search).toBe('?task=mint');
			expect(written).toEqual(['/runs/ork-1?bad=1', '/runs/ork-1?task=mint']);
		}
	);
});
