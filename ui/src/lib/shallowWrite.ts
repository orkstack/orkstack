// The address bar's in-place rewrites, one at a time. SvelteKit's
// replaceState is asynchronous: it resolves the route before it writes, so two
// writes started close together can land out of order. A write built from an
// address read earlier, landing last, then undoes the other: the layout adding
// `ns` to a bare address dropped the `task` the run page had written meanwhile.
// Here each write waits for the one before it and is built from the address as
// it stands when it runs, so writers compose whatever their order.
import { replaceState } from '$app/navigation';
import { page } from '$app/state';

let chain: Promise<void> = Promise.resolve();

/**
 * shallowWrite rewrites the address bar in place with build(the current
 * address): a path and query, the current hash kept. A build that returns
 * null writes nothing, for a write the page no longer owns (the reader moved
 * to another page while it waited).
 */
export function shallowWrite(build: (current: URL) => string | null): Promise<void> {
	const next = chain.then(async () => {
		const current = new URL(location.href);
		const built = build(current);
		if (built === null) return;
		const href = built.includes('#') ? built : built + current.hash;
		if (href === current.pathname + current.search + current.hash) return;
		await replaceState(href, page.state);
	});
	chain = next.catch(() => {});
	return next;
}
