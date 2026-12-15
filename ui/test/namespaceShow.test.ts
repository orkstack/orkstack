import { expect, test } from 'bun:test';
import { switchHref } from '../src/lib/namespace';
import { leavesNamespacePage, namespaceCrumb, namespacePageHref, namespaceShowName } from '../src/lib/namespaceList';
import { load } from '../src/routes/admin/namespaces/show/+page';

// A namespace is dotted (team_a.prod) and may end like a file (a.json). The
// namespace's own page therefore carries it in the query, never in a path
// segment (E158 Delta A, revisions 2 to 4).

const at = (path: string) => new URL(`http://ui.test${path}`);

test('the href carries the name only in the query, and round-trips', () => {
	for (const name of ['team_a.prod', 'a.json', 'ops']) {
		const href = namespacePageHref(name, '?ns=default&page=2', 'default');
		const url = at(href);
		expect(url.pathname).toBe('/admin/namespaces/show');
		expect(url.searchParams.get('name')).toBe(name);
		expect(namespaceShowName(url)).toBe(name);
		expect(url.searchParams.get('from')).toBe('?ns=default&page=2');
	}
});

test('switching on the namespace page keeps name, and only name', () => {
	const href = switchHref(at('/admin/namespaces/show?name=team_a.prod&ns=default&from=%3Fpage%3D2'), 'payments');
	const url = at(href);
	expect(url.pathname).toBe('/admin/namespaces/show');
	expect(url.searchParams.get('name')).toBe('team_a.prod');
	expect(url.searchParams.get('ns')).toBe('payments');
	expect(url.searchParams.has('from')).toBe(false);
});

test('switching elsewhere drops every query parameter but the namespace', () => {
	expect(switchHref(at('/orkflows?ns=default&filter=orkflow_name%3Ddeploy&name=x'), 'payments')).toBe('/orkflows?ns=payments');
	// `name` on another path is no business of the switch.
	expect(switchHref(at('/admin/namespaces?name=x'), 'default')).toBe('/admin/namespaces?ns=default');
});

test('the unsaved-changes guard compares the name in the query, not a path parameter', () => {
	const nav = (fromId: string, toUrl: string | null) =>
		({ from: { route: { id: fromId } }, to: toUrl ? { route: { id: fromId }, url: at(toUrl) } : null }) as unknown as Parameters<typeof leavesNamespacePage>[0];
	const show = '/admin/namespaces/show';
	// The same namespace (the picker, a refresh of ?ns=): staying.
	expect(leavesNamespacePage(nav(show, '/admin/namespaces/show?name=team_a.prod&ns=other'), 'team_a.prod')).toBe(false);
	// Another namespace's page, or leaving the document: leaving.
	expect(leavesNamespacePage(nav(show, '/admin/namespaces/show?name=other'), 'team_a.prod')).toBe(true);
	expect(leavesNamespacePage(nav(show, null), 'team_a.prod')).toBe(true);
	// Another route.
	const away = { from: { route: { id: show } }, to: { route: { id: '/runs' }, url: at('/runs?name=team_a.prod') } } as unknown as Parameters<typeof leavesNamespacePage>[0];
	expect(leavesNamespacePage(away, 'team_a.prod')).toBe(true);
});

test('the breadcrumb of the namespace page is the namespace, with its link keeping the name', () => {
	const link = (path: string) => `${path}?ns=default`;
	const crumb = namespaceCrumb('/admin/namespaces/show', new URLSearchParams('name=team_a.prod&ns=default'), link);
	expect(crumb?.label).toBe('team_a.prod');
	const href = at(crumb?.href ?? '');
	expect(href.pathname).toBe('/admin/namespaces/show');
	expect(href.searchParams.get('name')).toBe('team_a.prod');
	// The link need not carry a query already, and the name is encoded whatever it holds.
	const bare = namespaceCrumb('/admin/namespaces/show', new URLSearchParams({ name: 'a&b=c' }), (path) => path);
	expect(at(bare?.href ?? '').searchParams.get('name')).toBe('a&b=c');
	expect(namespaceCrumb('/admin/namespaces', new URLSearchParams('name=x'), link)).toBeNull();
	expect(namespaceCrumb('/admin/namespaces/show', new URLSearchParams(''), link)).toBeNull();
});

async function run(search: string) {
	const calls: string[] = [];
	const fetchFn = (async (input: RequestInfo | URL) => {
		calls.push(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url);
		throw new Error('no read may happen');
	}) as typeof fetch;
	try {
		await (load as unknown as (e: unknown) => Promise<unknown>)({ fetch: fetchFn, url: at(`/admin/namespaces/show${search}`) });
	} catch (err) {
		return { err: err as { status?: number; body?: { message?: string } }, calls };
	}
	return { err: null, calls };
}

test('a missing or empty name is refused before any read', async () => {
	for (const search of ['', '?ns=default', '?name=', '?name=&ns=default']) {
		const got = await run(search);
		expect(got.err?.status).toBe(400);
		expect(got.err?.body?.message).toContain('no namespace named');
		expect(got.calls).toEqual([]);
	}
});
