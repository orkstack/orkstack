// Admin → Namespaces is a cursor-paged list like Runs and Orkflows
// (browsing.ts), filtered by the one structured list filter
// (lib/listFilter.ts; docs/UI_CLI_PARITY.md "Filtering lists"). These are its
// pure pieces.
import { listHref } from './browsing';
import { leavesRoute } from './dirtyGuard';
import { FilterOperator, filterOf } from './listFilter';
import { NAMESPACE_SHOW_PATH } from './namespace';

/**
 * Where the page goes after a create: the filter `name=<created>` on a first
 * page, so its row is on screen whichever page it would sort onto. The
 * namespace selection and page size are kept.
 */
export function createdNamespaceHref(coordinates: Record<string, string>, name: string): string {
	return listHref('/admin/namespaces', { ...coordinates, cursor: '', page: '' }, {
		filter: [filterOf('name', FilterOperator.EQUALS, [name])]
	});
}

/**
 * Which empty-state sentence, if any, belongs above the list.
 *
 * - `no-match`: filters are applied and nothing matched them.
 * - `past-end`: an unfiltered page with nothing on it — its rows were deleted
 *   after the cursor that reached it was issued.
 * - `only-default`: the whole registry is `default`, the first-run sentence.
 */
export function namespacesEmptyState(view: { filtered: boolean; page: number; count: number; hasNext: boolean }): 'no-match' | 'past-end' | 'only-default' | null {
	if (view.count === 0) return view.filtered ? 'no-match' : 'past-end';
	if (!view.filtered && view.page === 1 && !view.hasNext && view.count <= 1) return 'only-default';
	return null;
}

/** The namespace a page address names, or '' when it names none. */
export function namespaceShowName(url: { searchParams: { get(name: string): string | null } }): string {
	return url.searchParams.get('name') ?? '';
}

/**
 * A namespace's own page, carrying the list's address (paging, filters) in
 * `from`, so leaving it lands where the reader was. A namespace may be dotted
 * (`team_a.prod`) or end like a file (`a.json`), so it is a query value and
 * never a path segment.
 */
export function namespacePageHref(name: string, listSearch: string, namespace: string): string {
	const params = new URLSearchParams({ name, ns: namespace || 'default' });
	if (listSearch) params.set('from', listSearch);
	return `${NAMESPACE_SHOW_PATH}?${params.toString()}`;
}

/**
 * True when a navigation takes the reader off the namespace page they are on:
 * another route, the document, or another namespace's `?name=`. The picker
 * and a refresh of `?ns=` keep the name and are staying.
 */
export function leavesNamespacePage(navigation: Parameters<typeof leavesRoute>[0], current: string): boolean {
	return leavesRoute(navigation) || (navigation.to ? namespaceShowName(navigation.to.url) !== current : true);
}

/** The breadcrumb that replaces the page's `show` segment: the namespace, its link keeping `name`. */
export function namespaceCrumb(pathname: string, search: { get(name: string): string | null }, link: (path: string) => string): { label: string; href: string } | null {
	if (pathname !== NAMESPACE_SHOW_PATH) return null;
	const name = namespaceShowName({ searchParams: search });
	if (!name) return null;
	const href = new URL(link(NAMESPACE_SHOW_PATH), 'http://x.invalid');
	href.searchParams.set('name', name);
	return { label: name, href: href.pathname + href.search };
}

/** Where a namespace's page returns to: the list it came from, else this namespace's row. */
export function namespaceReturnHref(url: { searchParams: { get(name: string): string | null } }, name: string, namespace: string): string {
	const from = url.searchParams.get('from') ?? '';
	// Only a query of the list itself: `from` is in an address anyone can write.
	if (from.startsWith('?')) return `/admin/namespaces${from}`;
	return createdNamespaceHref({ ns: namespace }, name);
}
