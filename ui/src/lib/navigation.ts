// The app's map: every page a person navigates to, which of the two modes it
// belongs to, and the words each place is called by. One list, read by the
// top bar, the Operate strip, the menu drawer, the command palette and the
// title block, so a page renamed here is renamed everywhere at once.
//
// Two modes, because the people who use this app arrive with two jobs:
//   Build   — author and create Orkflows, see what is running and why it
//             ended: the dashboard, Runs and Orkflows (whose page creates one);
//   Operate — run the deployment: every page under /admin.

import type { IconName } from './icons';

export type Mode = 'build' | 'operate';

export interface NavPage {
	/** Stable id: the sidebar's `nav-{id}` / `admin-tab-{id}` and the palette's command id. */
	id: string;
	href: string;
	/** What the link says. */
	label: string;
	/** What the palette's "Go to …" command and the title block call it. */
	title: string;
	mode: Mode;
	/** The sidebar's glyph (#lib/icons.ts). */
	icon: IconName;
}

/** Build: the dashboard, the two daily surfaces, and Create Orkflow (a page of Orkflows). */
export const BUILD_PAGES: readonly NavPage[] = [
	{ id: 'overview', href: '/', label: 'Overview', title: 'Overview', mode: 'build', icon: 'home' },
	{ id: 'runs', href: '/runs', label: 'Runs', title: 'Runs', mode: 'build', icon: 'runs' },
	{ id: 'orkflows', href: '/orkflows', label: 'Orkflows', title: 'Orkflows', mode: 'build', icon: 'flow' },
	// A page of Orkflows, reached from its Create Orkflow button: listed after
	// Orkflows, which owns its path, so the sidebar marks Orkflows on it. Jump
	// offers it; the sidebar does not draw it.
	{ id: 'create-orkflow', href: '/orkflows/+new', label: 'Create Orkflow', title: 'Create Orkflow', mode: 'build', icon: 'apply' }
];

/** Operate: the deployment's own pages, in the order the sidebar shows them. */
export const OPERATE_PAGES: readonly NavPage[] = [
	{ id: 'overview', href: '/admin', label: 'Overview', title: 'Operate overview', mode: 'operate', icon: 'home' },
	{ id: 'pools', href: '/admin/pools', label: 'Pools', title: 'Pools', mode: 'operate', icon: 'pool' },
	{ id: 'activities', href: '/admin/activities', label: 'Activities', title: 'Activities', mode: 'operate', icon: 'act' },
	{ id: 'namespaces', href: '/admin/namespaces', label: 'Namespaces', title: 'Namespaces', mode: 'operate', icon: 'ns' },
	{ id: 'releases', href: '/admin/releases', label: 'Releases', title: 'Releases', mode: 'operate', icon: 'rel' },
	{ id: 'webhooks', href: '/admin/webhooks', label: 'Webhooks', title: 'Webhooks', mode: 'operate', icon: 'hook' },
	{ id: 'automation', href: '/admin/automation', label: 'Automation', title: 'Automation', mode: 'operate', icon: 'doc' },
	{ id: 'retention', href: '/admin/retention', label: 'Retention', title: 'Retention', mode: 'operate', icon: 'clock' },
	{ id: 'usage', href: '/admin/usage', label: 'Usage', title: 'Usage', mode: 'operate', icon: 'usage' },
	{ id: 'cache', href: '/admin/cache', label: 'Cache', title: 'Cache', mode: 'operate', icon: 'cache' },
	{ id: 'event-sources', href: '/admin/event-sources', label: 'Event sources', title: 'Event sources', mode: 'operate', icon: 'events' },
	{ id: 'concurrency', href: '/admin/concurrency', label: 'Concurrency', title: 'Concurrency', mode: 'operate', icon: 'hourglass' },
	{ id: 'image-policy', href: '/admin/image-policy', label: 'Image policy', title: 'Image policy', mode: 'operate', icon: 'shield' },
	{ id: 'audit', href: '/admin/audit', label: 'Audit', title: 'Audit', mode: 'operate', icon: 'audit' },
	// Who may do what: its own screens are tabs under it (/admin/access/…).
	{ id: 'access', href: '/admin/access', label: 'Access', title: 'Access', mode: 'operate', icon: 'shield' },
	// The task identity issuer and its signing keys (docs/TASK_IDENTITY.md).
	{ id: 'identity', href: '/admin/identity', label: 'Identity', title: 'Identity', mode: 'operate', icon: 'key' }
];

/** Access's screens, one tab each, in the order its tab bar shows them; the
 * breadcrumb calls each by its label. */
export const ACCESS_TABS: readonly { href: string; label: string }[] = [
	{ href: '/admin/access', label: 'Bindings' },
	{ href: '/admin/access/roles', label: 'Roles' },
	{ href: '/admin/access/service-accounts', label: 'Service accounts' },
	{ href: '/admin/access/principals', label: 'People' },
	{ href: '/admin/access/explain', label: 'Explain' },
	{ href: '/admin/access/history', label: 'History' }
];

/** The mode a path belongs to: everything under /admin is Operate. */
export function modeOf(pathname: string): Mode {
	return pathname === '/admin' || pathname.startsWith('/admin/') ? 'operate' : 'build';
}

// `/` and `/admin` are prefixes of every page in their mode, so they match
// only exactly; every other page also owns everything under it.
function owns(page: NavPage, pathname: string): boolean {
	if (page.href === '/' || page.href === '/admin') return pathname === page.href;
	return pathname === page.href || pathname.startsWith(page.href + '/');
}

/** The Build page a path is on, if any (`/runs/ork-…` is on Runs). */
export function buildPageOf(pathname: string): NavPage | undefined {
	return modeOf(pathname) === 'build' ? BUILD_PAGES.find((p) => owns(p, pathname)) : undefined;
}

/** The Operate page a path is on, if any. */
export function operatePageOf(pathname: string): NavPage | undefined {
	return modeOf(pathname) === 'operate' ? OPERATE_PAGES.find((p) => owns(p, pathname)) : undefined;
}

/** The page a path is on, in either mode. */
export function pageOf(pathname: string): NavPage | undefined {
	return buildPageOf(pathname) ?? operatePageOf(pathname);
}
