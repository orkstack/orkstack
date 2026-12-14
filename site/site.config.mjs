// Where the site is served and what it links to. One place, read by
// astro.config.mjs, the docs sync and the landing page.
//
// GitHub Pages serves a project site at https://<owner>.github.io/<repo>/, so
// every route carries the repository's name as its base. A custom domain is a
// change here (SITE, and BASE '/').
export const SITE = 'https://orkstack.github.io';
export const BASE = '/orkstack';
export const REPO = 'https://github.com/orkstack/orkstack';
export const BRANCH = 'main';

/** The base as a path prefix: '' at the root, '/orkstack' under a project. */
export const BASE_PATH = BASE.replace(/\/+$/, '');

/** A route under the base, always with a trailing slash. */
export function route(path = '') {
	const clean = path.replace(/^\/+|\/+$/g, '');
	return clean ? `${BASE_PATH}/${clean}/` : `${BASE_PATH}/`;
}

// ------------------------------------------------------------------ the pin
//
// The site is built against one release of orkstack: ORKSTACK_REF (a tag) and
// ORKSTACK_SHA (that tag's commit; CI checks the checkout's HEAD against it).
// With neither set the build is the `next` build: orkstack's main, every page.
// Everything below is pure, so test/pin.test.mjs and test/since.test.mjs plant
// inputs and see each refusal bite.

const TAG = /^v(\d+)\.(\d+)\.(\d+)$/;

/** [major, minor, patch] of `vX.Y.Z`, or null. Numeric, never a string compare. */
export function parseSemver(v) {
	const m = typeof v === 'string' ? TAG.exec(v) : null;
	return m ? [Number(m[1]), Number(m[2]), Number(m[3])] : null;
}

/** Negative, zero or positive: a before, equal to or after b. Throws on a non-tag. */
export function compareSemver(a, b) {
	const x = parseSemver(a);
	const y = parseSemver(b);
	if (!x || !y) throw new Error(`not a vX.Y.Z tag: ${JSON.stringify(x ? b : a)}`);
	for (let i = 0; i < 3; i++) if (x[i] !== y[i]) return x[i] < y[i] ? -1 : 1;
	return 0;
}

/**
 * The pin from the environment: { ref, sha } or null when none is set. A
 * malformed ref or sha, or a sha with no ref, fails the build.
 */
export function readPin(env = process.env) {
	const ref = env.ORKSTACK_REF || '';
	const sha = env.ORKSTACK_SHA || '';
	if (!ref && !sha) return null;
	if (!ref) throw new Error('ORKSTACK_SHA is set without ORKSTACK_REF');
	if (!parseSemver(ref)) throw new Error(`ORKSTACK_REF must be a vX.Y.Z tag, got ${JSON.stringify(ref)}`);
	if (sha && !/^[0-9a-f]{40}$/.test(sha)) throw new Error(`ORKSTACK_SHA must be 40 lowercase hex digits, got ${JSON.stringify(sha)}`);
	return { ref, sha: sha || null };
}

export const PIN = readPin();

const escapeRegExp = (s) => s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');

/**
 * Every `<repo>/blob/main/` and `<repo>/tree/main/` URL in a text becomes the
 * tag's, when a ref is given (none: the text as it is). `skip(at)` says a
 * match at that offset is inside code and stays as written. The one place the
 * rewrite is done; sync-docs applies it to rendered pages, repoUrl to every
 * link the site builds itself.
 */
export function pinLinks(text, ref, { repo = REPO, skip } = {}) {
	if (!ref) return text;
	if (!parseSemver(ref)) throw new Error(`pinLinks: ${JSON.stringify(ref)} is not a vX.Y.Z tag`);
	const re = new RegExp(`${escapeRegExp(repo)}/(blob|tree)/${escapeRegExp(BRANCH)}(?=[/#?)\\s"'<>\\]]|[.,;:](?:\\s|$)|$)`, 'g');
	return text.replace(re, (all, kind, at) => (skip?.(at) ? all : `${repo}/${kind}/${ref}`));
}

/** A repository path on GitHub: a file's blob, or a directory's tree; the pinned tag's when pinned. */
export function repoUrl(path, { dir = false, ref = PIN?.ref ?? BRANCH } = {}) {
	return `${REPO}/${dir ? 'tree' : 'blob'}/${ref}/${path.replace(/^\/+/, '')}`;
}

/**
 * Where the site's own pages are edited. SITE_REPO (https://github.com/owner/repo)
 * moves them to the site's own repository, where they sit at the root;
 * unset, they are `site/` of this one. It moves the site's links only: REPO,
 * and every link to orkstack's files, stay orkstack's.
 */
export function siteRepoFrom(env = process.env) {
	const v = env.SITE_REPO || '';
	if (!v) return { url: REPO, prefix: 'site/' };
	if (!/^https:\/\/github\.com\/[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/.test(v) || v.split('/').slice(3).some((seg) => seg === '.' || seg === '..')) {
		throw new Error(`SITE_REPO must be https://github.com/<owner>/<repo>, got ${JSON.stringify(v)}`);
	}
	return { url: v, prefix: '' };
}

export const SITE_REPO = siteRepoFrom();

/**
 * Which tree and which repository a manifest source path belongs to. The
 * manifest names sources by their path in the orkstack checkout as it is
 * today, `site/…` being the site's own tree: { side: 'site' | 'orkstack',
 * rel: the path under that side's root, repoUrl, repoPath: the path in that
 * side's repository }. A path that leaves its tree is refused.
 */
export function resolveSource(rel, { siteRepo = SITE_REPO } = {}) {
	if (typeof rel !== 'string' || rel === '' || rel.startsWith('/') || /(^|\/)\.\.(\/|$)/.test(rel) || rel.includes('\\')) {
		throw new Error(`source path ${JSON.stringify(rel)} is not a path inside a tree`);
	}
	if (rel.startsWith('site/') && rel.length > 'site/'.length) {
		const inSite = rel.slice('site/'.length);
		return { side: 'site', rel: inSite, repoUrl: siteRepo.url, repoPath: siteRepo.prefix + inSite };
	}
	return { side: 'orkstack', rel, repoUrl: REPO, repoPath: rel };
}

/** A page's edit link: the repository that holds its source, its path there. */
export function editUrl(rel, opts) {
	const s = resolveSource(rel, opts);
	return `${s.repoUrl}/edit/${BRANCH}/${s.repoPath}`;
}

/**
 * Whether a page declaring `since: vX.Y.Z` is hidden: only under a pin, and
 * only when its release is newer than the pinned one. With no pin (the `next`
 * build) every page shows.
 */
export function isHidden(since, ref) {
	// Only an absent since shows a page always: null (an empty key) and '' are refused like any non-tag.
	if (since === undefined) return false;
	if (!parseSemver(since)) throw new Error(`since must be a vX.Y.Z tag, got ${JSON.stringify(since)}`);
	if (!ref) return false;
	return compareSemver(since, ref) > 0;
}

/**
 * The manifest without the pages whose routes are hidden: no page, no alias,
 * no featured card for them, and no group left empty. The original is untouched.
 */
export function withoutHidden(manifest, hidden) {
	const drop = (pages) =>
		pages
			.filter((p) => !hidden.has(p.route))
			.map((p) => (p.pages ? { ...p, pages: drop(p.pages) } : p));
	return {
		...manifest,
		groups: manifest.groups
			.map((g) => ({ ...g, pages: drop(g.pages), ...(g.featured ? { featured: g.featured.filter((r) => !hidden.has(r)) } : {}) }))
			.filter((g) => g.pages.length > 0),
	};
}
