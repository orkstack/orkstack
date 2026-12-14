// A docs page written for the site cites the repository docs it summarises:
// its "## See also" links them on GitHub
// (https://github.com/orkstack/orkstack/blob/main/<path>[#heading]). This
// module finds those citations and checks that each names a file, and a
// heading of it, that exist. scripts/sync-docs.mjs runs it on every page;
// test/citations.test.mjs plants pages it must refuse.
import { readdirSync, statSync } from 'node:fs';
import path from 'node:path';
import GithubSlugger from 'github-slugger';
import YAML from 'yaml';
import { assertNoSymlink, readUnder } from './roots.mjs';

// Reads of a checkout go through roots.mjs: contained in the root, and a
// symlink in any component is refused, never followed.

/** Whether root/rel exists. A symlink in the path throws; only a missing file is false. */
export function existsUnder(root, rel) {
	try {
		assertNoSymlink(root, rel);
		return true;
	} catch (e) {
		if (e?.code === 'ENOENT') return false;
		throw e;
	}
}

/** Whether root/rel is a directory (false if missing); a symlink in the path throws. */
export function isDirUnder(root, rel) {
	return existsUnder(root, rel) && statSync(assertNoSymlink(root, rel)).isDirectory();
}

/** The entries of a directory under root, sorted by name; an entry that is a symlink throws. */
export function listUnder(root, dir) {
	const abs = assertNoSymlink(root, dir);
	return readdirSync(abs, { withFileTypes: true })
		.map((e) => {
			if (e.isSymbolicLink()) throw new Error(`${dir}/${e.name}: symlink at ${dir}/${e.name}`);
			return { name: e.name, dir: e.isDirectory() };
		})
		.sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));
}

/**
 * A site page's front matter: the YAML between a leading `---` and the next
 * `---` line. Only `since: vX.Y.Z` is read; any other key, or a block that
 * does not close, is refused, so nothing is silently dropped from a page.
 * Returns { since, body } with the block removed.
 */
export function splitFrontMatter(text, rel = 'page') {
	// An empty block (`---` then `---`) is tried first: the general pattern would run on to a later `---` line.
	const m = /^---\r?\n---[ \t]*(?:\r?\n|$)/.exec(text) ?? /^---\r?\n([\s\S]*?)\r?\n---[ \t]*(?:\r?\n|$)/.exec(text);
	if (!m) {
		if (/^---[ \t]*\r?\n/.test(text)) throw new Error(`${rel}: front matter is never closed`);
		return { since: undefined, body: text };
	}
	let data;
	try {
		data = YAML.parse(m[1] ?? '');
	} catch (e) {
		throw new Error(`${rel}: front matter is not YAML: ${e.message}`);
	}
	if (data === null) data = {};
	if (typeof data !== 'object' || Array.isArray(data)) throw new Error(`${rel}: front matter must be a mapping`);
	for (const k of Object.keys(data)) if (k !== 'since') throw new Error(`${rel}: front matter key ${JSON.stringify(k)} is not read (only since)`);
	return { since: data.since, body: text.slice(m[0].length) };
}

const FENCE_OPEN = /^\s{0,3}(`{3,}|~{3,})/;
const FENCE_CLOSE = /^\s{0,3}(`{3,}|~{3,})\s*$/;

/** Each line of a markdown text, with whether it is inside (or opens or closes) a code fence. */
function fenced(text) {
	let fence = null;
	return text.split('\n').map((line) => {
		if (fence) {
			const close = FENCE_CLOSE.exec(line);
			if (close && close[1][0] === fence[0] && close[1].length >= fence.length) fence = null;
			return { line, code: true };
		}
		const open = FENCE_OPEN.exec(line);
		if (open) {
			fence = open[1];
			return { line, code: true };
		}
		return { line, code: false };
	});
}

/** The text with every code block and code span blanked, so a URL in code is no citation. */
export function stripCode(text) {
	return fenced(text)
		.map(({ line, code }) => (code ? '' : line.replace(/(`+)[\s\S]*?\1/g, (s) => ' '.repeat(s.length))))
		.join('\n');
}

/** GitHub's slugs of a markdown text's headings, outside code fences. */
export function headingSlugs(text) {
	const slugger = new GithubSlugger();
	const out = new Set();
	for (const { line, code } of fenced(text)) {
		const m = !code && /^#{1,6}\s+(.*)$/.exec(line);
		if (!m) continue;
		const heading = m[1]
			.replace(/\s+#+\s*$/, '')
			.replace(/!?\[([^\]]*)\]\([^)]*\)/g, '$1')
			.trim();
		out.add(slugger.slug(heading));
	}
	return out;
}

/** The lines under a page's "## See also" heading (outside code), or null. */
export function seeAlso(text) {
	const lines = fenced(text);
	const at = lines.findIndex(({ line, code }) => !code && /^## See also\s*$/.test(line));
	if (at < 0) return null;
	const out = [];
	for (const { line, code } of lines.slice(at + 1)) {
		if (!code && /^#{1,2}\s/.test(line)) break;
		out.push(line);
	}
	return out.join('\n');
}

const escapeRegExp = (s) => s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');

/** The repository citations in a text, code excluded: [{ path, anchor }], raw (undecoded). */
export function citations(text, repo, branch) {
	const re = new RegExp(`${escapeRegExp(repo)}/blob/${escapeRegExp(branch)}/([^\\s)>#?]+)(?:\\?[^\\s)>#]*)?(?:#([^\\s)>]+))?`, 'g');
	return [...stripCode(text).matchAll(re)].map((m) => {
		let p = m[1];
		let anchor = m[2] ?? '';
		// Prose punctuation after a bare URL is not part of it.
		if (anchor) anchor = anchor.replace(/[.,;:]+$/, '');
		else p = p.replace(/[.,;:]+$/, '');
		return { path: p, anchor };
	});
}

const slugCache = new Map();

/**
 * Whether an anchor names a heading of a repository file: null when it does
 * (or when it cannot be checked: a non-markdown file, a #L line anchor),
 * else the problem, phrased to follow "<file>#<anchor>, ".
 */
export function checkAnchor(repoRoot, file, anchor) {
	if (!anchor) return null;
	let decoded;
	try {
		decoded = decodeURIComponent(anchor);
	} catch {
		return 'a malformed anchor';
	}
	if (/^L\d+(-L\d+)?$/.test(decoded)) return null;
	if (!file.endsWith('.md') || !existsUnder(repoRoot, file) || isDirUnder(repoRoot, file)) return null;
	const abs = path.join(repoRoot, file);
	if (!slugCache.has(abs)) slugCache.set(abs, headingSlugs(readUnder(repoRoot, file)));
	return slugCache.get(abs).has(decoded) ? null : `a heading ${file} does not have`;
}

/**
 * Checks one page's citations: it has a "## See also" that cites at least one
 * repository doc, and every citation anywhere on it names a file (and
 * heading) that exist inside the repository. Returns the problems and the
 * repository files it cites.
 */
export function checkCitations({ rel, text, repoRoot, repo, branch }) {
	const problems = [];
	const cited = new Set();
	const section = seeAlso(text);
	if (section === null) problems.push(`${rel} has no "## See also" section`);
	else if (citations(section, repo, branch).length === 0) {
		problems.push(`${rel} cites no repository doc in its See also: link the docs it summarises (${repo}/blob/${branch}/<path>#<heading>)`);
	}
	for (const c of citations(text, repo, branch)) {
		let file;
		try {
			file = decodeURIComponent(c.path).replace(/\/$/, '');
		} catch {
			problems.push(`${rel} cites ${c.path}, a malformed path`);
			continue;
		}
		const normalized = path.posix.normalize(file);
		if (normalized === '..' || normalized.startsWith('../') || path.posix.isAbsolute(normalized)) {
			problems.push(`${rel} cites ${file}, which leaves the repository`);
			continue;
		}
		let anchorProblem;
		try {
			if (!existsUnder(repoRoot, normalized)) {
				problems.push(`${rel} cites ${normalized}, which does not exist`);
				continue;
			}
			anchorProblem = checkAnchor(repoRoot, normalized, c.anchor);
		} catch (e) {
			problems.push(`${rel} cites ${normalized}, which cannot be read: ${e.message}`);
			continue;
		}
		cited.add(normalized);
		if (anchorProblem) problems.push(`${rel} cites ${normalized}#${c.anchor}, ${anchorProblem}`);
	}
	return { problems, cited };
}

/**
 * Every page's citations, and the docs no page cites. `pages` are all the
 * manifest's pages; those whose route is in `hidden` (a `since` newer than the
 * pin) are not checked, since the docs they cite may be newer than the pinned
 * checkout, but what they cite still counts as cited: a doc whose only citer
 * is hidden is no "cited by no page" failure. `readText(rel)` reads a page
 * written for the site. Returns the problems.
 */
export function checkAllCitations({ pages, hidden, readText, orkstackRoot, repo, branch, docs }) {
	const problems = [];
	const cited = new Set();
	for (const page of pages) {
		const skip = hidden.has(page.route);
		for (const part of page.parts) {
			if (!part.source) continue;
			if (!part.source.startsWith('site/content/')) {
				cited.add(part.source);
				continue;
			}
			const text = readText(part.source);
			if (skip) {
				for (const c of citations(text, repo, branch)) {
					try {
						cited.add(path.posix.normalize(decodeURIComponent(c.path).replace(/\/$/, '')));
					} catch {
						// a malformed path names no doc
					}
				}
				continue;
			}
			const { problems: found, cited: files } = checkCitations({ rel: part.source, text, repoRoot: orkstackRoot, repo, branch });
			problems.push(...found);
			for (const f of files) cited.add(f);
		}
	}
	for (const doc of uncitedDocs(cited, docs)) problems.push(`${doc} is cited by no page of the site: link it from the page that covers it`);
	return problems;
}

/** The markdown docs no page cites. */
export function uncitedDocs(cited, docs) {
	return docs.filter((d) => d.endsWith('.md') && !cited.has(d));
}

/** Markers a page still holds after replacement: a typo, or a name nothing knows. */
export function leftoverMarkers(text) {
	return [...text.matchAll(/<!--\s*(site-(?:media|diagram|generated):[^>]*?)\s*-->/g)].map((m) => m[1]);
}
