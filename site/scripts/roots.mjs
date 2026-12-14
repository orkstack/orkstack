// The two roots the site reads. SITE_DIR is the site's own tree (content,
// manifest); ORKSTACK_DIR is the orkstack checkout it is built against (docs,
// ui/src/tokens.css, README, examples, CHANGELOG). Defaults keep today's
// layout: the site is `site/` inside the checkout. An override must be an
// absolute path. The checkout is trusted content (it is pinned to a release),
// but no read follows a symlink out of it: every read is contained in its
// root and refuses a link in any component.
import { lstatSync, readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import path from 'node:path';

const here = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');

export function resolveRoots({ env = process.env, siteRoot = here } = {}) {
	const pick = (name, dflt) => {
		const v = env[name];
		if (v === undefined || v === '') return dflt;
		if (!path.isAbsolute(v)) throw new Error(`${name} must be an absolute path, got ${JSON.stringify(v)}`);
		return path.normalize(v);
	};
	const site = pick('SITE_DIR', siteRoot);
	return { siteRoot: site, orkstackRoot: pick('ORKSTACK_DIR', path.dirname(siteRoot)) };
}

/** root + rel, refusing anything that resolves outside root. */
export function containedPath(root, rel) {
	const abs = path.resolve(root, rel);
	const back = path.relative(root, abs);
	if (back === '..' || back.startsWith('..' + path.sep) || path.isAbsolute(back)) {
		throw new Error(`${rel} is outside ${root}`);
	}
	return abs;
}

/** Refuse a symlink in any component of rel under root. */
export function assertNoSymlink(root, rel) {
	const abs = containedPath(root, rel);
	const parts = path.relative(root, abs).split(path.sep).filter(Boolean);
	let cur = root;
	for (const p of parts) {
		cur = path.join(cur, p);
		if (lstatSync(cur).isSymbolicLink()) throw new Error(`${rel}: symlink at ${path.relative(root, cur)}`);
	}
	return abs;
}

/** @returns {string} the file's text, or a Buffer when enc is null */
export function readUnder(root, rel, enc = 'utf8') {
	return readFileSync(assertNoSymlink(root, rel), enc);
}

export const { siteRoot, orkstackRoot } = resolveRoots();
