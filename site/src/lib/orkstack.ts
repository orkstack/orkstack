// Reads of the orkstack checkout the site is built against (ORKSTACK_DIR; the
// parent of site/ by default), for the landing page. Contained in the
// checkout, and a symlink is refused (scripts/roots.mjs).
//
// Astro bundles this module, so its own location says nothing: the build runs
// from the site's root, and SITE_DIR names it otherwise.
import { resolveRoots, readUnder } from '../../scripts/roots.mjs';

const roots = resolveRoots({ siteRoot: process.cwd() });

/** A file of the checkout, as text. */
export function readOrkstack(rel: string): string {
	try {
		// roots.mjs's default encoding is utf8; its inferred type is wider.
		return String(readUnder(roots.orkstackRoot, rel));
	} catch (e) {
		if ((e as NodeJS.ErrnoException)?.code === 'ENOENT') {
			throw new Error(`${rel} not found in ${roots.orkstackRoot}: build the site from its own directory, or set ORKSTACK_DIR to the orkstack checkout`);
		}
		throw e;
	}
}
