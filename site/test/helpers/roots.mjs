// Shared by the twins: reads under the two roots, symlink-refusing, plus the
// tracked-file listing (`git ls-files`, so ported or generated pages are not
// read). A twin whose input is missing fails; it never skips.
import { execFileSync } from 'node:child_process';
import { siteRoot, orkstackRoot, readUnder } from '../../scripts/roots.mjs';

export { siteRoot, orkstackRoot };
export const ork = (rel) => readUnder(orkstackRoot, rel);
export const site = (rel) => readUnder(siteRoot, rel);

/** Files git would tree under root (tracked, or untracked and not ignored) (optionally under a pathspec), as repo-relative paths. */
export function tracked(root, ...pathspec) {
	const out = execFileSync('git', ['-C', root, 'ls-files', '-z', '--cached', '--others', '--exclude-standard', '--', ...pathspec], { encoding: 'utf8' });
	return out.split('\0').filter(Boolean);
}
