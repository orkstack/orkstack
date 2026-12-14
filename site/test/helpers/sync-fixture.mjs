// A planted pair of trees for running scripts/sync-docs.mjs for real: a small
// orkstack checkout (the real tokens, icons, tooltip, favicons, DEPLOY.md and
// config.go, copied; a few docs of its own) and a small site (a manifest and
// content), both in a temp directory, so a test sees what the sync does with
// a pin, a `since:`, a symlink or a missing citation. Nothing under the real
// tree is written.
import { spawnSync } from 'node:child_process';
import { cpSync, mkdirSync, mkdtempSync, readFileSync, writeFileSync, existsSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const siteHere = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..', '..');
const realOrk = path.dirname(siteHere);
export const syncScript = path.join(siteHere, 'scripts', 'sync-docs.mjs');

export const BLOB = 'https://github.com/orkstack/orkstack/blob/main';
export const TREE = 'https://github.com/orkstack/orkstack/tree/main';

const put = (root, rel, text) => {
	mkdirSync(path.dirname(path.join(root, rel)), { recursive: true });
	writeFileSync(path.join(root, rel), text);
};

/** A page whose See also cites `cites` (docs paths). */
export const page = (title, body, cites = ['docs/DEPLOY.md'], front = '') =>
	`${front}# ${title}\n\n${body}\n\n## See also\n\n${cites.map((c) => `- [${c}](${BLOB}/${c})`).join('\n')}\n`;

/**
 * options.content: { 'a.md': text }, options.pages: manifest pages (route,
 * title, description, parts, since?), options.docs: { 'NAME.md': text }.
 */
export function plant({ content, pages, docs = {}, featured } = {}) {
	const ork = mkdtempSync(path.join(tmpdir(), 'sync-ork-'));
	const site = mkdtempSync(path.join(tmpdir(), 'sync-site-'));
	for (const rel of [
		'ui/src/tokens.css',
		'ui/src/lib/icons.ts',
		'ui/src/lib/tooltip.ts',
		'ui/static/favicon-light.svg',
		'ui/static/favicon-dark.svg',
		'docs/DEPLOY.md',
		'internal/config/config.go',
	]) {
		mkdirSync(path.dirname(path.join(ork, rel)), { recursive: true });
		cpSync(path.join(realOrk, rel), path.join(ork, rel));
	}
	for (const [name, text] of Object.entries(docs)) put(ork, `docs/${name}`, text);
	put(site, 'content/configuration/accepts.yaml', '{}\n');
	for (const [name, text] of Object.entries(content)) put(site, `content/${name}`, text);
	const manifest = {
		groups: [
			{
				label: 'G',
				description: 'A group.',
				featured: featured ?? pages.slice(0, 3).map((p) => p.route),
				pages: pages.map((p) => ({ parts: [{ source: `site/content/${p.file}` }], ...p, file: undefined })),
			},
		],
	};
	put(site, 'docs.manifest.json', JSON.stringify(manifest, null, '\t'));
	return { ork, site };
}

export function sync({ ork, site }, env = {}) {
	const clean = { ...process.env };
	for (const k of ['ORKSTACK_REF', 'ORKSTACK_SHA', 'SITE_REPO', 'ORKSTACK_DIR', 'SITE_DIR']) delete clean[k];
	const r = spawnSync(process.execPath, [syncScript], {
		env: { ...clean, ORKSTACK_DIR: ork, SITE_DIR: site, ...env },
		encoding: 'utf8',
	});
	const out = (route) => {
		const f = path.join(site, 'src', 'content', 'docs', route === 'docs' ? 'docs/index.md' : `${route}.md`);
		return existsSync(f) ? readFileSync(f, 'utf8') : null;
	};
	return { status: r.status, stdout: r.stdout, stderr: r.stderr, out };
}

/** Three pages a, b, c in one group, each citing DEPLOY.md; `extra` replaces content/pages by name. */
export function basic({ b = {}, docs = {}, a } = {}) {
	return plant({
		docs: { 'GUIDE.md': '# Guide\n\n## Part\n', ...docs },
		content: {
			'a.md': a ?? page('Page A', `See [the guide](${BLOB}/docs/GUIDE.md#part) and [a dir](${TREE}/docs).\n\nBare ${BLOB}/docs/GUIDE.md here.\n\n\`\`\`bash\n# an example: ${BLOB}/docs/GUIDE.md\n\`\`\`\n\nInline \`${BLOB}/docs/GUIDE.md\` code.\n`, ['docs/DEPLOY.md', 'docs/GUIDE.md']),
			'b.md': b.text ?? page('Page B', 'Newer.', ['docs/DEPLOY.md'], b.front ?? ''),
			'c.md': page('Page C', 'Plain.'),
			'home.md': page('Home', '<!-- site-generated: find-your-way -->'),
		},
		featured: ['docs/a', 'docs/b', 'docs/c'],
		pages: [
			{ route: 'docs', title: 'Home', description: 'h', file: 'home.md' },
			{ route: 'docs/a', title: 'Page A', description: 'a', file: 'a.md' },
			{ route: 'docs/b', title: 'Page B', description: 'b', file: 'b.md', ...(b.manifest ?? {}) },
			{ route: 'docs/c', title: 'Page C', description: 'c', file: 'c.md' },
		],
	});
}
