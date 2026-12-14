// Twin of internal/docscheck/quickstart_test.go: the README's "Quickstart"
// block is the one list of commands; every other page that walks a new user
// through it runs the same commands in the same order, and the commands match
// what the repository has. Read by the site repository's tests.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { ork, site, tracked, siteRoot, orkstackRoot } from './helpers/roots.mjs';

const quickstartClone = 'git clone -b main https://github.com/orkstack/orkstack.git && cd orkstack';
// Pages that walk a new user through the README's commands: [reader, path].
const quickstartPages = [
	['docs/GETTING_STARTED.md', () => ork('docs/GETTING_STARTED.md')],
	['site/content/tutorials/first-orkflow.md', () => site('content/tutorials/first-orkflow.md')],
];
const bashFenceOpen = /^```(?:bash|sh|shell)\s*$/;

/** The body lines of every top-level bash fence of a markdown document. */
export function bashFences(doc) {
	const out = [];
	const lines = doc.split('\n');
	for (let i = 0; i < lines.length; i++) {
		if (!bashFenceOpen.test(lines[i])) continue;
		const body = [];
		for (i++; i < lines.length && lines[i] !== '```'; i++) body.push(lines[i]);
		out.push(body);
	}
	return out;
}

/** The lines of the one bash block of the README's Quickstart: [lines, problem]. */
export function readmeQuickstart(readme) {
	const marker = '\n## Quickstart\n';
	const at = ('\n' + readme).indexOf(marker);
	if (at < 0) return [null, 'README.md has no "## Quickstart" section'];
	let section = ('\n' + readme).slice(at + marker.length);
	const end = section.indexOf('\n## ');
	if (end >= 0) section = section.slice(0, end);
	const fences = bashFences(section);
	if (fences.length !== 1) {
		return [null, `README.md's Quickstart has ${fences.length} bash blocks, want exactly one: the one the smoke runs`];
	}
	// The smoke's awk and the landing page's reader match the fence exactly.
	if (!section.includes('\n```bash\n')) {
		return [null, "README.md's Quickstart block does not open with exactly ```bash, which the smoke and the landing page read"];
	}
	return [fences[0], ''];
}

/** The index of the # that starts a shell comment on line, or -1. */
export function commentStart(line) {
	let quote = '';
	for (let i = 0; i < line.length; i++) {
		const r = line[i];
		if (quote !== '') {
			if (r === quote) quote = '';
		} else if (r === "'" || r === '"') {
			quote = r;
		} else if (r === '#' && (i === 0 || line[i - 1] === ' ' || line[i - 1] === '\t')) {
			return i;
		}
	}
	return -1;
}

/** The commands shell lines run: `a && b` is two, comments and blanks none. */
export function commandsOf(lines) {
	const out = [];
	for (let line of lines) {
		const at = commentStart(line);
		if (at >= 0) line = line.slice(0, at);
		for (let cmd of line.split(' && ')) {
			cmd = cmd.trim();
			if (cmd !== '') out.push(cmd);
		}
	}
	return out;
}

/** The first of want that got does not run after the ones before it, or "". */
export function missingInOrder(want, got) {
	let at = 0;
	for (const cmd of want) {
		const i = got.slice(at).indexOf(cmd);
		if (i < 0) return cmd;
		at += i + 1;
	}
	return '';
}

function readmeBlock() {
	const [block, problem] = readmeQuickstart(ork('README.md'));
	assert.equal(problem, '', problem);
	assert.ok(block.length > 0, 'README.md Quickstart block is empty');
	return block;
}

test('the README is the one list of commands', () => {
	const block = readmeBlock();
	assert.equal(block[0], quickstartClone, `README.md's Quickstart starts with ${JSON.stringify(block[0])}: the smoke runs it on a clone of the tree by replacing its URL`);
	// The landing page shows each line as a command with a note: no blank line, no comment.
	for (const line of block) {
		assert.ok(line.trim() !== '' && commentStart(line) < 0, `README.md's Quickstart line ${JSON.stringify(line)} is blank or carries a comment; each line is one command the landing page shows`);
	}
	const cmds = commandsOf(block);
	assert.ok(cmds.includes('docker compose up --build -d --wait'), `README.md's Quickstart does not run \`docker compose up --build -d --wait\`: ${JSON.stringify(cmds)}`);
	// orkctl comes from the compose file's own service, which exists.
	const compose = ork('compose.yaml');
	const alias = /^alias orkctl='docker compose run --rm --no-deps ([a-z-]+)'$/;
	let aliased = false;
	for (const cmd of cmds) {
		const m = alias.exec(cmd);
		if (m) {
			aliased = true;
			assert.ok(compose.includes(`\n  ${m[1]}:\n`), `the Quickstart runs orkctl as the compose service ${m[1]}, which compose.yaml does not declare`);
		}
	}
	assert.ok(aliased, `README.md's Quickstart defines no orkctl alias for the compose service: ${JSON.stringify(cmds)}`);
	// It applies a file that exists, and submits the Orkflow that file names.
	let applied = '';
	let submitted = '';
	const submit = /^orkctl run submit ([a-z][a-z0-9-]*) -w$/;
	for (const cmd of cmds) {
		if (cmd.startsWith('orkctl orkflow create ')) applied = cmd.slice('orkctl orkflow create '.length);
		const m = submit.exec(cmd);
		if (m) submitted = m[1];
	}
	assert.ok(applied !== '' && submitted !== '', `README.md's Quickstart applies ${JSON.stringify(applied)} and submits ${JSON.stringify(submitted)}; it must do both, ending with a watched run`);
	const name = /^name: ([a-z][a-z0-9-]*)$/m.exec(ork(applied));
	assert.ok(name && name[1] === submitted, `the Quickstart applies ${applied}, whose name is ${name && name[1]}, but submits ${submitted}`);
	assert.equal(cmds[cmds.length - 1], `orkctl run submit ${submitted} -w`, "README.md's Quickstart ends with the watched run, whose result the smoke checks");
	// The landing page reads the block rather than keeping a copy.
	const lib = site('src/lib/quickstart.ts');
	for (const want of ["'README.md'", 'Quickstart', '```bash']) {
		assert.ok(lib.includes(want), `site/src/lib/quickstart.ts does not read the README's Quickstart (${want})`);
	}
	assert.ok(site('src/components/landing/Quickstart.astro').includes('quickstartCommands'), "the landing page's Quickstart.astro does not show lib/quickstart.ts's commands");
});

test('every page runs the README commands in order', () => {
	const want = commandsOf(readmeBlock());
	assert.ok(want.length > 0);
	for (const [name, read] of quickstartPages) {
		const lines = bashFences(read()).flat();
		const missing = missingInOrder(want, commandsOf(lines));
		assert.equal(missing, '', `${name} does not run the README's Quickstart in order: ${JSON.stringify(missing)} is missing or out of place (want ${JSON.stringify(want)}, in that order)`);
	}
});

// Getting started was once a release tarball's compose file. Nothing a reader
// is shown says to download it any more.
const retired = ['orkstack-quickstart', 'tar.gz'].join('.'); // built so this file does not name it

test('no page names the retired bundle', () => {
	const files = [];
	for (const f of tracked(orkstackRoot)) if (f.endsWith('.md') && !f.startsWith('site/')) files.push([orkstackRoot, f]);
	for (const f of tracked(siteRoot)) {
		const inSrc = f.startsWith('src/') && !f.startsWith('src/content/') && !f.includes('node_modules/');
		if (f.endsWith('.md') || f.endsWith('.mdx') || (inSrc && /\.(astro|ts|mjs)$/.test(f))) files.push([siteRoot, f]);
	}
	assert.ok(files.some(([, f]) => f.endsWith('.astro')), 'scanned no .astro file under site/src');
	assert.ok(files.some(([r, f]) => r === orkstackRoot && f === 'README.md'), 'scanned no README.md');
	assert.ok(files.some(([r, f]) => r === siteRoot && f.startsWith('content/')), 'scanned no site/content page');
	for (const [root, f] of files) {
		const text = root === orkstackRoot ? ork(f) : site(f);
		assert.ok(!text.includes(retired), `${f} names ${retired}; getting started is a clone and \`docker compose up\``);
	}
});

test('the checks bite on planted text', () => {
	for (const [lines, want] of [
		[['git clone u && cd orkstack'], ['git clone u', 'cd orkstack']],
		[['docker compose down      # stop; data kept'], ['docker compose down']],
		[['# a comment', '', '  orkctl version  '], ['orkctl version']],
		[["alias orkctl='docker compose run --rm --no-deps orkctl'"], ["alias orkctl='docker compose run --rm --no-deps orkctl'"]],
		[['echo "a # b"'], ['echo "a # b"']],
		[['echo a#b'], ['echo a#b']],
	]) {
		assert.deepEqual(commandsOf(lines), want, JSON.stringify(lines));
	}
	const want = ['a', 'b', 'c'];
	for (const [got, missing] of [
		[['a', 'x', 'b', 'y', 'c'], ''],
		[['a', 'c'], 'b'],
		[['b', 'a', 'c'], 'b'],
		[['c', 'b', 'a'], 'b'],
		[[], 'a'],
	]) {
		assert.equal(missingInOrder(want, got), missing, JSON.stringify(got));
	}
	const readme = '# x\n\n## Quickstart\n\ntext\n\n```bash\none\ntwo\n```\n\n## Next\n\n```bash\nthree\n```\n';
	assert.deepEqual(readmeQuickstart(readme), [['one', 'two'], '']);
	assert.notEqual(readmeQuickstart('## Quickstart\n\n```bash\na\n```\n\n```bash\nb\n```\n')[1], '', 'accepts a section with two bash blocks');
	assert.notEqual(readmeQuickstart('## Quickstart\n\n```sh\na\n```\n')[1], '', 'accepts a ```sh block, which the smoke awk does not read');
	assert.notEqual(readmeQuickstart('## Elsewhere\n')[1], '', 'accepts a README with no Quickstart');
	// A page that drops or reorders a command, and one that names the retired bundle.
	const page = 'text\n\n```bash\ndocker compose up -d\n```\n\n```bash\norkctl version\n```\n~~~bash\nhidden\n~~~\n';
	assert.deepEqual(commandsOf(bashFences(page).flat()), ['docker compose up -d', 'orkctl version']);
	assert.equal(missingInOrder(['orkctl version', 'docker compose up -d'], commandsOf(bashFences(page).flat())), 'docker compose up -d');
	assert.ok(`curl -O https://x/${retired}`.includes(retired));
});
