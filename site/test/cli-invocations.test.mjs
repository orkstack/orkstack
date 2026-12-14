// JavaScript twin of cmd/orkctl's TestDocs_EveryOrkctlInvocationResolves, for
// the site's own files. Every `orkctl ...` invocation a tracked site page
// writes (a code span, or a line of a code block; a comment line of an
// .ork.yaml) is resolved against docs/CLI.md, the generated reference, by the
// rules Go applies to the real Cobra tree:
//
//   - the command path is found as cobra's Find finds it: flags before a
//     subcommand are skipped using the flag types CLI.md renders (a flag with
//     no type word is a bool and takes no value; any other flag, one CLI.md
//     does not list and --help included, takes the next word), a command is
//     named by its name or an `Aliases:` line, and a word that names no
//     subcommand of a non-root command is an argument, so `orkctl run lsit`
//     resolves to `orkctl run` exactly as in Go. Only the root refuses an
//     unknown word;
//   - a long flag that has a shorthand (local or inherited) is refused: a
//     printed command uses the shorthand (-n, not --namespace).
//
// docs/CLI.md is a contract with this repository's generator
// (cmd/orkctl/cli_reference_test.go, renderCLIReference): a heading per
// command, an optional `Aliases:` line, `Flags:` and `Inherited flags:`
// lists. The reader fails loudly when that shape is not found.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { unified } from 'unified';
import remarkParse from 'remark-parse';
import remarkGfm from 'remark-gfm';
import { visit } from 'unist-util-visit';
import { ork, site, siteRoot, tracked } from './helpers/roots.mjs';

// ---- the reference -------------------------------------------------------

const HEADING = /^## `(orkctl(?: [A-Za-z0-9][A-Za-z0-9_-]{0,63}){1,8})`$/;
const ALIASES = /^Aliases: (`[^`\s]{1,64}`(?:, `[^`\s]{1,64}`){0,15})$/;
// Flag model note: a flag CLI.md renders with a type word takes the next word.
// An optional-value flag (pflag NoOptDefVal) is rendered without one and is
// read as a bool, which is right for how the site writes it: `--consent` has
// NoOptDefVal in Go (cmd/orkctl/consent.go), takes its value only as
// `--consent=X`, and is only on leaf commands.
const FLAG = /^- `(?:-([A-Za-z0-9]), )?--([A-Za-z0-9][A-Za-z0-9-]{0,63})(?: ([A-Z][A-Z0-9]{0,31}))?`/;

/** The flag lines of one list paragraph. A line that is not a flag line is an error. */
function flagList(lines, where) {
	return lines.map((line) => {
		const m = FLAG.exec(line);
		if (!m) throw new Error(`${where}: not a flag line: ${line.slice(0, 120)}`);
		return { short: m[1] ?? '', name: m[2], valued: m[3] !== undefined };
	});
}

/**
 * Parse docs/CLI.md into a command tree. Returns { root, count } where each
 * node is { name, aliases: Set, kids: Map(name -> node), local: Flag[],
 * inherited: Flag[] }; the root's flags are the inherited ones every section
 * lists (only the root has persistent flags).
 */
export function parseReference(text) {
	const lines = text.split('\n');
	const sections = [];
	let cur = null;
	let fence = false;
	for (const line of lines) {
		if (/^\s{0,3}(`{3,}|~{3,})/.test(line)) fence = !fence;
		const h = fence ? null : HEADING.exec(line);
		if (h) {
			cur = { path: h[1].split(' ').slice(1), body: [] };
			sections.push(cur);
		} else if (cur) {
			cur.body.push(line);
		}
	}
	if (sections.length === 0) throw new Error('docs/CLI.md has no `## orkctl ...` section: the reader has lost track of it');

	const root = { name: 'orkctl', aliases: new Set(), kids: new Map(), local: [], inherited: [] };
	const node = (parts) => {
		let n = root;
		for (const p of parts) {
			if (!n.kids.has(p)) n.kids.set(p, { name: p, aliases: new Set(), kids: new Map(), local: [], inherited: [] });
			n = n.kids.get(p);
		}
		return n;
	};
	const rootFlags = new Map();
	for (const s of sections) {
		const n = node(s.path);
		const where = `docs/CLI.md ## ${s.path.join(' ')}`;
		// Paragraphs, split on blank lines outside nothing special: the generator
		// writes Aliases first and the flag lists last, so read the tail.
		const paras = [];
		let p = [];
		for (const line of s.body) {
			if (line.trim() === '') {
				if (p.length) paras.push(p);
				p = [];
			} else p.push(line);
		}
		if (p.length) paras.push(p);
		const first = paras[0];
		if (first && first.length === 1 && first[0].startsWith('Aliases: ')) {
			const m = ALIASES.exec(first[0]);
			if (!m) throw new Error(`${where}: unreadable Aliases line: ${first[0].slice(0, 120)}`);
			for (const a of m[1].split(', ')) n.aliases.add(a.slice(1, -1));
		}
		// Flag lists are the last paragraphs: [Flags:, list]? [Inherited flags:, list]?
		let end = paras.length;
		const take = (label) => {
			if (end >= 2 && paras[end - 2].length === 1 && paras[end - 2][0] === label) {
				const list = flagList(paras[end - 1], where);
				end -= 2;
				return list;
			}
			return [];
		};
		n.inherited = take('Inherited flags:');
		n.local = take('Flags:');
		// A command's own flag of the same name hides the root's, so the lists
		// differ; the root's flags are the union of what every section inherits.
		for (const f of n.inherited) {
			const known = rootFlags.get(f.name);
			if (known && JSON.stringify(known) !== JSON.stringify(f)) throw new Error(`${where}: --${f.name} is inherited as two different flags`);
			rootFlags.set(f.name, f);
		}
		root.local = [...rootFlags.values()];
	}
	return { root, count: sections.length };
}

// ---- cobra's Find ---------------------------------------------------------

function flagSet(cmd, root) {
	const byName = new Map();
	const byShort = new Map();
	// Later wins: a command's own flag hides the one it inherits.
	for (const f of [...root.local, ...cmd.inherited, ...cmd.local]) {
		byName.set(f.name, f);
		if (f.short) byShort.set(f.short, f);
	}
	return { byName, byShort };
}

// stripFlags: the non-flag words of args, as cobra reads them with cmd's flags.
function stripFlags(args, cmd, root) {
	if (args.length === 0) return args;
	const { byName, byShort } = flagSet(cmd, root);
	const noValue = (name) => byName.has(name) && !byName.get(name).valued;
	const shortNoValue = (name) => name.length > 0 && byShort.has(name[0]) && !byShort.get(name[0]).valued;
	const commands = [];
	let i = 0;
	while (i < args.length) {
		const s = args[i++];
		const rest = args.length - i;
		if (s === '--') break;
		const long = s.startsWith('--') && !s.includes('=') && !noValue(s.slice(2));
		const short = s.startsWith('-') && !s.includes('=') && s.length === 2 && !shortNoValue(s.slice(1));
		if (long || short) {
			if (rest <= 1) break;
			i++;
			continue;
		}
		if (s !== '' && !s.startsWith('-')) commands.push(s);
	}
	return commands;
}

// argsMinusFirstX: args without the first word x, never one that is a flag's value.
function argsMinusFirstX(args, x, cmd, root) {
	if (args.length === 0) return args;
	const { byName, byShort } = flagSet(cmd, root);
	const noValue = (name) => byName.has(name) && !byName.get(name).valued;
	const shortNoValue = (name) => name.length > 0 && byShort.has(name[0]) && !byShort.get(name[0]).valued;
	for (let pos = 0; pos < args.length; pos++) {
		const s = args[pos];
		if (s === '--') break;
		const long = s.startsWith('--') && !s.includes('=') && !noValue(s.slice(2));
		const short = s.startsWith('-') && !s.includes('=') && s.length === 2 && !shortNoValue(s.slice(1));
		if (long || short) {
			pos++;
			continue;
		}
		if (!s.startsWith('-') && s === x) return [...args.slice(0, pos), ...args.slice(pos + 1)];
	}
	return args;
}

const findKid = (cmd, word) => {
	for (const kid of cmd.kids.values()) if (kid.name === word || kid.aliases.has(word)) return kid;
	return null;
};

/** cobra's Find from the root: { cmd, rest, path, err }. Only the root refuses an unknown word. */
export function find(root, args) {
	let cmd = root;
	let rest = args;
	const path = ['orkctl'];
	for (;;) {
		const words = stripFlags(rest, cmd, root);
		if (words.length === 0) break;
		const kid = findKid(cmd, words[0]);
		if (!kid) break;
		rest = argsMinusFirstX(rest, words[0], cmd, root);
		cmd = kid;
		path.push(kid.name);
	}
	let err = null;
	if (cmd === root) {
		const left = stripFlags(rest, root, root);
		if (left.length > 0) err = `unknown command ${JSON.stringify(left[0])} for "orkctl"`;
	}
	return { cmd, rest, path: path.join(' '), err };
}

/** Each flag args spell in its long form that has a shorthand on cmd, local or inherited. */
export function longFlagsWithShorthand(cmd, root, args) {
	const { byName } = flagSet(cmd, root);
	const out = [];
	for (const arg of args) {
		if (!arg.startsWith('--') || arg === '--') continue;
		const name = arg.slice(2).split('=')[0];
		const f = byName.get(name);
		if (f && f.short) out.push(f);
	}
	return out;
}

// ---- the invocations ------------------------------------------------------

const SEPARATORS = /[&|;]/;
const isOrkctl = (s) => s === 'orkctl' || s.startsWith('orkctl ');

function splitInvocations(found) {
	const out = [];
	for (const inv of found) {
		for (const part of inv.split(SEPARATORS)) {
			const p = part.trim();
			if (isOrkctl(p)) out.push(p);
		}
	}
	return out;
}

/** The text between paired backticks of a line, paired left to right as Go's codeSpans does; linear in the line. */
export function codeSpans(line) {
	const out = [];
	let i = 0;
	for (;;) {
		const open = line.indexOf('`', i);
		if (open < 0) break;
		const close = line.indexOf('`', open + 1);
		if (close < 0) break;
		out.push(line.slice(open + 1, close));
		i = close + 1;
	}
	return out;
}

const parser = unified().use(remarkParse).use(remarkGfm);

/** The orkctl invocations of a markdown document: code spans, lines of code blocks, and code spans in raw HTML. */
export function markdownInvocations(doc) {
	const found = [];
	visit(parser.parse(doc), (n) => {
		if (n.type === 'inlineCode') {
			if (isOrkctl(n.value)) found.push(n.value);
		} else if (n.type === 'html') {
			// Raw HTML (a <details> block) is no code span to remark; Go scans its lines for spans.
			for (const line of n.value.split('\n')) {
				for (const span of codeSpans(line)) if (isOrkctl(span)) found.push(span);
			}
		} else if (n.type === 'code') {
			for (const line of n.value.split('\n')) {
				const t = line.trim();
				if (isOrkctl(t)) found.push(t);
			}
		}
	});
	return splitInvocations(found);
}

/** The invocations an Orkflow's comment header writes: a comment line that begins with orkctl, or a code span in one. */
export function commentInvocations(doc) {
	const found = [];
	for (const line of doc.split('\n')) {
		const t = line.trim();
		if (!t.startsWith('#')) continue;
		const text = t.replace(/^#+/, '').trim();
		if (text.startsWith('orkctl ')) {
			found.push(text);
			continue;
		}
		for (const span of codeSpans(text)) if (span.startsWith('orkctl ')) found.push(span);
	}
	return splitInvocations(found);
}

const placeholder = (s) => s.startsWith('<') || s.startsWith('[') || s === 'NAME' || s === '…' || s === '...' || s.startsWith('^');

/** Words of an invocation, minus a trailing shell comment; null when it does not begin with orkctl. */
export function splitInvocation(s) {
	const i = s.indexOf(' #');
	if (i >= 0) s = s.slice(0, i);
	const args = s.split(/[\s\u0085]+/).filter(Boolean);
	return args[0] === 'orkctl' ? args.slice(1) : null;
}

/** Resolve invocations against a parsed reference; returns { bad, checked }. */
export function resolveAll(files, ref) {
	const bad = [];
	let checked = 0;
	for (const { file, invocations } of files) {
		for (const invocation of invocations) {
			const args = splitInvocation(invocation);
			if (args === null) continue;
			if (args.length === 0 || placeholder(args[0]) || args[0].startsWith('/') || invocation.includes(' / ')) continue;
			checked++;
			const { cmd, rest, path, err } = find(ref.root, args);
			if (err) {
				bad.push(`${file}: ${JSON.stringify(invocation)} (${err})`);
				continue;
			}
			if (cmd === ref.root && rest.length > 0 && !rest[0].startsWith('-')) {
				bad.push(`${file}: ${JSON.stringify(invocation)} names no command`);
				continue;
			}
			for (const f of longFlagsWithShorthand(cmd, ref.root, args)) {
				bad.push(`${file}: ${JSON.stringify(invocation)} writes --${f.name}; a printed command uses its shorthand -${f.short} (${path})`);
			}
		}
	}
	return { bad, checked };
}

const markdownFile = (name, text) => ({ file: name, invocations: markdownInvocations(text) });
const check = (md, ref = reference) => resolveAll([markdownFile('planted.md', md)], ref);

// ---- the site's own files -------------------------------------------------

const reference = parseReference(ork('docs/CLI.md'));

function siteFiles() {
	const paths = tracked(siteRoot, '*.md', '*.ork.yaml', '*.ork.yml').filter(
		(p) => !p.split('/').some((seg) => seg === 'node_modules' || seg === 'schemas')
	);
	return paths.map((p) => {
		const text = site(p);
		const yaml = p.endsWith('.yaml') || p.endsWith('.yml');
		return { file: `site/${p}`, invocations: yaml ? commentInvocations(text) : markdownInvocations(text) };
	});
}

test('docs/CLI.md is read whole: every command, its aliases and the root flags', () => {
	assert.ok(reference.count >= 150, `read ${reference.count} commands; the reader has lost track of them`);
	const names = (n) => [...n.kids.keys()];
	assert.ok(names(reference.root).includes('run') && names(reference.root).includes('orkflow'));
	assert.deepEqual([...reference.root.kids.get('orkflow').aliases], ['of']);
	assert.deepEqual([...reference.root.kids.get('namespace').aliases], ['ns']);
	assert.deepEqual([...reference.root.kids.get('orkflow').kids.get('versions').aliases], ['vs']);
	const flags = new Map(reference.root.local.map((f) => [f.name, f]));
	assert.equal(flags.get('namespace')?.short, 'n');
	assert.equal(flags.get('namespace')?.valued, true);
	assert.equal(flags.get('json')?.short, 'j');
	assert.equal(flags.get('json')?.valued, false);
	assert.equal(flags.get('timeout')?.valued, true);
});

test('every orkctl invocation the site writes resolves, and spells no long flag that has a shorthand', () => {
	const files = siteFiles();
	assert.ok(files.length >= 20, `read ${files.length} site files with invocations; the scan has lost track of them`);
	const { bad, checked } = resolveAll(files, reference);
	assert.ok(checked >= 100, `checked ${checked} invocations; the scan has lost track of them`);
	assert.equal(bad.length, 0, `${bad.length} orkctl invocations do not resolve or spell a long flag that has a shorthand:\n${bad.join('\n')}`);
});

// ---- planted text: each check is shown to bite ---------------------------

test('a command that does not exist is refused, at the root and by its shorthand-less typo', () => {
	assert.match(check('Run `orkctl runn list`.').bad.join('\n'), /unknown command "runn"/);
	assert.match(check('```sh\norkctl nonsense --json\n```').bad.join('\n'), /unknown command "nonsense"/);
	assert.deepEqual(check('Run `orkctl run list` and `orkctl orkflow create`.').bad, []);
});

test('a typo under a command is accepted exactly as Go accepts it: the word is an argument', () => {
	const r = check('`orkctl run lsit`');
	assert.deepEqual(r.bad, []);
	assert.equal(r.checked, 1);
	assert.equal(find(reference.root, ['run', 'lsit']).path, 'orkctl run');
});

test('an alias names its command, at either level', () => {
	assert.equal(find(reference.root, ['of', 'create', 'x.yaml']).path, 'orkctl orkflow create');
	assert.equal(find(reference.root, ['ns', 'use', 'dev']).path, 'orkctl namespace use');
	assert.equal(find(reference.root, ['orkflow', 'vs']).path, 'orkctl orkflow versions');
	assert.deepEqual(check('`orkctl of nope`').bad, []);
	assert.match(check('`orkctl xx create`').bad.join('\n'), /unknown command "xx"/);
});

test('a long flag that has a shorthand is refused, local or inherited, with or without =', () => {
	assert.match(check('`orkctl run list --namespace dev`').bad.join('\n'), /--namespace; a printed command uses its shorthand -n/);
	assert.match(check('`orkctl run list --namespace=dev`').bad.join('\n'), /--namespace; .* -n/);
	assert.match(check('`orkctl --json run list`').bad.join('\n'), /--json; .* -j/);
	assert.match(check('```sh\norkctl run list --json\n```').bad.join('\n'), /--json; .* -j/);
	assert.deepEqual(check('`orkctl run list -n dev -j`').bad, []);
	assert.deepEqual(check('`orkctl run list --timeout 5s --server http://x`').bad, []);
});

test('a flag before a subcommand is skipped by the type CLI.md renders', () => {
	// A valued flag takes the next word; a bool flag does not.
	assert.equal(find(reference.root, ['-n', 'dev', 'run', 'list']).path, 'orkctl run list');
	assert.equal(find(reference.root, ['--server', 'http://x', 'run', 'list']).path, 'orkctl run list');
	assert.equal(find(reference.root, ['-j', 'run', 'list']).path, 'orkctl run list');
	assert.equal(find(reference.root, ['--json', 'run', 'list']).path, 'orkctl run list');
	assert.equal(find(reference.root, ['--timeout=5s', 'run', 'list']).path, 'orkctl run list');
	// If the value were not skipped, "dev" would be the command word and the root would refuse it.
	assert.equal(find(reference.root, ['-n', 'dev', 'run', 'list']).err, null);
});

test('unknown flags and --help are accepted, and take the next word as Go reads them', () => {
	assert.deepEqual(check('`orkctl run list --help`').bad, []);
	assert.deepEqual(check('`orkctl run list --no-such-flag`').bad, []);
	assert.deepEqual(check('`orkctl --help`').bad, []);
	assert.deepEqual(check('`orkctl run list -h`').bad, []);
	// Go: a flag it does not know takes the next word, so "run" is its value and the root
	// is left holding "list"; a last word is never a command after such a flag.
	assert.match(check('`orkctl --help run list`').bad.join('\n'), /unknown command "list"/);
	assert.deepEqual(check('`orkctl --help run`').bad, []);
});

test('placeholders, absolute paths, " / " alternatives and a bare orkctl are not checked', () => {
	const r = check('`orkctl <command>` `orkctl [flags]` `orkctl NAME` `orkctl /usr/bin/x` `orkctl run list / orkctl nonsense` `orkctl` `orkctl ...`');
	assert.deepEqual(r.bad, []);
	assert.equal(r.checked, 0);
});

test('several commands on a line are split on the shell separators, and a trailing comment is dropped', () => {
	assert.match(check('`orkctl run list && orkctl bogus`').bad.join('\n'), /unknown command "bogus"/);
	assert.match(check('`orkctl run list | orkctl bogus`').bad.join('\n'), /unknown command "bogus"/);
	assert.match(check('```sh\norkctl run list; orkctl bogus\n```').bad.join('\n'), /unknown command "bogus"/);
	assert.deepEqual(check('```sh\norkctl run list --json # not --namespace\n```').bad.length, 1);
	assert.deepEqual(check('```sh\norkctl run list -j # --namespace is the long form\n```').bad, []);
});

test('only code is read: prose, and a code block that is not orkctl, are not', () => {
	assert.deepEqual(check('Then orkctl bogus does nothing.\n\n```sh\necho orkctl bogus\n```\n').bad, []);
	assert.equal(check('Then orkctl bogus does nothing.').checked, 0);
	assert.equal(check('A table: | `orkctl run list` | x |\n').checked, 1);
	assert.equal(check('- item: `orkctl run list`\n').checked, 1);
});

test('a command line inside a longer fence is read as a line of that block', () => {
	const doc = '````md\n```sh\norkctl bogus\n```\n````\n';
	assert.match(check(doc).bad.join('\n'), /unknown command "bogus"/);
});

test('an Orkflow comment header is read: a comment line, and a code span in one', () => {
	const doc = 'apiVersion: orkstack/v1\n# orkctl orkflow create x.ork.yaml\n# then `orkctl bogus run`\nkind: Orkflow\n  # not orkctl bogus\n';
	const inv = commentInvocations(doc);
	assert.deepEqual(inv, ['orkctl orkflow create x.ork.yaml', 'orkctl bogus run']);
	assert.match(resolveAll([{ file: 'x.ork.yaml', invocations: inv }], reference).bad.join('\n'), /unknown command "bogus"/);
});

test('a code span in a raw HTML block is read', () => {
	const doc = '<details>\n<summary>More</summary>\n\nUse `orkctl bogus` here.\n\n</details>\n\n<details><summary>x</summary>`orkctl bogus2`</details>\n';
	assert.match(check(doc).bad.join('\n'), /unknown command "bogus2"/);
});

test('comment spans pair backticks left to right, with no length window', () => {
	assert.deepEqual(codeSpans('a ` b `orkctl x` c'), [' b ']);
	const long = 'x'.repeat(600);
	// Pairing is strict: a long span is one span, and a lone backtick before a span swallows its opener.
	assert.deepEqual(commentInvocations(`# \`${long}\` then \`orkctl bogus\`\n`), ['orkctl bogus']);
	assert.deepEqual(commentInvocations(`# \`${long} \`orkctl bogus\`\n`), []);
});

// ---- the reference reader is shown to bite --------------------------------

const MINI = [
	'# orkctl',
	'',
	'## `orkctl grp`',
	'',
	'Aliases: `g`, `gr`',
	'',
	'A group',
	'',
	'Inherited flags:',
	'',
	'- `-j, --json` — json',
	'- `-n, --namespace STRING` — ns',
	'',
	'## `orkctl grp leaf`',
	'',
	'Aliases: `l`',
	'',
	'Long text with a decoy list:',
	'',
	'Flags:',
	'',
	'- `--decoy STRING` — inside the long text, then more text',
	'',
	'More text.',
	'',
	'Flags:',
	'',
	'- `-x, --extra` — a bool',
	'- `--level INT` (default `3`) — valued',
	'',
	'Inherited flags:',
	'',
	'- `-j, --json` — json',
	'- `-n, --namespace STRING` — ns',
	'',
].join('\n');

test('the reader takes aliases from the line after the heading and flags from the last lists only', () => {
	const { root, count } = parseReference(MINI);
	assert.equal(count, 2);
	const grp = root.kids.get('grp');
	assert.deepEqual([...grp.aliases], ['g', 'gr']);
	const leaf = grp.kids.get('leaf');
	assert.deepEqual([...leaf.aliases], ['l']);
	assert.deepEqual(leaf.local.map((f) => f.name), ['extra', 'level']);
	assert.equal(leaf.local[1].valued, true);
	assert.equal(leaf.local[0].short, 'x');
	assert.deepEqual(find(root, ['g', 'l']).path, 'orkctl grp leaf');
	assert.deepEqual(find(root, ['gr', 'l', '--level', '2']).path, 'orkctl grp leaf');
	assert.deepEqual(longFlagsWithShorthand(leaf, root, ['--extra', '--level', '--decoy']).map((f) => f.name), ['extra']);
});

test('a reference that changes shape is refused, not read as empty', () => {
	assert.throws(() => parseReference('# orkctl\n\nNo sections.\n'), /lost track/);
	assert.throws(() => parseReference(MINI.replace('- `-x, --extra` — a bool', '- not a flag line')), /not a flag line/);
	assert.throws(() => parseReference(MINI.replace('Aliases: `l`', 'Aliases: l')), /unreadable Aliases/);
	// A line that begins with "- " is never an Aliases line.
	assert.deepEqual([...parseReference(MINI.replace('Aliases: `l`', '- Aliases: `l`')).root.kids.get('grp').kids.get('leaf').aliases], []);
	assert.throws(
		() => parseReference(MINI.replace(/(## `orkctl grp leaf`[\s\S]*Inherited flags:\n\n)- `-j, --json` — json/, '$1- `--json` — json')),
		/inherited as two different flags/
	);
});
