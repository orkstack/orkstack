// The documentation walks of internal/docscheck, applied to the site's own
// markdown. JavaScript twin of the site coverage of those Go tests (which walk
// every tracked *.md of the repository, site/ included):
//   TestDocs_YAMLExamplesUseBlockStyle   yaml fences use block style (parser: yaml)
//   TestDocs_RelativeLinksResolve        relative links and .md#anchors resolve
//   TestDocs_EveryMakeTargetExists       `make X` names a real target
//   TestDocs_AgentsSectionReferencesResolve  "AGENTS.md §N" names a heading
//   TestRepositoryNeverKillsByNameOrPattern  no pkill/killall/pgrep/xargs kill
// The files are the *.md git would put in the site's tree (tracked, or
// untracked and not ignored: `git ls-files --cached --others --exclude-standard`,
// as Go's treeFiles), so DESIGN.md, PRODUCT.md, content/** and
// src/content/docs/404.md are read, and the pages the docs sync generates
// (ignored) are not. A make target resolves against the site's own
// Makefile when it has one (it has none today), otherwise against this
// checkout's Makefile and images/Makefile, as the Go test does.
// Markdown structure comes from remark; the Go tests' line scanners stay where
// the Go code is line-based (links, invocations), so both read the same text.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { statSync } from 'node:fs';
import path from 'node:path';
import { unified } from 'unified';
import remarkParse from 'remark-parse';
import remarkGfm from 'remark-gfm';
import { visit } from 'unist-util-visit';
import { toString } from 'mdast-util-to-string';
import YAML, { LineCounter } from 'yaml';
import { siteRoot, orkstackRoot, ork, site, tracked } from './helpers/roots.mjs';
import { assertNoSymlink, readUnder } from '../scripts/roots.mjs';

// ---- the files --------------------------------------------------------------

const siteDocs = () => tracked(siteRoot, '*.md');

// ---- YAML block style (yaml_style_test.go) ----------------------------------

const FENCE_OPEN = /^( *)(`{3,}|~{3,})[ \t]*ya?ml\b/;

/** The fenced YAML blocks of a markdown document, dedented by their fence's indent. */
export function yamlFences(doc) {
	const lines = doc.split('\n');
	const out = [];
	for (let i = 0; i < lines.length; i++) {
		const m = FENCE_OPEN.exec(lines[i]);
		if (!m) continue;
		const indent = m[1].length;
		const mark = m[2][0];
		const body = [];
		let j = i + 1;
		for (; j < lines.length; j++) {
			const t = lines[j].trim();
			if (t.length >= 3 && [...t].every((c) => c === mark)) break;
			const lead = lines[j].length - lines[j].replace(/^ +/, '').length;
			body.push(lines[j].slice(Math.min(indent, lead)));
		}
		out.push({ first: i + 1, src: body.join('\n') });
		i = j;
	}
	return out;
}

/** One line per non-empty flow collection in the YAML a reader is shown in the file at rel. */
export function blockStyleProblems(rel, text) {
	const blocks = rel.endsWith('.md') ? yamlFences(text) : [{ first: 0, src: text }];
	const bad = [];
	for (const b of blocks) {
		const lines = b.src.split('\n');
		const lc = new LineCounter();
		const docs = YAML.parseAllDocuments(b.src, { lineCounter: lc, uniqueKeys: true });
		for (const doc of docs) {
			if (doc.errors.length > 0) {
				bad.push(`${rel}:${b.first + 1}: the YAML does not parse: ${doc.errors[0].message.split('\n')[0]}`);
				break;
			}
			const walk = (n) => {
				if (!YAML.isMap(n) && !YAML.isSeq(n)) return;
				if (n.flow && n.items.length > 0) {
					const { line } = lc.linePos(n.range[0]);
					bad.push(`${rel}:${b.first + line}: ${lines[line - 1].trim()}`);
					return;
				}
				for (const it of n.items) {
					if (YAML.isPair(it)) {
						walk(it.key);
						walk(it.value);
					} else walk(it);
				}
			};
			walk(doc.contents);
		}
	}
	return bad;
}

test('every yaml fence of the site\'s documents writes block style', () => {
	let fences = 0;
	let bad = [];
	const files = siteDocs();
	assert.ok(files.length >= 50, `${files.length} tracked site documents, want at least 50 (the listing has come back short)`);
	for (const rel of files) {
		const text = site(rel);
		fences += yamlFences(text).length;
		bad = bad.concat(blockStyleProblems(`site/${rel}`, text));
	}
	assert.ok(fences > 0, 'the scan found no yaml fences: the fence pattern has drifted');
	assert.deepEqual(bad, []);
});

test('the walk reads the site documents a reader meets', () => {
	const read = new Set(siteDocs());
	const missing = ['DESIGN.md', 'PRODUCT.md', 'content/examples.md', 'content/contributing.md', 'src/content/docs/404.md'].filter((f) => !read.has(f));
	assert.deepEqual(missing, [], 'tracked documents the walk misses (a named one may have moved, and this test must move with it)');
	for (const rel of read) assert.ok(site(rel).length > 0, `${rel} is empty`);
});

test('planted: block style bites on a flow collection wherever a reader is shown one', () => {
	const cases = [
		['block style', 'x.md', '```yaml\nneeds:\n  - build\nretry:\n  maximum_attempts: 2\n```\n', []],
		['a flow sequence', 'x.md', 'text\n\n```yaml\ntasks:\n  - id: a\n    needs: [build]\n```\n', ['x.md:6: needs: [build]']],
		['a flow mapping', 'x.md', '```yml\nretry: { maximum_attempts: 2 }\n```\n', ['x.md:2: retry: { maximum_attempts: 2 }']],
		['nested flow reports the outer one', 'x.md', '```yaml\nparts: [{name: a}, {name: b}]\n```\n', ['x.md:2: parts:']],
		['empty collections have no block form', 'x.md', '```yaml\nneeds: []\nwith: {}\n```\n', []],
		['a fence under a list item', 'x.md', '1. Apply it:\n\n   ```yaml\n   needs: [a]\n   ```\n', ['x.md:4: needs: [a]']],
		['a tilde fence', 'x.md', '~~~yaml\nneeds: [a]\n~~~\n', ['x.md:2:']],
		['two fences, the second wrong', 'x.md', '```yaml\na: 1\n```\n\n```yaml\nb: [1, 2]\n```\n', ['x.md:6: b: [1, 2]']],
		['json is not yaml', 'x.md', '```json\n{"needs": ["a"]}\n```\n', []],
		['prose is not an example', 'x.md', 'Write `needs: [a]` and see.\n', []],
		['a quoted jq program is a string', 'x.md', "```yaml\nfilter: '{plan: .value}'\n```\n", []],
		['a template is a string', 'x.md', "```yaml\nover: '{{ .tasks.list.output.result }}'\n```\n", []],
		['a yaml file', 'x.yaml', 'a: 1\nb: [x]\n', ['x.yaml:2: b: [x]']],
		['a document separator', 'x.yaml', 'a: 1\n---\nb: {c: d}\n', ['x.yaml:3: b: {c: d}']],
		['a fence that does not parse', 'x.md', '```yaml\na: [b\n```\n', ['x.md:2: the YAML does not parse']],
	];
	for (const [name, rel, text, want] of cases) {
		const got = blockStyleProblems(rel, text);
		assert.equal(got.length, want.length, `${name}: ${got.length} problems ${JSON.stringify(got)}, want ${want.length}`);
		want.forEach((w, i) => assert.ok(got[i].includes(w), `${name}: problem ${JSON.stringify(got[i])} does not carry ${JSON.stringify(w)}`));
	}
});

// ---- relative links and anchors (docs_test.go:66) ---------------------------

const LINK = /\[[^\]]*\]\(([^)\s]+)\)/g;

/** The Go slug: lower-case; keep letters, digits, space, - and _; spaces become -. */
export function slug(s) {
	return [...s.toLowerCase()].filter((c) => /[\p{L}\p{N} _-]/u.test(c)).join('').replaceAll(' ', '-');
}

/** The headings of a markdown document (remark: a "#" line inside a fence is text). */
export function headings(doc) {
	const tree = unified().use(remarkParse).use(remarkGfm).parse(doc);
	const out = [];
	visit(tree, 'heading', (n) => out.push(toString(n)));
	return out;
}
export const hasAnchor = (doc, anchor) => headings(doc).some((h) => slug(h) === anchor);

function exists(root, rel) {
	try {
		statSync(assertNoSymlink(root, rel));
		return true;
	} catch {
		return false;
	}
}

/**
 * The problems of every relative link in doc, a document at rel under the site
 * root. A target that climbs out of the site resolves under the orkstack
 * checkout, the site's parent in this layout. `readDoc(root, rel)` reads a
 * linked document for its anchors.
 */
export function linkProblems(rel, doc, { site: siteDir = siteRoot, ork: orkDir = orkstackRoot } = {}) {
	const bad = [];
	let scanned = 0;
	for (const m of doc.matchAll(LINK)) {
		scanned++;
		const target = m[1];
		if (target.startsWith('#') || /^(https?:|mailto:)/.test(target)) continue;
		const [p, anchor = ''] = [target.split('#')[0], target.includes('#') ? target.slice(target.indexOf('#') + 1) : ''];
		if (p === '') continue;
		let root = siteDir;
		let resolved = path.posix.join(path.posix.dirname(rel), p);
		if (!p.startsWith('/')) {
			if (resolved.startsWith('../')) {
				root = orkDir;
				resolved = resolved.slice(3);
			}
			if (!exists(root, resolved)) {
				bad.push(`site/${rel}: ${target}`);
				continue;
			}
		}
		if (anchor !== '' && p.endsWith('.md') && !p.startsWith('/')) {
			const text = readUnder(root, resolved);
			if (!hasAnchor(text, anchor)) bad.push(`site/${rel}: ${target} (#${anchor} has no heading)`);
		}
	}
	return { bad, scanned };
}

test('every relative link of the site\'s documents resolves, and a .md#anchor names a heading', () => {
	let scanned = 0;
	let bad = [];
	for (const rel of siteDocs()) {
		const r = linkProblems(rel, site(rel));
		scanned += r.scanned;
		bad = bad.concat(r.bad);
	}
	assert.ok(scanned >= 100, `${scanned} links scanned, want at least 100: the link pattern has drifted`);
	assert.deepEqual(bad, []);
});

test('planted: a relative link that does not resolve, and an anchor with no heading, are refused', async () => {
	const { mkdtempSync, mkdirSync, writeFileSync } = await import('node:fs');
	const { tmpdir } = await import('node:os');
	const root = mkdtempSync(path.join(tmpdir(), 'walk-'));
	mkdirSync(path.join(root, 'content'));
	writeFileSync(path.join(root, 'content', 'a.md'), '# A\n\n## Real heading (`x`)\n\n```md\n## Fenced\n```\n');
	const opts = { site: root, ork: root };
	const at = (doc) => linkProblems('content/b.md', doc, opts).bad;
	assert.deepEqual(at('[a](a.md) [h](a.md#real-heading-x) [web](https://x.y/z) [anchor](#top) [abs](/docs/x/)'), []);
	assert.match(at('[a](missing.md)').join('\n'), /missing\.md/);
	assert.match(at('[a](a.md#nope)').join('\n'), /#nope has no heading/);
	assert.match(at('[a](a.md#fenced)').join('\n'), /#fenced has no heading/, 'a "##" line inside a fence is not a heading');
	assert.equal(linkProblems('content/b.md', '[a](a.md) [b](https://x)', opts).scanned, 2);
});

// ---- make targets (docs_test.go:125) ----------------------------------------

const MAKE = /^make(?:\s+-C\s+images)?\s+([A-Za-z0-9_.-]+)(?:\s|$)/;

/** Code spans (between backticks, per line) and fenced lines, where a command is written as code. */
export function invocations(doc) {
	const out = [];
	let inFence = false;
	for (const line of doc.split('\n')) {
		const trimmed = line.trim();
		if (trimmed.startsWith('```')) {
			inFence = !inFence;
			continue;
		}
		if (inFence) {
			out.push(trimmed);
			continue;
		}
		let rest = line;
		for (;;) {
			const i = rest.indexOf('`');
			if (i < 0) break;
			rest = rest.slice(i + 1);
			const j = rest.indexOf('`');
			if (j < 0) break;
			out.push(rest.slice(0, j));
			rest = rest.slice(j + 1);
		}
	}
	return out;
}

export function makeTargets(body) {
	const t = new Set();
	for (const m of body.matchAll(/^([A-Za-z0-9_.-]+):/gm)) t.add(m[1]);
	for (const m of body.matchAll(/([A-Za-z0-9_.-]+%[A-Za-z0-9_.-]*):/g)) t.add(m[1]);
	return t;
}

export function targetExists(targets, name) {
	if (targets.has(name)) return true;
	for (const pattern of targets) {
		const i = pattern.indexOf('%');
		if (i >= 0 && name.startsWith(pattern.slice(0, i)) && name.endsWith(pattern.slice(i + 1))) return true;
	}
	return false;
}

export function makeProblems(rel, doc, targets) {
	const bad = [];
	let seen = 0;
	for (const span of invocations(doc)) {
		const m = MAKE.exec(span);
		if (!m) continue;
		if (m[1].includes('$') || m[1].includes('(')) continue;
		seen++;
		if (!targetExists(targets, m[1])) bad.push(`${rel}: make ${m[1]}`);
	}
	return { bad, seen };
}

function targetsOfThisSite() {
	if (tracked(siteRoot, 'Makefile').length > 0) return makeTargets(site('Makefile'));
	const t = new Set();
	for (const mk of ['Makefile', 'images/Makefile']) for (const x of makeTargets(ork(mk))) t.add(x);
	return t;
}

test('every `make X` a site document writes names a target that exists', () => {
	const targets = targetsOfThisSite();
	assert.ok(targets.size >= 10, `${targets.size} make targets read, want at least 10: the Makefile shape has drifted`);
	let seen = 0;
	let bad = [];
	for (const rel of siteDocs()) {
		const r = makeProblems(`site/${rel}`, site(rel), targets);
		seen += r.seen;
		bad = bad.concat(r.bad);
	}
	assert.ok(seen > 0, 'no `make X` of any site document was checked: the invocation scan has drifted');
	assert.deepEqual(bad, []);
});

test('planted: a make target that does not exist is refused; a pattern rule covers a concrete name', () => {
	const targets = makeTargets('up:\n\techo\nimage-%: x\n');
	assert.deepEqual(makeProblems('p', 'Run `make up` then\n```sh\nmake image-shell\nmake -C images push-all\n```\n', makeTargets('push-all:\n')).bad, ['p: make up', 'p: make image-shell']);
	assert.deepEqual(makeProblems('p', 'Run `make up`.\n```\nmake image-shell\n```\n', targets).bad, []);
	assert.deepEqual(makeProblems('p', 'Run `make nope` and `make $(X)` and make prose.', targets).bad, ['p: make nope']);
	assert.deepEqual(makeProblems('p', '```\nmake nope2\n```', targets).bad, ['p: make nope2']);
	assert.equal(makeProblems('p', '`make up`', targets).seen, 1);
});

// ---- AGENTS.md references (docs_test.go) ------------------------------------

const AGENTS_REF = /AGENTS\.md\s*§(\d+(?:\.\d+)?)/g;
const AGENTS_HEAD = /^#{2,3}\s+(\d+(?:\.\d+)?)\.?\s/gm;

export const agentsHeadings = (agents) => new Set([...agents.matchAll(AGENTS_HEAD)].map((m) => m[1]));
export function agentsProblems(rel, doc, heads) {
	const bad = [];
	let seen = 0;
	for (const m of doc.matchAll(AGENTS_REF)) {
		seen++;
		if (!heads.has(m[1])) bad.push(`${rel}: §${m[1]}`);
	}
	return { bad, seen };
}

test('every "AGENTS.md §N" of the site\'s documents names a heading of AGENTS.md', () => {
	const heads = agentsHeadings(ork('AGENTS.md'));
	assert.ok(heads.size >= 15, `${heads.size} AGENTS.md headings read, want at least 15: the heading pattern has drifted`);
	let bad = [];
	for (const rel of siteDocs()) {
		const r = agentsProblems(`site/${rel}`, site(rel), heads);
		bad = bad.concat(r.bad);
	}
	// No count of real references is required (the site's documents may name none); the planted test below holds the scanner.
	assert.deepEqual(bad, []);
});

test('planted: a section that does not exist is refused', () => {
	const heads = agentsHeadings('# T\n\n## 7. Orkflow\n\n### 7.2 Versioning\n\n## 12 Layout\n');
	assert.deepEqual([...heads].sort(), ['12', '7', '7.2']);
	assert.deepEqual(agentsProblems('p', 'See AGENTS.md §7.2 and AGENTS.md §7.', heads), { bad: [], seen: 2 });
	assert.deepEqual(agentsProblems('p', 'See AGENTS.md §99 and AGENTS.md §7.9', heads).bad, ['p: §99', 'p: §7.9']);
	assert.equal(agentsProblems('p', 'No reference here.', heads).seen, 0);
});

// ---- kill by name (docs_test.go:386) ----------------------------------------

const KILL_WORDS = ['pkill', 'killall', 'pgrep', 'xargs kill'];
export const killProblems = (rel, doc) => KILL_WORDS.filter((w) => doc.includes(w)).map((w) => `${rel} contains ${w}`);

test('no site document spells a stop-by-name or by-pattern command', () => {
	let bad = [];
	for (const rel of siteDocs()) bad = bad.concat(killProblems(`site/${rel}`, site(rel)));
	assert.deepEqual(bad, [], 'use a PID, or scripts/proof-stop.sh');
});

test('planted: each by-name stop command is refused', () => {
	for (const w of KILL_WORDS) assert.deepEqual(killProblems('p', `run ${w} orker`), [`p contains ${w}`]);
	assert.deepEqual(killProblems('p', 'kill 123'), []);
});
