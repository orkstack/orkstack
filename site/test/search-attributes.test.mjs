// Twin of the site half of internal/docscheck/search_attributes_test.go: the
// site how-to's `temporal operator search-attribute create` commands add
// exactly the search attributes, with the types, that docs/DEPLOY.md's marked
// blocks list. The Go test holds those blocks equal to the engine's code, so
// the site is held to the code transitively. Contract with the producer: the
// `<!-- search-attributes: NAME -->` markers in docs/DEPLOY.md.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { ork, site } from './helpers/roots.mjs';

const SITE_PAGE = 'content/how-to/temporal-search-attributes.md';

const ROW = /^\| `([A-Za-z]+)` \| ([A-Za-z]+) \|.*\| `([a-z_]+)` \|$/;
const SELF_HOST = /temporal operator search-attribute create --namespace ork-main --name ([A-Za-z]+) --type ([A-Za-z]+)$/;
const CLOUD_FLAG = /--search-attribute ([A-Za-z]+)=([A-Za-z]+)/g;

/** What follows the marker: the code block it opens, else the lines to the next blank line. */
export function markedBlock(doc, name) {
	const marker = `<!-- search-attributes: ${name} -->\n`;
	const n = doc.split(marker).length - 1;
	assert.equal(n, 1, `docs/DEPLOY.md holds the marker ${marker.trim()} ${n} times, want once`);
	const rest = doc.slice(doc.indexOf(marker) + marker.length);
	if (rest.startsWith('```')) {
		const end = rest.indexOf('```', 3);
		assert.notEqual(end, -1, `docs/DEPLOY.md: the block after ${marker.trim()} does not close`);
		return rest.slice(0, end + 3);
	}
	const i = rest.indexOf('\n\n');
	return i < 0 ? rest : rest.slice(0, i);
}

/** name -> type of every create command, one per line, as the Go regexp reads them. */
export function createCommands(text) {
	const out = new Map();
	for (const line of text.split('\n')) {
		const m = SELF_HOST.exec(line);
		if (m) out.set(m[1], m[2]);
	}
	return out;
}

export function tableRows(block) {
	const out = new Map();
	const problems = [];
	for (const line of block.split('\n')) {
		if (!line.startsWith('| `')) continue;
		const m = ROW.exec(line);
		if (!m) {
			problems.push(`a search attribute row is not \`| \`Name\` | Type | … | \`log_key\` |\`: ${line}`);
			continue;
		}
		if (out.has(m[1])) problems.push(`lists ${m[1]} twice`);
		out.set(m[1], m[2]);
	}
	return { rows: out, problems };
}

const pairs = (m) => [...m].map(([k, v]) => `${k}=${v}`).sort();

test('the site how-to adds exactly the search attributes docs/DEPLOY.md lists, with their types', () => {
	const doc = ork('docs/DEPLOY.md');
	const { rows, problems } = tableRows(markedBlock(doc, 'table'));
	assert.deepEqual(problems, []);
	assert.ok(rows.size > 0, 'docs/DEPLOY.md lists no search attribute: the marker or the row shape has drifted');

	const selfHosted = createCommands(markedBlock(doc, 'self-hosted'));
	assert.deepEqual(pairs(selfHosted), pairs(rows), "docs/DEPLOY.md's self-hosted commands differ from its table");

	const cloud = new Map();
	for (const m of markedBlock(doc, 'cloud').matchAll(CLOUD_FLAG)) cloud.set(m[1], m[2]);
	assert.deepEqual(pairs(cloud), pairs(rows), "docs/DEPLOY.md's Temporal Cloud command differs from its table");

	const got = createCommands(site(SITE_PAGE));
	assert.ok(got.size > 0, `${SITE_PAGE} holds no create command this test can read`);
	assert.deepEqual(pairs(got), pairs(rows), `${SITE_PAGE}'s commands differ from docs/DEPLOY.md's table`);
});

// The check above sees a drifted command wherever it hides, and nothing else.
test('bites on planted text', () => {
	const cmd = (n, t) => `temporal operator search-attribute create --namespace ork-main --name ${n} --type ${t}`;
	const base = `${cmd('A', 'Keyword')}\n${cmd('B', 'KeywordList')}\n`;
	assert.deepEqual(pairs(createCommands(base)), ['A=Keyword', 'B=KeywordList']);
	// a dropped command, a changed type, an added attribute, another namespace, trailing text
	assert.notDeepEqual(pairs(createCommands(`${cmd('A', 'Keyword')}\n`)), pairs(createCommands(base)));
	assert.notDeepEqual(pairs(createCommands(base.replace('B --type KeywordList', 'B --type Keyword'))), pairs(createCommands(base)));
	assert.notDeepEqual(pairs(createCommands(`${base}${cmd('C', 'Text')}\n`)), pairs(createCommands(base)));
	assert.equal(createCommands(base.replaceAll('ork-main', 'other')).size, 0);
	assert.equal(createCommands(`${cmd('A', 'Keyword')} --extra\n`).size, 0);

	const row = '| `A` | Keyword | use | without | `a_index` |';
	assert.deepEqual(pairs(tableRows(row).rows), ['A=Keyword']);
	assert.equal(tableRows('| `A` | Keyword | no log key |').problems.length, 1);
	assert.equal(tableRows(`${row}\n${row}`).problems.length, 1);

	const doc = 'x\n<!-- search-attributes: t -->\n```bash\nin\n```\nafter\n<!-- search-attributes: u -->\nl1\nl2\n\nnot\n';
	assert.equal(markedBlock(doc, 't'), '```bash\nin\n```');
	assert.equal(markedBlock(doc, 'u'), 'l1\nl2');
	assert.throws(() => markedBlock(doc, 'missing'));
	assert.throws(() => markedBlock(`${doc}${doc}`, 't'));
	assert.throws(() => markedBlock('<!-- search-attributes: t -->\n```bash\nopen', 't'));
});
