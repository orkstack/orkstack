import { expect, test } from 'bun:test';
import { create } from '@bufbuild/protobuf';
import { GrantSchema, NamespaceIdentitySchema, PayloadEncryptionSchema } from '../src/lib/gen/orkstack/v1/namespace_pb';
import { GRANT_ORIGINS, grantWords, policyCommand, policyEdit, policyFrom, policyProblems } from '../src/lib/namespaceIdentity';

const stored = create(NamespaceIdentitySchema, {
	audiences: ['sts.amazonaws.com', 'https://vault.example/*'],
	grants: {
		deployer: create(GrantSchema, { provider: 'aws', principal: 'arn:aws:iam::1:role/deploy', orkflows: ['release', 'acme/ship'], currentOnly: true, origins: ['submit', 'schedule'] }),
		reader: create(GrantSchema, { provider: 'vault', principal: 'read-only', orkflows: ['*'] })
	},
	identitiesCurrentOnly: false,
	etag: '4',
	revision: 4n,
	attemptsExtra: 2,
	namespaceId: 'ns_01jx'
});

test('policyEdit and policyFrom round-trip a stored policy, with its own etag', () => {
	const edit = policyEdit(stored);
	expect(edit.audiences).toBe('sts.amazonaws.com\nhttps://vault.example/*');
	expect(edit.grants.map((g) => g.name)).toEqual(['deployer', 'reader']);
	expect(edit.attemptsExtra).toBe('2');
	const back = policyFrom(edit, stored.etag);
	expect(back.etag).toBe('4');
	expect(back.audiences).toEqual(stored.audiences);
	expect(back.grants.deployer.orkflows).toEqual(['release', 'acme/ship']);
	expect(back.grants.deployer.origins).toEqual(['submit', 'schedule']);
	expect(back.grants.deployer.currentOnly).toBe(true);
	expect(back.attemptsExtra).toBe(2);
});

test('an empty allowance takes the deployment default, not zero', () => {
	const edit = { ...policyEdit(stored), attemptsExtra: '' };
	expect(policyFrom(edit, '4').attemptsExtra).toBeUndefined();
	expect(policyFrom({ ...edit, attemptsExtra: '0' }, '4').attemptsExtra).toBe(0);
});

test('policyProblems names each field the server would refuse, and nothing for a good one', () => {
	expect(policyProblems(policyEdit(stored))).toEqual([]);
	const bad = policyEdit(stored);
	bad.grants.push({ name: 'Bad Name', provider: '', principal: '', orkflows: '', origins: [], currentOnly: false });
	bad.grants.push({ name: 'deployer', provider: 'aws', principal: 'x', orkflows: '', origins: [], currentOnly: false });
	bad.attemptsExtra = '-1';
	const p = policyProblems(bad);
	expect(p).toContain('Grant name “Bad Name”: lowercase letters, digits and _, starting with a letter, at most 63 characters.');
	expect(p).toContain('Grant “Bad Name” needs a provider and a principal.');
	expect(p).toContain('Two grants are named “deployer”.');
	expect(p).toContain('Extra attempts is a whole number, 0 or more, or empty for the deployment’s default.');
});

test('policyProblems holds the allowance to the deployment’s bound when the answer gives one', () => {
	const e = { ...policyEdit(stored), attemptsExtra: '5' };
	expect(policyProblems(e, 4)).toContain('Extra attempts is at most 4, the deployment’s bound.');
	expect(policyProblems(e, 5)).toEqual([]);
	expect(policyProblems({ ...e, attemptsExtra: '1' }, 0)).toContain('Extra attempts is at most 0, the deployment’s bound.');
	expect(policyProblems({ ...e, attemptsExtra: '' }, 0)).toEqual([]);
	expect(policyProblems(e)).toEqual([]);
});

test('grantWords says which Orkflows, which starts and which versions a grant serves', () => {
	const w = grantWords(stored.grants.deployer);
	expect(w.orkflows).toBe('release, acme/ship');
	expect(w.origins).toBe('submit, schedule');
	expect(w.versions).toBe('the current version only');
	const r = grantWords(stored.grants.reader);
	expect(r.orkflows).toBe('every Orkflow of this namespace');
	expect(r.origins).toBe('every kind of start');
	expect(r.versions).toBe('any version');
	expect(grantWords(create(GrantSchema, { provider: 'aws', principal: 'x' })).orkflows).toBe('no Orkflow yet');
});

test('GRANT_ORIGINS are the kinds the server takes', () => {
	expect(GRANT_ORIGINS).toEqual(['submit', 'schedule', 'trigger', 'event-source', 'parent-run', 'run-again']);
});

test('policyCommand is the orkctl line for what the form holds', () => {
	const cmd = policyCommand('payments', policyEdit(stored));
	expect(cmd).toContain('orkctl namespace update payments');
	expect(cmd).toContain("--clear-audiences --audience sts.amazonaws.com --audience 'https://vault.example/*'");
	expect(cmd).toContain('--grant deployer=aws:arn:aws:iam::1:role/deploy');
	expect(cmd).toContain('--grant-orkflow deployer=release');
	expect(cmd).toContain('--grant-current-only deployer');
	expect(cmd).toContain('--attempts-extra 2');
});

test('historyEnd says the history ends before its first revision only when the list is done and does not reach revision 1', async () => {
	const { historyEnd } = await import('../src/lib/namespaceIdentity');
	const { NamespaceIdentityRevisionSchema } = await import('../src/lib/gen/orkstack/v1/namespace_service_pb');
	const rev = (n: bigint) => create(NamespaceIdentityRevisionSchema, { revision: n });
	expect(historyEnd([rev(3n), rev(2n), rev(1n)], '')).toBe('');
	expect(historyEnd([rev(5n), rev(4n)], 'more')).toBe('');
	expect(historyEnd([rev(5n), rev(4n)], '')).toBe('History ends here: revisions before 4 are not on record.');
	expect(historyEnd([], '')).toBe('');
});

test('policyCleared says a revision held no policy at all', async () => {
	const { policyCleared } = await import('../src/lib/namespaceIdentity');
	expect(policyCleared(create(NamespaceIdentitySchema, { revision: 3n, namespaceId: 'ns_x' }))).toBe(true);
	expect(policyCleared(undefined)).toBe(true);
	expect(policyCleared(stored)).toBe(false);
	expect(policyCleared(create(NamespaceIdentitySchema, { attemptsExtra: 0 }))).toBe(false);
	expect(policyCleared(create(NamespaceIdentitySchema, { identitiesCurrentOnly: true }))).toBe(false);
});

// The identity panel's save writes the whole policy, and the server reads an
// absent key as a cleared one: so a save of audiences or grants keeps the key
// the namespace holds, and only the key panel selects or clears it.
test('policyFrom keeps the payload key the namespace holds', () => {
	const key = create(PayloadEncryptionSchema, { provider: 'aws', principal: 'arn:aws:iam::1:role/k', key: 'alias/p' });
	const back = policyFrom(policyEdit(stored), stored.etag, key);
	expect(back.payloadEncryption?.key).toBe('alias/p');
	expect(back.payloadEncryption?.principal).toBe('arn:aws:iam::1:role/k');
	expect(policyFrom(policyEdit(stored), stored.etag).payloadEncryption).toBeUndefined();
});
