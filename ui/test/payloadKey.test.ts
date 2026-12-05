import { expect, test } from 'bun:test';
import { create } from '@bufbuild/protobuf';
import { NamespaceIdentitySchema, PayloadEncryptionSchema, PayloadKeyState } from '../src/lib/gen/orkstack/v1/namespace_pb.ts';
import { keyProblems, keyState, runKeyLine, withheldFrom, withPayloadKey } from '../src/lib/payloadKey.ts';
import { RunSchema } from '../src/lib/gen/orkstack/v1/run_pb.ts';
import { WebhookSchema } from '../src/lib/gen/orkstack/v1/webhook_service_pb.ts';

// A key's state is said in the panel's own words: whether it admits new runs,
// and never "revoked", "locked" or "shredded" (surfaces.md, round 15).
test('keyState words each state, and none is a word the spec forbids', () => {
	const none = keyState(undefined);
	expect(none.word).toBe('Not encrypted');
	for (const [state, word] of [
		[PayloadKeyState.ADMITS, 'Admits new runs'],
		[PayloadKeyState.NOT_ANSWERING, 'Not answering'],
		[PayloadKeyState.REFUSED, 'Refused'],
		[PayloadKeyState.UNSPECIFIED, 'Not checked yet']
	] as const) {
		const said = keyState(create(PayloadEncryptionSchema, { provider: 'aws', key: 'alias/x', state, stateCode: 'KMSInvalidStateException' }));
		expect(said.word).toBe(word);
		expect(/revoked|locked|shredded/i.test(`${said.word} ${said.sentence}`)).toBe(false);
	}
	const refused = keyState(create(PayloadEncryptionSchema, { provider: 'aws', key: 'k', state: PayloadKeyState.REFUSED, stateCode: 'AccessDenied' }));
	expect(refused.sentence).toContain('AccessDenied');
	expect(refused.sentence).toContain('new runs are refused');
});

// Selecting a key takes all three parts; clearing takes none.
test('keyProblems names each part a selection lacks', () => {
	expect(keyProblems({ provider: 'aws', principal: 'arn:aws:iam::1:role/k', key: 'alias/p' })).toEqual([]);
	expect(keyProblems({ provider: ' ', principal: '', key: 'alias/p' })).toEqual(['Name the provider.', 'Name the principal the engine acts as.']);
});

// The panel saves the policy as it is, changing only its key: an audience or
// a grant is never lost by selecting or clearing one.
test('withPayloadKey keeps the rest of the policy and its etag', () => {
	const policy = create(NamespaceIdentitySchema, { audiences: ['https://a'], etag: 'e1', identitiesCurrentOnly: true });
	const selected = withPayloadKey(policy, { provider: 'vault', principal: 'ork', key: 'transit/p' });
	expect(selected.audiences).toEqual(['https://a']);
	expect(selected.identitiesCurrentOnly).toBe(true);
	expect(selected.etag).toBe('e1');
	expect(selected.payloadEncryption?.key).toBe('transit/p');
	expect(policy.payloadEncryption).toBeUndefined();
	expect(withPayloadKey(selected, null).payloadEncryption).toBeUndefined();
});

// The panel names the subscriptions that receive this namespace's runs, its own
// and the deployment-wide ones, and are sent none of them because they have not
// accepted encrypted runs in plaintext. (control: one of another namespace, and
// one that accepts, are not named.)
test('withheldFrom names the subscriptions this namespace is withheld from', () => {
	const hooks = [
		create(WebhookSchema, { id: 'wh-own', namespace: 'payments' }),
		create(WebhookSchema, { id: 'wh-all' }),
		create(WebhookSchema, { id: 'wh-accepts', namespace: 'payments', plaintextRunsAcknowledged: true }),
		create(WebhookSchema, { id: 'wh-other', namespace: 'billing' })
	];
	expect(withheldFrom(hooks, 'payments').map((h) => h.id)).toEqual(['wh-own', 'wh-all']);
});

// The run header's key line (surfaces.md, Run → header): said only for an
// encrypted run whose key cannot be had now, with the provider's code; a run
// that is not encrypted, or whose key admits, has none.
test('runKeyLine says a live run’s unavailable key, with its code, and nothing otherwise', () => {
	const run = (payloadEncrypted: boolean, payloadKeyState: PayloadKeyState, payloadKeyDetail = '') => create(RunSchema, { payloadEncrypted, payloadKeyState, payloadKeyDetail });
	expect(runKeyLine(run(false, PayloadKeyState.NOT_ANSWERING, 'x'))).toBeNull();
	expect(runKeyLine(run(true, PayloadKeyState.UNSPECIFIED))).toBeNull();
	expect(runKeyLine(run(true, PayloadKeyState.ADMITS))).toBeNull();
	const waiting = runKeyLine(run(true, PayloadKeyState.NOT_ANSWERING, 'ServiceUnavailable'))!;
	expect(waiting.word).toBe('Key not answering');
	expect(waiting.sentence).toBe('Its key’s provider is not answering (ServiceUnavailable): this page shows what the run’s last saved state holds.');
	expect(waiting.stamp).toContain('mark-pause');
	const refused = runKeyLine(run(true, PayloadKeyState.REFUSED, 'KeyNotAllowed'))!;
	expect(refused.word).toBe('Key refused');
	expect(refused.sentence).toBe('Its key’s provider refused the key (KeyNotAllowed): this page shows what the run’s last saved state holds.');
	expect(refused.stamp).toContain('mark-tri');
	expect(runKeyLine(run(true, PayloadKeyState.REFUSED))!.sentence.startsWith('Its key’s provider refused the key:')).toBe(true);
	for (const said of [waiting, refused]) expect(/revoked|locked|shredded/i.test(`${said.word} ${said.sentence}`)).toBe(false);
});
