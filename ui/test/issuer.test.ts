import { expect, test } from 'bun:test';
import { create } from '@bufbuild/protobuf';
import { timestampFromMs } from '@bufbuild/protobuf/wkt';
import { SigningKeySchema } from '../src/lib/gen/orkstack/v1/identity_pb';
import { exampleSubjects, keyLife, liveCheck, parseInstant, retireEffect } from '../src/lib/issuer';

const at = (iso: string) => timestampFromMs(Date.parse(iso));
const key = (o: Parameters<typeof create<typeof SigningKeySchema>>[1] = {}) =>
	create(SigningKeySchema, { keyId: 'kid-a', algorithm: 'ES256', published: true, publishedAt: at('2026-11-01T00:00:00Z'), ...o });

test('keyLife names each stage of a key, compromise before retirement', () => {
	expect(keyLife(key({ published: false })).stage).toBe('unpublished');
	expect(keyLife(key({ heldHere: true, active: false, inactiveReason: 'published 3h ago; the activation delay is 24h' })).stage).toBe('waiting');
	expect(keyLife(key({ heldHere: true, active: false, inactiveReason: 'x' })).detail).toBe('x');
	expect(keyLife(key({ activatedAt: at('2026-11-02T00:00:00Z'), active: true, heldHere: true })).stage).toBe('ready');
	expect(keyLife(key({ activatedAt: at('2026-11-02T00:00:00Z') })).stage).toBe('verifying');
	expect(keyLife(key({ retiredAt: at('2026-11-20T00:00:00Z'), retiredBy: 'user:dex:ana' })).stage).toBe('retired');
	expect(keyLife(key({ retiredAt: at('2026-11-20T00:00:00Z'), compromisedFrom: at('2026-11-10T00:00:00Z') })).stage).toBe('compromised');
	// A report, never a control: an unheld key is still one that verifies.
	const unheld = keyLife(key({ activatedAt: at('2026-11-02T00:00:00Z'), unheld: true }));
	expect(unheld.stage).toBe('verifying');
	expect(unheld.unheld).toBe(true);
});

test('only the key the answering engine signs with reads Signing; another it could sign with reads Can sign', () => {
	const signer = keyLife(key({ activatedAt: at('2026-11-02T00:00:00Z'), active: true, heldHere: true, signing: true }));
	expect([signer.stage, signer.word]).toEqual(['signing', 'Signing']);
	expect(signer.detail).toBe('The engine that answered signs with it now.');
	const standby = keyLife(key({ activatedAt: at('2026-11-02T00:00:00Z'), active: true, heldHere: true }), true);
	expect([standby.stage, standby.word]).toEqual(['ready', 'Can sign']);
	expect(standby.detail).toBe('The engine that answered may sign with it, and signs with another key.');
	// Eligible, yet the engine signs with nothing now (its copy of the keys is too old, say).
	const none = keyLife(key({ activatedAt: at('2026-11-02T00:00:00Z'), active: true, heldHere: true }), false);
	expect(none.detail).toBe('Eligible to sign, but the engine that answered signs with no key now.');
});

test('every stage carries a word and a mark, never colour alone', () => {
	for (const k of [key({ published: false }), key({ active: true, activatedAt: at('2026-11-02T00:00:00Z') }), key({ retiredAt: at('2026-11-20T00:00:00Z') })]) {
		const l = keyLife(k);
		expect(l.word.length).toBeGreaterThanOrEqual(1);
		expect(l.mark.length).toBeGreaterThanOrEqual(1);
	}
});

test('retireEffect says what stops verifying, and from when', () => {
	expect(retireEffect('rotated', null)).toContain('no engine signs with it again');
	expect(retireEffect('rotated', null)).toContain('still verifies');
	const c = retireEffect('compromised', new Date('2026-11-10T08:00:00Z'));
	expect(c).toContain('nothing it signed from');
	expect(c).toContain('cannot be resumed');
	expect(retireEffect('compromised', null)).toBe('Give the earliest moment the key may have leaked.');
});

test('parseInstant reads a local date and time, and refuses a future or empty one', () => {
	const now = new Date('2026-12-01T12:00:00Z');
	expect(parseInstant('', now)).toEqual({ error: 'Give the earliest moment the key may have leaked.' });
	expect('error' in parseInstant('not a time', now)).toBe(true);
	expect(parseInstant('2026-12-02T00:00', now)).toEqual({ error: 'That moment is still to come. Give the earliest moment the key may have leaked, which lies in the past.' });
	expect('error' in parseInstant('1969-12-31T23:00', now)).toBe(true);
	const ok = parseInstant('2026-11-30T09:30', now);
	expect('at' in ok && ok.at.getTime() === new Date('2026-11-30T09:30').getTime()).toBe(true);
});

test('exampleSubjects shows the chosen form first, and both with a trust domain', () => {
	expect(exampleSubjects('ork', '')).toEqual([{ form: 'ork', chosen: true, subject: 'ork:namespace:payments:orkflow:settle:task:upload' }]);
	const both = exampleSubjects('spiffe', 'ork.acme.dev');
	expect(both[0]).toEqual({ form: 'spiffe', chosen: true, subject: 'spiffe://ork.acme.dev/ork/ns/payments/orkflow/settle/task/upload' });
	expect(both[1].form).toBe('ork');
	expect(both[1].chosen).toBe(false);
	expect(exampleSubjects('ork', 'ork.acme.dev').map((s) => s.form)).toEqual(['ork', 'spiffe']);
});

test('liveCheck reports the issuer URL as last read, never as if checked now', () => {
	expect(liveCheck({ liveCheckedAt: undefined, liveKeyIds: [], liveError: '' }, []).state).toBe('unchecked');
	expect(liveCheck({ liveCheckedAt: at('2026-12-01T00:00:00Z'), liveKeyIds: [], liveError: 'dial tcp: refused' }, []).state).toBe('failed');
	const served = liveCheck({ liveCheckedAt: at('2026-12-01T00:00:00Z'), liveKeyIds: ['kid-a'], liveError: '' }, ['kid-a', 'kid-b']);
	expect(served.state).toBe('served');
	expect(served.missing).toEqual(['kid-b']);
});
