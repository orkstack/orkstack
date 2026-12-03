import { expect, test } from 'bun:test';
import { create } from '@bufbuild/protobuf';
import { timestampFromMs } from '@bufbuild/protobuf/wkt';
import { CredentialRefSchema, IdentityRefSchema, RefreshPolicy } from '../src/lib/gen/orkstack/v1/activity_pb';
import { IssuedTokenEntrySchema, IssuedTokenRecordSchema } from '../src/lib/gen/orkstack/v1/identity_service_pb';
import { AttemptIdentitySchema } from '../src/lib/gen/orkstack/v1/run_pb';
import { LiveIdentitySchema, LiveIdentityState } from '../src/lib/gen/orkstack/v1/run_service_pb';
import { declaredHoldings, liveHolding, maskedWords, recordedIdentity, tokenRows } from '../src/lib/taskIdentity';

const at = (iso: string) => timestampFromMs(Date.parse(iso));
const now = Date.parse('2026-12-01T12:00:00Z');

test('declaredHoldings lists identities then credentials, by name, as the definition holds them', () => {
	const rows = declaredHoldings(
		[create(IdentityRefSchema, { name: 'aws', audience: 'sts.amazonaws.com', ttlSeconds: 900 }), create(IdentityRefSchema, { name: 'vault', audience: 'https://vault', refresh: RefreshPolicy.BEST_EFFORT })],
		[create(CredentialRefSchema, { name: 'db', grant: 'reader', path: 'database/creds/ro' })]
	);
	expect(rows.map((r) => [r.kind, r.name])).toEqual([
		['identity', 'aws'],
		['identity', 'vault'],
		['credential', 'db']
	]);
	expect(rows[0].detail).toBe('a token for sts.amazonaws.com, 15 min');
	expect(rows[1].detail).toBe('a token for https://vault, the deployment’s lifetime');
	expect(rows[0].refresh).toBe('required: the attempt ends if it expires unrefreshed');
	expect(rows[1].refresh).toBe('best effort: the attempt runs on with an expired token');
	expect(rows[2].detail).toBe('through the grant reader, from database/creds/ro');
	expect(declaredHoldings([], [])).toEqual([]);
});

test('liveHolding gives each state its word and mark, and counts down to expiry', () => {
	const fresh = liveHolding(create(LiveIdentitySchema, { name: 'aws', kind: 'identity', state: LiveIdentityState.FRESH, lastRefresh: at('2026-12-01T11:50:00Z'), expiresAt: at('2026-12-01T12:05:00Z') }), now);
	expect(fresh.word).toBe('Fresh');
	expect(fresh.mark).toContain('mark-square');
	expect(fresh.expires).toBe('expires in 5 min');
	const retrying = liveHolding(create(LiveIdentitySchema, { name: 'aws', state: LiveIdentityState.RETRYING, expiresAt: at('2026-12-01T12:00:30Z') }), now);
	expect(retrying.word).toBe('Refresh failing, retrying');
	expect(retrying.mark).toContain('mark-hollow');
	expect(retrying.expires).toBe('expires in under a minute');
	const expired = liveHolding(create(LiveIdentitySchema, { name: 'aws', state: LiveIdentityState.EXPIRED, expiresAt: at('2026-12-01T11:00:00Z') }), now);
	expect(expired.word).toBe('Expired');
	expect(expired.mark).toContain('mark-tri');
	expect(expired.expires).toBe('expired 60 min ago');
	expect(liveHolding(create(LiveIdentitySchema, { name: 'x' }), now).word).toBe('Not reported');
});

test('recordedIdentity says what an ended attempt was issued, never a token', () => {
	const r = recordedIdentity(create(AttemptIdentitySchema, { name: 'aws', audience: 'sts', tokensIssued: 3, firstJti: 'j1', lastJti: 'j3', lastKid: 'k', lastExpiresAt: at('2026-12-01T12:05:00Z') }));
	expect(r).toEqual({ name: 'aws', audience: 'sts', issued: '3 tokens', jtis: 'j1 … j3', kid: 'k', lastExpires: '2026-12-01 12:05 UTC' });
	expect(recordedIdentity(create(AttemptIdentitySchema, { name: 'a', tokensIssued: 1, firstJti: 'j1', lastJti: 'j1' })).jtis).toBe('j1');
	expect(recordedIdentity(create(AttemptIdentitySchema, { name: 'a', tokensIssued: 1 })).issued).toBe('1 token');
});

test('tokenRows flattens issued records into one row a token, newest first', () => {
	const rows = tokenRows([
		create(IssuedTokenRecordSchema, { taskId: 't', attempt: 1, orkerId: 'o-1', issuedAt: at('2026-12-01T10:00:00Z'), tokens: [create(IssuedTokenEntrySchema, { name: 'aws', audience: 'sts', jti: 'j1', kid: 'k1', issuedAt: at('2026-12-01T10:00:00Z'), expiresAt: at('2026-12-01T10:15:00Z') })] }),
		create(IssuedTokenRecordSchema, { taskId: 't', attempt: 2, orkerId: 'o-2', issuedAt: at('2026-12-01T11:00:00Z'), tokens: [create(IssuedTokenEntrySchema, { name: 'aws', audience: 'sts', jti: 'j2', kid: 'k1', issuedAt: at('2026-12-01T11:00:00Z'), expiresAt: at('2026-12-01T11:15:00Z') }), create(IssuedTokenEntrySchema, { name: 'vault', audience: 'v', jti: 'j3', kid: 'k1' })] })
	]);
	expect(rows.map((r) => r.jti)).toEqual(['j2', 'j3', 'j1']);
	expect([rows[0].attempt, rows[0].orker, rows[0].identity, rows[0].audience, rows[0].kid]).toEqual([2, 'o-2', 'aws', 'sts', 'k1']);
});

test('maskedWords counts what was masked without naming it', () => {
	expect(maskedWords(0n)).toBe('');
	expect(maskedWords(1n)).toBe('1 occurrence of a secret was masked in its logs');
	expect(maskedWords(12n)).toBe('12 occurrences of a secret were masked in its logs');
});
