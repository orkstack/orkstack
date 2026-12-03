// Run → task's reading of what a task holds (surfaces.md §4): the identities
// and credentials its definition declares, each one's state while an
// attempt runs (InspectRun, from the Orker that holds it), what an ended
// attempt's record says it was issued (ListTaskAttempts), and the engine's
// own records of the tokens it issued (ListIssuedTokens). Never a value, a
// token or a path beyond what the definition holds; nothing here is read
// from metrics or traces.
import { timestampDate, timestampMs, type Timestamp } from '@bufbuild/protobuf/wkt';
import { RefreshPolicy, type CredentialRef, type IdentityRef } from '#lib/gen/orkstack/v1/activity_pb.ts';
import type { IssuedTokenRecord } from '#lib/gen/orkstack/v1/identity_service_pb.ts';
import type { AttemptIdentity } from '#lib/gen/orkstack/v1/run_pb.ts';
import { LiveIdentityState, type LiveIdentity } from '#lib/gen/orkstack/v1/run_service_pb.ts';
import { instantWords } from '#lib/issuer.ts';

export interface DeclaredHolding {
	kind: 'identity' | 'credential';
	name: string;
	detail: string;
	refresh: string;
}

const refreshWords = (p: RefreshPolicy, what: string) =>
	p === RefreshPolicy.BEST_EFFORT ? `best effort: the attempt runs on with an expired ${what}` : 'required: the attempt ends if it expires unrefreshed';

/** declaredHoldings is what the definition says the task holds: identities first, then credentials. */
export function declaredHoldings(identities: IdentityRef[], credentials: CredentialRef[]): DeclaredHolding[] {
	return [
		...identities.map((i) => ({
			kind: 'identity' as const,
			name: i.name,
			detail: `a token for ${i.audience}, ${i.ttlSeconds ? durationWords(i.ttlSeconds * 1000) : 'the deployment’s lifetime'}`,
			refresh: refreshWords(i.refresh, 'token')
		})),
		...credentials.map((c) => ({
			kind: 'credential' as const,
			name: c.name,
			detail: `through the grant ${c.grant}${c.path ? `, from ${c.path}` : ''}`,
			refresh: refreshWords(c.refresh, 'credential')
		}))
	];
}

function durationWords(ms: number): string {
	if (ms < 60000) return 'under a minute';
	const min = Math.round(ms / 60000);
	if (min < 120) return `${min} min`;
	return `${Math.round(min / 60)} h`;
}

export interface LiveWords {
	name: string;
	kind: string;
	word: string;
	/** The pill's mark and tint (DESIGN.md, Shape Before Hue). */
	mark: string;
	expires: string;
	lastRefresh?: Timestamp;
}

/** liveHolding is one holding of a running attempt, as its Orker last reported it. */
export function liveHolding(l: LiveIdentity, nowMs: number): LiveWords {
	const [word, mark] =
		l.state === LiveIdentityState.FRESH
			? ['Fresh', 'bg-succeeded-bg text-succeeded-fg mark-square']
			: l.state === LiveIdentityState.RETRYING
				? ['Refresh failing, retrying', 'pill-wait mark-hollow']
				: l.state === LiveIdentityState.EXPIRED
					? ['Expired', 'bg-failed-bg text-failed-fg mark-tri']
					: ['Not reported', 'pill-outline bg-pending-bg text-pending-fg mark-dotted'];
	let expires = '';
	if (l.expiresAt) {
		const left = timestampMs(l.expiresAt) - nowMs;
		expires = left >= 0 ? `expires in ${durationWords(left)}` : `expired ${durationWords(-left)} ago`;
	}
	return { name: l.name, kind: l.kind, word, mark, expires, lastRefresh: l.lastRefresh };
}

/** recordedIdentity is what an ended attempt's record says one identity was issued. */
export function recordedIdentity(r: AttemptIdentity): { name: string; audience: string; issued: string; jtis: string; kid: string; lastExpires: string } {
	return {
		name: r.name,
		audience: r.audience,
		issued: `${r.tokensIssued} ${r.tokensIssued === 1 ? 'token' : 'tokens'}`,
		jtis: r.firstJti && r.lastJti && r.firstJti !== r.lastJti ? `${r.firstJti} … ${r.lastJti}` : r.firstJti || r.lastJti,
		kid: r.lastKid,
		lastExpires: r.lastExpiresAt ? instantWords(timestampDate(r.lastExpiresAt)) : ''
	};
}

export interface TokenRow {
	key: string;
	issuedAt?: Timestamp;
	attempt: number;
	item?: number;
	identity: string;
	audience: string;
	kid: string;
	jti: string;
	expiresAt?: Timestamp;
	orker: string;
}

/** tokenRows is one row a token the engine recorded issuing, newest first. */
export function tokenRows(records: IssuedTokenRecord[]): TokenRow[] {
	const rows: TokenRow[] = [];
	for (const r of records) {
		for (const t of r.tokens) {
			rows.push({ key: `${r.attempt}:${t.jti}`, issuedAt: t.issuedAt ?? r.issuedAt, attempt: r.attempt, item: r.item, identity: t.name, audience: t.audience, kid: t.kid, jti: t.jti, expiresAt: t.expiresAt, orker: r.orkerId });
		}
	}
	const ms = (t?: Timestamp) => (t ? timestampMs(t) : 0);
	return rows.sort((a, b) => ms(b.issuedAt) - ms(a.issuedAt) || b.attempt - a.attempt);
}

/** maskedWords says how many occurrences of a secret its masker replaced, never which. */
export function maskedWords(n: bigint): string {
	if (n <= 0n) return '';
	return n === 1n ? '1 occurrence of a secret was masked in its logs' : `${n} occurrences of a secret were masked in its logs`;
}
