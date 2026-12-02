// Identity → Issuer's reading of the task identity issuer (docs/TASK_IDENTITY.md):
// where each signing key is in its life, what retiring one stops, the
// instant a compromised key stops verifying from, the two forms of a
// subject, and what the engine last found at the issuer URL. Every answer
// is the engine's (GetIssuer, ListSigningKeys); nothing here decides.
import { timestampDate, type Timestamp } from '@bufbuild/protobuf/wkt';
import type { SigningKey } from '#lib/gen/orkstack/v1/identity_pb.ts';

export type KeyStage = 'unpublished' | 'waiting' | 'signing' | 'ready' | 'verifying' | 'retired' | 'compromised';

export interface KeyLife {
	stage: KeyStage;
	/** The pill's word. */
	word: string;
	/** The pill's classes: its mark shape first, then its tint (DESIGN.md, Shape Before Hue). */
	mark: string;
	/** Why, in the engine's words, where it gave one. */
	detail: string;
	/** No engine confirmed holding it within the last week: a report, never a control. */
	unheld: boolean;
}

/** keyLife places a key in its life, as the engine that answered sees it. */
export function keyLife(k: SigningKey): KeyLife {
	const life = (stage: KeyStage, word: string, mark: string, detail = ''): KeyLife => ({ stage, word, mark, detail, unheld: k.unheld });
	if (k.compromisedFrom) {
		return life('compromised', 'Compromised', 'bg-failed-bg text-failed-fg mark-tri', `Verifies nothing it signed from ${instantWords(timestampDate(k.compromisedFrom))}.`);
	}
	if (k.retiredAt) return life('retired', 'Retired', 'bg-canceled-bg text-canceled-fg mark-dash', 'Never signs again, and is no longer served.');
	if (!k.published) return life('unpublished', 'Not published', 'pill-outline bg-pending-bg text-pending-fg mark-dotted', 'This engine holds it; the published keys do not list it yet.');
	if (k.active) return life('signing', 'Signing', 'bg-succeeded-bg text-succeeded-fg mark-square', 'This engine signs with it now.');
	if (k.heldHere) return life('waiting', 'Not signing yet', 'pill-wait mark-hollow', k.inactiveReason);
	return life('verifying', 'Published', 'pill-outline bg-skipped-bg text-skipped-fg mark-hollow', k.activatedAt ? 'Served for verifying; this engine does not hold it.' : 'Published; it has not signed yet.');
}

/**
 * keyLives places each key of ListSigningKeys's answer, which lists this
 * engine's keys first in its configured order. The engine calls every held
 * key it could sign with active, but signs with the first of them only
 * (identity.Issuer.Signer): a later active key is ready, never signing.
 */
export function keyLives(keys: SigningKey[]): KeyLife[] {
	let signer = false;
	return keys.map((k) => {
		const life = keyLife(k);
		if (life.stage !== 'signing') return life;
		if (!signer) {
			signer = true;
			return life;
		}
		return { ...life, stage: 'ready', word: 'Ready', mark: 'pill-outline bg-succeeded-bg text-succeeded-fg mark-hollow', detail: 'This engine could sign with it, and signs with the first such key listed above it.' };
	});
}

/** instantWords writes an instant as the page shows times: UTC, to the minute. */
export function instantWords(d: Date): string {
	return `${d.toISOString().slice(0, 16).replace('T', ' ')} UTC`;
}

export type RetireKind = 'rotated' | 'compromised';

/** retireEffect is the sentence beside the retire dialog's choice: what stops, and from when. */
export function retireEffect(kind: RetireKind, from: Date | null): string {
	if (kind === 'rotated') {
		return 'From now, no engine signs with it again and it is no longer served. Everything it signed until now still verifies wherever a relying party holds the key.';
	}
	if (!from) return 'Give the earliest moment the key may have leaked.';
	return `From ${instantWords(from)}, nothing it signed from then on verifies, and it is no longer served. A run force-cancelled under it from then on reads as terminated outside OrkStack and cannot be resumed: ask again the force cancels you still need. The moment can later be moved earlier, never later.`;
}

/** parseInstant reads the dialog's date-time field, in the browser's own zone. */
export function parseInstant(value: string, now: Date): { at: Date } | { error: string } {
	const v = value.trim();
	if (!v) return { error: 'Give the earliest moment the key may have leaked.' };
	const at = new Date(v);
	if (Number.isNaN(at.getTime())) return { error: 'That is not a date and time.' };
	if (at.getTime() <= 0) return { error: 'Give an instant after 1970.' };
	if (at.getTime() > now.getTime()) {
		return { error: 'That moment is still to come. Give the earliest moment the key may have leaked, which lies in the past.' };
	}
	return { at };
}

export interface ExampleSubject {
	form: 'ork' | 'spiffe';
	chosen: boolean;
	subject: string;
}

/** exampleSubjects is one task's subject in the deployment's format, then, with a trust domain, in the other (TASK_IDENTITY.md, "Subjects"). */
export function exampleSubjects(format: string, trustDomain: string): ExampleSubject[] {
	const ork = 'ork:namespace:payments:orkflow:settle:task:upload';
	const spiffe = `spiffe://${trustDomain}/ork/ns/payments/orkflow/settle/task/upload`;
	const chosen: 'ork' | 'spiffe' = format === 'spiffe' ? 'spiffe' : 'ork';
	const out: ExampleSubject[] = [{ form: chosen, chosen: true, subject: chosen === 'spiffe' ? spiffe : ork }];
	if (trustDomain) out.push(chosen === 'spiffe' ? { form: 'ork', chosen: false, subject: ork } : { form: 'spiffe', chosen: false, subject: spiffe });
	return out;
}

export interface LiveCheck {
	state: 'unchecked' | 'failed' | 'served';
	/** Keys the engine holds that the issuer URL did not serve when it was read. */
	missing: string[];
}

/** liveCheck is what the engine found when it last read the issuer URL, before a key's first signature. */
export function liveCheck(r: { liveCheckedAt?: Timestamp; liveKeyIds: string[]; liveError: string }, published: string[]): LiveCheck {
	if (!r.liveCheckedAt) return { state: 'unchecked', missing: [] };
	if (r.liveError) return { state: 'failed', missing: [] };
	return { state: 'served', missing: published.filter((id) => !r.liveKeyIds.includes(id)) };
}
