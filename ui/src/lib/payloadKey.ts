// A namespace's payload key, as the namespace page's key panel says it
// (surfaces.md §4): whether the key admits new runs, and since when it has
// not. Never "revoked", "locked" or "shredded": refusing the key refuses new
// runs and changes nothing for those already admitted (round 15).
import { clone, create } from '@bufbuild/protobuf';
import { NamespaceIdentitySchema, PayloadEncryptionSchema, PayloadKeyState, type NamespaceIdentity, type PayloadEncryption } from './gen/orkstack/v1/namespace_pb';
import type { Run } from './gen/orkstack/v1/run_pb';
import type { Webhook } from './gen/orkstack/v1/webhook_service_pb';

/** A key's state: its word, the sentence beside it, and the stamp that draws its mark. */
export interface KeyState {
	word: string;
	sentence: string;
	stamp: string;
}

/** keyState words a namespace's payload key, or its absence. */
export function keyState(pe: PayloadEncryption | undefined): KeyState {
	if (!pe?.key) {
		return { word: 'Not encrypted', sentence: 'Its runs are not encrypted in the execution cluster.', stamp: 'stamp bg-unspecified-bg text-unspecified-fg mark-dash' };
	}
	const code = pe.stateCode ? ` (${pe.stateCode})` : '';
	switch (pe.state) {
		case PayloadKeyState.ADMITS:
			return { word: 'Admits new runs', sentence: 'New runs of this namespace are encrypted under it.', stamp: 'stamp bg-succeeded-bg text-succeeded-fg mark-square' };
		case PayloadKeyState.NOT_ANSWERING:
			return { word: 'Not answering', sentence: `Its provider is not answering${code}: new runs are refused until it does. Runs already admitted go on.`, stamp: 'stamp pill-wait mark-pause' };
		case PayloadKeyState.REFUSED:
			return { word: 'Refused', sentence: `Its provider refused the key${code}: new runs are refused. Runs already admitted go on.`, stamp: 'stamp bg-failed-bg text-failed-fg mark-tri' };
		default:
			return { word: 'Not checked yet', sentence: 'The engine has not yet asked its provider for this key.', stamp: 'stamp bg-unspecified-bg text-unspecified-fg mark-dotted' };
	}
}

/**
 * runKeyLine words the run header's line for an encrypted run whose key this
 * engine cannot have now (surfaces.md, Run → header), or null when there is
 * nothing to say: a run that is not encrypted, or whose key admits.
 */
export function runKeyLine(run: Run): KeyState | null {
	if (!run.payloadEncrypted) return null;
	const code = run.payloadKeyDetail ? ` (${run.payloadKeyDetail})` : '';
	const shown = ': this page shows what the run’s last saved state holds.';
	switch (run.payloadKeyState) {
		case PayloadKeyState.NOT_ANSWERING:
			return { word: 'Key not answering', sentence: `Its key’s provider is not answering${code}${shown}`, stamp: 'stamp pill-wait mark-pause' };
		case PayloadKeyState.REFUSED:
			return { word: 'Key refused', sentence: `Its key’s provider refused the key${code}${shown}`, stamp: 'stamp bg-failed-bg text-failed-fg mark-tri' };
		default:
			return null;
	}
}

/** The three parts of a key a selection names. */
export interface KeyEdit {
	provider: string;
	principal: string;
	key: string;
}

/** keyProblems names each part a selection lacks; the server decides the rest. */
export function keyProblems(e: KeyEdit): string[] {
	const out: string[] = [];
	if (!e.provider.trim()) out.push('Name the provider.');
	if (!e.principal.trim()) out.push('Name the principal the engine acts as.');
	if (!e.key.trim()) out.push('Name the key.');
	return out;
}

/**
 * withPayloadKey is the namespace's identity policy as it is, with its key
 * selected (or cleared, for null): its audiences, grants and etag kept, so a
 * key's save never changes anything else of the policy.
 */
export function withPayloadKey(policy: NamespaceIdentity | undefined, key: KeyEdit | null): NamespaceIdentity {
	const next = policy ? clone(NamespaceIdentitySchema, policy) : create(NamespaceIdentitySchema, {});
	next.payloadEncryption = key ? create(PayloadEncryptionSchema, { provider: key.provider.trim(), principal: key.principal.trim(), key: key.key.trim() }) : undefined;
	return next;
}

/**
 * withheldFrom is the subscriptions that receive a namespace's runs (its own
 * and the deployment-wide ones) and are sent none of them while it encrypts:
 * they have not accepted encrypted runs in plaintext.
 */
export function withheldFrom(hooks: Webhook[], namespace: string): Webhook[] {
	return hooks.filter((h) => (h.namespace === '' || h.namespace === namespace) && !h.plaintextRunsAcknowledged);
}
